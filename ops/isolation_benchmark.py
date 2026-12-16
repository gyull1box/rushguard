"""Local only. Launch dedicated JVMs, mock PG and k6. Use a disposable DB and Redis."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, ExitStack
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import urllib.error
import urllib.request
from reconciliation.check import connect, seed


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def url(number):
    return "http://127.0.0.1:" + str(number)


@contextmanager
def child(log, *cmd):
    with log.open("w") as stream:
        proc = subprocess.Popen(cmd, stdout=stream, stderr=subprocess.STDOUT)
        try:
            yield proc
        finally:
            proc.terminate()
            try:
                proc.wait(12)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def node(stack, role, pg, root):
    number = port()
    proc = stack.enter_context(child(root / (role+".log"), "java", "-Xmx384m", "-jar",
        "target/timedeal-0.1.0-SNAPSHOT.jar", "--spring.profiles.active=payment," + role,
        "--server.address=127.0.0.1", "--server.port="+str(number), "--payment.pg="+pg,
        "--deal.strategy=PESSIMISTIC", "--payment.scheduling=false",
        # Listener disabled: retain the original 8+4 vs 12 request pool comparison.
        *(["--spring.datasource.hikari.maximum-pool-size=8"] if role == "flash" else []),
        "--spring.kafka.listener.auto-startup=false", "--stock.recovery.enabled=false"))
    for _ in range(360):
        if proc.poll() is not None:
            raise RuntimeError("Startup failed: "+role)
        try:
            with urllib.request.urlopen(url(number)+"/actuator/health",timeout=2) as res:
                if json.load(res)["status"] == "UP":
                    return url(number)
        except OSError:
            pass
        time.sleep(.25)
    raise TimeoutError(role)


def post(base, path, buyer, token=None, payment=False, expected=200):
    headers = {"X-Buyer-Id": str(buyer)}
    if token:
        headers["X-Admission-Id"] = token
    if payment:
        headers.update({"Content-Type":"application/json", "Idempotency-Key":"test-"+path})
    req = urllib.request.Request(base+path, method="POST", headers=headers,
                                 data=b'{"amountKrw":10000}' if payment else None)
    try:
        with urllib.request.urlopen(req, timeout=12) as res:
            status, body = res.status, json.load(res)
    except urllib.error.HTTPError as exc:
        status, body = exc.code, None
    if expected is None:
        return status
    if status != expected:
        raise RuntimeError(f"{path} expected {expected}, got {status}")
    return body


def run(db, root, flash, shop, label, stress):
    deal = seed(db, 100)
    path = f"/deals/{deal}"
    with db.cursor() as c:
        sale = seed(db, 100, regular=True)
        normal = f"/shop/{sale}/orders"
        post(shop, f"/shop/{deal}/orders", 1, expected=404)
        if shop != flash:
            post(flash, normal, 1, expected=404)
            post(shop, path+"/queue", 1, expected=404)
        # Warm both lanes. Reject payment via the wrong process before charging.
        token = post(flash, path+"/queue", 1)["admissionId"]
        flash_id = post(flash, path+"/orders", 1, token)["orderId"]
        for buyer in range(1, 6):
            order = post(shop, normal, buyer)["orderId"]
            if buyer == 1:
                if post(shop, normal, buyer)["orderId"] != order:
                    raise RuntimeError("Duplicate regular order")
                if flash != shop:
                    post(shop, f"/orders/{flash_id}/payments", 1, payment=True, expected=404)
                    post(flash, f"/orders/{order}/payments", 1, payment=True, expected=404)
            if post(shop, f"/orders/{order}/payments", buyer, payment=True)["status"] != "APPROVED":
                raise RuntimeError("Warmup payment failed")
        tickets = [(i, post(flash, path+"/queue", i)["admissionId"]) for i in range(2, 42)] if stress else []
        report = root / (label+".json")
        with ThreadPoolExecutor(40) as pool:
            db.begin()
            try:
                c.execute("SELECT deal_id FROM inventory WHERE deal_id=%s FOR UPDATE", (deal,))
                futures = [pool.submit(post, flash, path+"/orders", i, ticket, expected=None)
                           for i, ticket in tickets]
                if stress:
                    time.sleep(.35)
                env = dict(os.environ, SHOP=shop, SALE=str(sale), REPORT=str(report),
                           K6_NO_USAGE_REPORT="true")
                with subprocess.Popen([env.get("K6", "k6"), "run", "--quiet", "load/isolation.js"],
                                      env=env) as k6:
                    try:
                        time.sleep(4)
                    finally:
                        db.rollback()
                    if k6.wait(25):
                        raise RuntimeError("k6 failed")
            finally:
                db.rollback()
            codes = [f.result() for f in futures]
        result = json.loads(report.read_text())
        c.execute("""SELECT COUNT(*) AS orders, COUNT(p.id) AS approved, COUNT(e.event_id) AS events
                     FROM orders o LEFT JOIN payments p ON p.order_id=o.id AND p.status='APPROVED'
                     LEFT JOIN outbox_events e ON e.payment_id=p.id
                     WHERE o.deal_id=%s AND o.buyer_id>=100""", (sale,))
        counts = c.fetchone()
        c.execute("""SELECT o.status,COUNT(*) AS n FROM orders o
                     WHERE o.deal_id=%s AND o.buyer_id>=100 GROUP BY o.status""", (sale,))
        counts["states"] = {r["status"]: r["n"] for r in c.fetchall()}
        if counts["approved"] != result["approved"] or counts["events"] != counts["approved"]:
            raise RuntimeError((counts,result))
        c.execute("""SELECT COUNT(*) AS n FROM inventory i WHERE deal_id IN (%s,%s)
                     AND initial_qty-available_qty <> (SELECT COUNT(*) FROM orders o WHERE o.deal_id=i.deal_id)""",
                  (deal,sale))
        if c.fetchone()["n"]:
            raise RuntimeError("Inventory mismatch")
        result.update(case=label, sale=sale, deal=deal, db=counts, flashCodes={str(k):codes.count(k) for k in set(codes)})
        report.write_text(json.dumps(result,indent=2))
        print(json.dumps(result),flush=True)
        if any(code not in (200, 503) for code in codes):
            raise RuntimeError("Unexpected flash response")
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--isolated-db", required=True, action="store_true")
    args = parser.parse_args()
    root = Path("load/results") / ("isolation-"+str(time.time_ns()))
    root.mkdir(parents=True)
    print(root,flush=True)
    number = port()
    with connect() as db, child(root/"pg.log","python3","pg-simulator/server.py","--port",str(number),
                                "--db",str(root/"pg.sqlite")):
        with db.cursor() as c:
            c.execute("SELECT COUNT(*) AS n FROM deals")
            if c.fetchone()["n"]:
                raise ValueError("Requires an empty, dedicated database")
        with ExitStack() as stack:
            shared = node(stack,"shared",url(number),root)
            run(db,root,shared,shared,"control",False)
            run(db,root,shared,shared,"shared",True)
        with ExitStack() as stack:
            flash = node(stack,"flash",url(number),root)
            shop = node(stack,"regular",url(number),root)
            result = run(db,root,flash,shop,"isolated",True)
            if result["approved"] != result["attempts"] or result["latencyMs"]["p(95)"] > 500:
                raise RuntimeError("Isolated checkout KPI missed")


if __name__ == "__main__":
    main()
