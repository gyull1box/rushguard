"""Run on Linux from the repository root against disposable MySQL and Redis."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import signal
import sqlite3
import tempfile
import time
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

from fault_link import link
from isolation_benchmark import child, port, url
from reconciliation.check import connect, seed, verify, snapshot


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def until(check, label, timeout=60):
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        try:
            if check():
                return
        except (OSError, ValueError):
            pass
        time.sleep(.2)
    raise TimeoutError(label)


class UnexpectedStatus(RuntimeError):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


def call(path, buyer=None, admission=None, key=None, expected=200, method="POST"):
    headers = {}
    if buyer:
        headers["X-Buyer-Id"] = str(buyer)
    if admission:
        headers["X-Admission-Id"] = admission
    data = None
    if key:
        headers.update({"Idempotency-Key": key, "Content-Type": "application/json"})
        data = b'{"amountKrw":10000}'
    request = urllib.request.Request(path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=10) as res:
            status, body = res.status, res.read()
    except urllib.error.HTTPError as error:
        status, body = error.code, error.read()
    if status not in (expected if isinstance(expected, tuple) else (expected,)):
        raise UnexpectedStatus(status, f"{path}: expected HTTP {expected}, got {status}: {body[:180]}")
    return json.loads(body) if body and status < 400 else {}


def healthy(base):
    with urllib.request.urlopen(base+"/actuator/health", timeout=4) as res:
        return json.load(res)["status"] == "UP"


def ready(proc, check):
    def probe():
        require(proc.poll() is None, "Child exited during startup, check logs")
        return check()
    until(probe, "Service startup", 120)


def start(stack, output, tmp, mysql, redis, *, lifetime=600, flash_only=False,
          timings=False, ledger_mode="wal", permits=None, app_jar=None, coupon_case=None,
          payment_backpressure=False, pg_delay_ms=0, recovery_outage=False,
          recovery_parallelism=4, pg_capacity=8, pg_backlog=None):
    def launch(name, *cmd):
        return stack.enter_context(child(output / (name + ".log"), *cmd))

    # Use Maven's resolved Kafka test dependencies, outside the production JAR.
    report = ET.parse("target/surefire-reports/TEST-io.timedeal.payment.domain.PaymentDomainTest.xml")
    cp = report.find(".//property[@name='java.class.path']").attrib["value"]
    address = tmp / "broker"
    broker = launch("kafka", "java", "-Xmx384m", "-cp", cp, "ops/ChaosBroker.java", str(address), str(lifetime))
    pg_port = port()
    os.environ["PG_URL"] = pg = url(pg_port)
    simulator = launch("pg", "python3", "pg-simulator/server.py", "--port", str(pg_port),
                       "--db", str(output / "pg.sqlite"), "--ledger-mode", ledger_mode,
                       "--delay-ms", str(pg_delay_ms),
                       *(["--backlog", str(pg_backlog)] if pg_backlog is not None else []),
                       *(["--recovery-outage"] if recovery_outage else []),
                       *(["--timings"] if timings else []))
    ready(simulator, lambda: call(pg+"/health", method="GET")["mode"] == "normal")
    ready(broker, lambda: address.exists() and address.read_text().strip())
    coupon_args = []
    if coupon_case is not None:
        if not flash_only or coupon_case not in ("A", "B", "C", "D"):
            raise ValueError("Coupon experiment requires a flash-only A/B/C/D run")
        isolated = coupon_case in ("C", "D")
        mode = "batch" if coupon_case in ("B", "D") else "record"
        coupon_args = [f"--spring.kafka.listener.ack-mode={mode}",
                       "--spring.kafka.listener.concurrency=1",
                       f"--payment.coupon.isolated={str(isolated).lower()}",
                       f"--spring.datasource.hikari.maximum-pool-size={7 if isolated else 8}"]
    apps = []
    for lane in (("flash",) if flash_only else ("flash", "regular")):
        number = port()
        proc = launch(lane, "java", "-Xmx384m", "-jar", app_jar or "target/timedeal-0.1.0-SNAPSHOT.jar",
                      "--spring.profiles.active=payment," + lane, "--server.address=127.0.0.1",
                      "--server.port="+str(number), "--deal.strategy=LUA",
                      "--deal.redis=redis://127.0.0.1:"+str(redis.port),
                      "--spring.datasource.url=jdbc:mysql://127.0.0.1:"+str(mysql.port)+
                      "/timedeal?connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true&allowPublicKeyRetrieval=true&sslMode=DISABLED",
                      "--spring.kafka.bootstrap-servers="+address.read_text().strip(), "--payment.pg="+pg,
                      *([f"--deal.queue.permits-per-second={permits}"] if permits else []),
                      f"--deal.queue.payment-backpressure={str(payment_backpressure).lower()}",
                      f"--payment.recovery-parallelism={recovery_parallelism}",
                      f"--payment.bulkhead-size={pg_capacity}",
                      *coupon_args,
                      *(["--logging.level.io.timedeal.payment.PaymentService=DEBUG"] if timings else []))
        apps.append((url(number), proc))
    for base, proc in apps:
        ready(proc, lambda: healthy(base))
    return broker, pg, apps[0][0], None if flash_only else apps[1][0]


def exercise(db, output, mysql, redis, broker, pg, flash, regular):
    results = []
    receipts = {}

    def reserve(deal, buyer, shop=False, ticket=None):
        if shop:
            order = call(f"{regular}/shop/{deal}/orders", buyer)
        else:
            path = f"{flash}/deals/{deal}"
            ticket = ticket or call(path+"/queue", buyer)["admissionId"]
            order = call(path+"/orders", buyer, ticket)
        oid = order["orderId"]
        require(oid not in receipts, "Unexpected duplicate order")
        receipts[oid] = (regular if shop else flash, buyer)
        return oid

    def pay(oid, status=200):
        base, buyer = receipts[oid]
        return call(f"{base}/orders/{oid}/payments", buyer, key=f"chaos-{oid}", expected=status)

    def mode(value):
        require(call(pg+"/mode/"+value, method="PUT")["mode"] == value, "PG mode mismatch")

    def scalar(sql, *params):
        with db.cursor() as cursor:
            cursor.execute(sql, params)
            return next(iter(cursor.fetchone().values()))

    def done(case, started, deal, ids, **during):
        result = verify(db, deal, 60, len(ids))
        require(result["passed"], str(result))
        elapsed = round(time.monotonic()-started, 3)
        deducted, rows = snapshot(db, deal)
        require({r["id"] for r in rows} == set(ids) and len(rows) == len(ids), "Receipt mismatch")
        require(scalar("SELECT COUNT(*) FROM stock_movements WHERE deal_id=%s AND delta=-1",deal)
                == deducted, "Stock history mismatch")
        for row in rows:
            receipt = pay(row["id"])
            require(receipt["status"] == "APPROVED" and receipt["pgReference"] == row["reference"],
                    "Replay changed PG reference")
        results.append(dict(case=case, recoverySeconds=elapsed, during=during, reconciliation=result))
        (output/"cases.json").write_text(json.dumps(results, indent=2))
        print(case, elapsed, during, flush=True)

    # Warm the producer and consumer and confirm the complete pipeline before injection.
    warm = seed(db, 2)
    oid = reserve(warm, 1)
    pay(oid)
    done("control", time.monotonic(), warm, [oid])

    deal = seed(db, 2)
    shop = seed(db, 2, regular=True)
    with redis.disconnect():
        call(f"{flash}/deals/{deal}/queue", 2, expected=503)
        require(not snapshot(db, deal)[1], "Queue rejection created an order")
        other = reserve(shop, 3, True)
        pay(other)
        require(verify(db, shop, 15, 1)["passed"], "Regular checkout affected by Redis outage")
    started = time.monotonic()
    # Actuator can be UP before Redisson reconnects. Probe the affected operation.
    ticket = None

    def admitted():
        nonlocal ticket
        try:
            response = call(f"{flash}/deals/{deal}/queue", 2)
        except UnexpectedStatus as exc:
            if exc.status == 503:
                return False
            raise
        ticket = response["admissionId"]
        return bool(ticket)

    until(admitted, "Redis reconnect")
    oid = reserve(deal, 2, ticket=ticket)
    pay(oid)
    done("redis", started, deal, [oid], queueHttp=503, regularApprovedAndIssued=1)

    deal = seed(db, 2)
    oid = reserve(deal, 4)
    broker.send_signal(signal.SIGSTOP)
    try:
        pay(oid)
        until(lambda: scalar("""SELECT COUNT(*) FROM outbox_events e JOIN payments p ON e.payment_id=p.id
                               WHERE p.order_id=%s AND e.attempts>=1 AND e.status='READY'""", oid) == 1,
              "Outbox did not retry", 25)
        row = snapshot(db,deal)[1][0]
        require(row["payment"]=="APPROVED" and row["coupon"] is None, "Unexpected Kafka outage state")
    finally:
        started = time.monotonic()
        broker.send_signal(signal.SIGCONT)
    done("kafka", started, deal, [oid], payment="APPROVED", outbox="READY", coupons=0)

    deal = seed(db, 2)
    oid = reserve(deal, 5)
    with mysql.disconnect():
        pay(oid, 503)
        row = snapshot(db,deal)[1][0]
        require(row["status"]=="RESERVED" and not row["payment"], "DB outage partially committed")
        require(call(pg+"/health",method="GET")["mode"]=="normal","PG unavailable")
        call(pg+"/charges/"+row["merchant"],expected=404,method="GET")
    started = time.monotonic()
    # Hikari may still have invalid sockets after the link opens. Keep the same key.
    for attempt in range(1, 6):
        try:
            pay(oid, (200, 202))
            break
        except UnexpectedStatus as exc:
            if exc.status != 503 or attempt == 5:
                raise
            time.sleep(.25 * 2**(attempt-1))
    done("mysql", started, deal, [oid], paymentHttp=503, order="RESERVED", pgCharges=0,
         clientAttemptsAfterRestore=attempt)

    deal = seed(db, 2)
    oid = reserve(deal, 6)
    mode("lost")
    require(pay(oid,202)["status"]=="UNKNOWN", "Lost response was treated as definitive")
    row = snapshot(db,deal)[1][0]
    require(call(pg+"/charges/"+row["merchant"],method="GET")["status"]=="APPROVED", "No PG charge")
    require(row["status"]=="PAYING" and row["coupon"] is None, "Premature settlement")
    mode("normal")
    done("pg_lost", time.monotonic(), deal, [oid], payment="UNKNOWN", gateway="APPROVED")

    deal = seed(db, 8)
    ids = [reserve(deal,i) for i in range(7,13)]
    mode("down")
    states = [pay(oid,202)["status"] for oid in ids]
    with urllib.request.urlopen(flash+"/actuator/prometheus", timeout=5) as response:
        metrics = response.read().decode().splitlines()
    require(any(line.startswith("pg_breaker_open{") and float(line.split()[-1]) == 1
                for line in metrics), "Circuit did not open")
    require("PENDING" in states and "UNKNOWN" in states, str(states))
    mode("normal")
    done("pg_down", time.monotonic(), deal, ids, circuitOpen=True, payments=states)

    # The PG commits immediately in slow mode but withholds its reply for 3s.
    # Interrupt MySQL before the application's 800ms timeout can record UNKNOWN.
    deal = seed(db, 2)
    oid = reserve(deal, 13)
    merchant = snapshot(db, deal)[1][0]["merchant"]
    mode("slow")
    with ThreadPoolExecutor(1) as pool, closing(sqlite3.connect(output/"pg.sqlite")) as ledger:
        request = pool.submit(pay, oid, 503)
        until(lambda: ledger.execute("SELECT reference FROM charges WHERE merchant_id=? AND status='APPROVED'",
                                     (merchant,)).fetchone(), "PG did not commit", 4)
        with mysql.disconnect():
            request.result(timeout=12)
            row = snapshot(db, deal)[1][0]
            require(row["status"] == "PAYING" and row["payment"] == "PENDING"
                    and row["coupon"] is None, "Unexpected state after durable charge")
            mode("normal")
    done("mysql_after_pg", time.monotonic(), deal, [oid], paymentHttp=503,
         gateway="APPROVED", payment="PENDING", clientRetry=False)
    # The simulator logs a POST when it sends the response, including a late response.
    posted = (output/"pg.log").read_text().count("POST /charges/"+merchant+" ")
    require(posted == 1, f"Expected one charge request, found {posted}")

    # Count in both directions: detect extra charges even without a matching DB row.
    with closing(sqlite3.connect(output/"pg.sqlite")) as ledger:
        charges = set(ledger.execute("SELECT merchant_id,amount,status,reference FROM charges"))
    with db.cursor() as c:
        c.execute("""SELECT o.id, BIN_TO_UUID(o.admission_id) AS merchant, p.amount_krw AS amount,
                   p.status, CONVERT(p.pg_reference USING ascii) AS ref FROM orders o
                   JOIN payments p ON p.order_id=o.id JOIN coupons c ON c.order_id=o.id
                   JOIN outbox_events e ON e.payment_id=p.id AND e.status='PUBLISHED'""")
        rows = c.fetchall()
    expected = {(r["merchant"],r["amount"],r["status"],r["ref"]) for r in rows}
    require(charges == expected and {r["id"] for r in rows} == set(receipts) and
            len(rows) == len(receipts) == len(charges) == scalar("SELECT COUNT(*) FROM orders"),
            "Ledger mismatch or missing receipt")
    summary = dict(orders=len(rows), pgCharges=len(charges), approvedKrw=sum(r["amount"] for r in rows),
                   coupons=len(rows), passed=True)
    (output/"report.json").write_text(json.dumps(dict(summary=summary, cases=results),indent=2))
    print(summary,flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--isolated-db", required=True, action="store_true")
    parser.parse_args()
    output = Path("load/results") / ("chaos-"+str(time.time_ns()))
    output.mkdir(parents=True)
    print(output,flush=True)
    with connect() as db, tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        with db.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) AS n FROM deals")
            require(not cursor.fetchone()["n"], "Use a dedicated empty DB and Redis")
        mysql = stack.enter_context(link(int(os.getenv("MYSQL_PORT","3306"))))
        redis = stack.enter_context(link(int(os.getenv("REDIS_PORT","6379"))))
        services = start(stack, output, Path(directory), mysql, redis)
        exercise(db, output, mysql, redis, *services)


if __name__ == "__main__":
    main()
