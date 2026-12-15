"""Reconcile one immutable deal against a DB snapshot and the local mock PG."""
import argparse
import concurrent.futures
import json
import os
import sys
import time
import urllib.error
import urllib.request
import pymysql


def connect():
    return pymysql.connect(host="127.0.0.1", port=int(os.getenv("MYSQL_PORT", "3306")),
                           database="timedeal", user="timedeal",
                           password=os.getenv("MYSQL_PASSWORD", "local-deal-only"),
                           autocommit=True, cursorclass=pymysql.cursors.DictCursor)


def seed(db, stock, regular=False):
    if stock <= 0:
        raise ValueError("stock must be positive")
    with db.cursor() as c:
        db.begin()
        c.execute("""INSERT INTO deals(title,price_krw,starts_at,ends_at)
                  VALUES ('k6',10000,UTC_TIMESTAMP()-INTERVAL 1 MINUTE,UTC_TIMESTAMP()+INTERVAL 2 HOUR)""")
        deal = c.lastrowid
        if regular:
            c.execute("INSERT INTO regular_sales VALUES (%s)", (deal,))
        c.execute("INSERT INTO inventory VALUES (%s,%s,%s,0)", (deal,stock,stock))
        db.commit()
        return deal


def snapshot(db, deal):
    with db.cursor() as c:
        c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        c.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        try:
            c.execute("SELECT initial_qty-available_qty AS deducted FROM inventory WHERE deal_id=%s", (deal,))
            inventory = c.fetchone()
            if not inventory:
                raise ValueError("unknown deal")
            c.execute("""
                SELECT o.id,o.status,o.price_krw,BIN_TO_UUID(o.admission_id) AS merchant,
                       p.status AS payment,p.amount_krw,CONVERT(p.pg_reference USING ascii) AS reference,
                       e.status AS delivery,c.id AS coupon,pe.event_id AS consumed
                FROM orders o LEFT JOIN payments p ON p.order_id=o.id
                LEFT JOIN outbox_events e ON e.payment_id=p.id AND e.event_type='payment.approved.v1'
                LEFT JOIN coupons c ON c.order_id=o.id
                LEFT JOIN processed_events pe ON pe.event_id=e.event_id AND pe.consumer_name='coupons-v1'
                WHERE o.deal_id=%s
            """,(deal,))
            rows = c.fetchall()
        finally:
            db.rollback()
    return inventory["deducted"], rows


def pg_match(row):
    url = os.getenv("PG_URL","http://127.0.0.1:8091") + "/charges/" + row["merchant"]
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            pg = json.load(response)
    except urllib.error.HTTPError as exc:
        return exc.code == 404 and row["status"] == "EXPIRED"
    except (OSError,ValueError):
        return False
    return (row["payment"] in ("APPROVED","DECLINED") and pg.get("status")==row["payment"]
            and pg.get("amount")==row["amount_krw"] and pg.get("reference")==row["reference"]
            and pg.get("merchantId")==row["merchant"])


def inspect(deducted, rows, expected=None):
    bad = []
    paid = approved = coupons = amount = total = pending = undelivered = 0
    for r in rows:
        ok = r["status"] == "PAID"
        paid += ok
        approved += r["payment"] == "APPROVED"
        coupons += r["coupon"] is not None
        amount += (r["amount_krw"] or 0) if r["payment"] == "APPROVED" else 0
        total += r["price_krw"] if ok else 0
        pending += r["status"] in ("RESERVED","PAYING")
        undelivered += ok and (r["delivery"]!="PUBLISHED" or not r["coupon"] or not r["consumed"])
        valid = {"PAID":"APPROVED","CANCELLED":"DECLINED","EXPIRED":None}
        if (r["status"] not in valid or valid.get(r["status"]) != r["payment"]
                or (r["payment"] and r["amount_krw"] != r["price_krw"])
                or (ok and (r["delivery"]!="PUBLISHED" or not r["coupon"] or not r["consumed"]))
                or (not ok and any((r["delivery"],r["coupon"],r["consumed"])))):
            bad.append(r["id"])
    passed = (bool(rows) and not bad and deducted == paid == approved == coupons and amount == total
              and (expected is None or approved == expected))
    return dict(db_ok=passed, orders=len(rows), deducted=deducted, paid=paid, approved=approved,
                coupons=coupons, approvedKrw=amount, orderKrw=total, pending=pending,
                undelivered=undelivered, badOrders=bad[:10])


def verify(db, deal, timeout, expected=None):
    started = time.monotonic()
    while True:
        deducted,rows = snapshot(db, deal)
        result = inspect(deducted, rows, expected)
        elapsed = time.monotonic()-started
        if result["db_ok"] or elapsed >= timeout:
            break
        time.sleep(.25)
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        mismatch = [r["id"] for r,ok in zip(rows,pool.map(pg_match,rows)) if not ok]
    return dict(result, deal=str(deal), dbWaitSeconds=round(elapsed,3), pgMismatches=mismatch[:10],
                passed=result["db_ok"] and not mismatch)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("deal",type=int)
    parser.add_argument("--timeout",type=float,default=60)
    parser.add_argument("--expected",type=int)
    args = parser.parse_args()
    with connect() as db:
        result = verify(db,args.deal,args.timeout,args.expected)
    print(json.dumps(result))
    sys.exit(0 if result["passed"] else 1)
