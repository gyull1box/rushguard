"""Create synthetic PAID orders on a dedicated local DB and measure backlog drain."""
import argparse
import json
import time
import uuid
from reconciliation.check import connect


def run(db, size, timeout):
    # Make all events visible in a single commit. No real PG traffic is generated.
    with db.cursor() as c:
        db.begin()
        c.execute("""INSERT INTO deals(title,price_krw,starts_at,ends_at)
                     VALUES ('relay-benchmark',10000,UTC_TIMESTAMP(),UTC_TIMESTAMP()+INTERVAL 1 HOUR)""")
        deal = c.lastrowid
        c.execute("INSERT INTO inventory VALUES (%s,%s,0,%s)", (deal,size,size))
        c.executemany("""INSERT INTO orders(deal_id,buyer_id,admission_id,price_krw,status,expires_at)
                         VALUES (%s,%s,%s,10000,'PAID',UTC_TIMESTAMP()+INTERVAL 5 MINUTE)""",
                      [(deal,i+1,uuid.uuid4().bytes) for i in range(size)])
        c.execute("""INSERT INTO payments(order_id,idempotency_key,request_hash,pg_reference,amount_krw,status)
                     SELECT id,UUID(),UNHEX(SHA2(admission_id,256)),UUID(),price_krw,'APPROVED'
                     FROM orders WHERE deal_id=%s""", (deal,))
        c.execute("""SELECT p.id,p.order_id FROM payments p JOIN orders o ON o.id=p.order_id
                     WHERE o.deal_id=%s""", (deal,))
        events = []
        for row in c.fetchall():
            event = uuid.uuid4()
            payload = dict(eventId=str(event),orderId=row["order_id"],paymentId=row["id"],amountKrw=10000)
            events.append((event.bytes,row["id"],json.dumps(payload)))
        c.executemany("""INSERT INTO outbox_events(event_id,payment_id,event_type,payload)
                         VALUES (%s,%s,'payment.approved.v1',%s)""",events)
        db.commit()
        start = time.monotonic()
        published = issued = None
        while True:
            c.execute("""SELECT COUNT(*) AS events, SUM(e.status='PUBLISHED') AS published,
                         SUM(e.status='FAILED') AS failed, SUM(e.attempts) AS attempts,
                         COUNT(c.id) AS coupons,COUNT(pe.event_id) AS processed
                         FROM orders o JOIN payments p ON p.order_id=o.id
                         JOIN outbox_events e ON e.payment_id=p.id
                         LEFT JOIN coupons c ON c.order_id=o.id
                         LEFT JOIN processed_events pe ON pe.event_id=e.event_id AND pe.consumer_name='coupons-v1'
                         WHERE o.deal_id=%s""", (deal,))
            counts = {k:int(v) for k,v in c.fetchone().items()}
            elapsed = time.monotonic()-start
            if counts["published"] == size and published is None:
                published = elapsed
            if counts["coupons"] == counts["processed"] == size and issued is None:
                issued = elapsed
            if published and issued:
                return dict(deal=str(deal),**counts,publishSeconds=round(published,3),
                            couponSeconds=round(issued,3),publishedPerSecond=round(size/published,2))
            if elapsed >= timeout or counts["failed"]:
                raise RuntimeError((deal,counts))
            time.sleep(.05)


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--isolated-db", action="store_true", required=True,
                     help="Use only a disposable local DB and broker. Synthetic orders remain.")
    cli.add_argument("--events", type=int, default=1200)
    cli.add_argument("--runs", type=int, default=3)
    cli.add_argument("--timeout", type=int, default=120)
    args = cli.parse_args()
    if min(args.events,args.runs,args.timeout)<1:
        cli.error("positive values required")
    with connect() as db:
        with db.cursor() as cursor:
            cursor.execute("SET time_zone='+00:00'")
            cursor.execute("""SELECT COUNT(*) AS other FROM deals WHERE title <> 'relay-benchmark'""")
            if cursor.fetchone()["other"]:
                cli.error("Use an isolated benchmark database")
        for i in range(args.runs+1):
            result = run(db, 200 if i==0 else args.events,args.timeout)
            print(json.dumps(dict(run=i,**result)),flush=True)
