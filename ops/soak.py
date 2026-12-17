"""Sustained local checkout test. Run from the repository root with dedicated services."""
import argparse
import hashlib
from http.server import ThreadingHTTPServer
from contextlib import ExitStack, closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import time
from types import SimpleNamespace
import urllib.request
import urllib.error

from chaos import start, require
from reconciliation.check import connect, seed, snapshot, inspect


def redis(*args):
    return subprocess.check_output(["redis-cli", "-h", "127.0.0.1", "-p",
        os.getenv("REDIS_PORT", "6379"), "--raw", *args], text=True, timeout=4).strip()


class ScrapeTimeout(Exception):
    pass


def sample(base, db, deal, elapsed, phase):
    try:
        with urllib.request.urlopen(base+"/actuator/prometheus", timeout=5) as res:
            lines = res.read().decode().splitlines()
    except (TimeoutError, urllib.error.URLError) as exc:
        if not isinstance(getattr(exc, "reason", exc), TimeoutError):
            raise
        raise ScrapeTimeout from exc
    metrics = {}
    for line in lines:
        if line.startswith(("jvm_memory_used_bytes", "jvm_gc_live_data_size_bytes",
                "jvm_gc_pause_seconds_count", "jvm_threads_live_threads", "process_files_open_files",
                "hikaricp_connections", "kafka_consumer_fetch_manager_records_lag_max",
                "outbox_", "payment_unresolved", "pg_breaker_open", "process_cpu_usage",
                "admission_payment_", "admission_rate", "pg_recovery_", "pg_bulkhead_limit", "pg_deferred_total")):
            name, value = line.rsplit(" ", 1)
            metrics[name] = value
    info = dict(line.split(":",1) for line in redis("INFO","memory").splitlines() if ":" in line)
    with db.cursor() as c:
        c.execute("""SELECT COUNT(*) AS orders, COUNT(cp.id) AS issued,
                    COALESCE(SUM(o.status='PAID'),0) AS paid FROM orders o
                    LEFT JOIN coupons cp ON cp.order_id=o.id WHERE o.deal_id=%s""", (deal,))
        counts = {k:int(v) for k,v in c.fetchone().items()}
    return dict(seconds=round(elapsed,2), phase=phase, redisBytes=int(info["used_memory"]),
                redisKeys=int(redis("DBSIZE")), metrics=metrics, **counts)


def reconcile(db, deal, expected, output, stock):
    start_time = time.monotonic()
    while True:
        deducted, rows = snapshot(db, deal)
        report = inspect(deducted, rows, expected)
        if report["db_ok"] or time.monotonic()-start_time > 60:
            break
        time.sleep(1)
    with closing(sqlite3.connect(output/"pg.sqlite")) as ledger:
        charges = set(ledger.execute("SELECT merchant_id,amount,status,reference FROM charges"))
    approvals = {(r["merchant"], r["amount_krw"], r["payment"], r["reference"]) for r in rows}
    key = f"deal:{{{deal}}}:stock"
    with db.cursor() as c:
        c.execute("SELECT COUNT(*) AS n FROM stock_movements WHERE deal_id=%s AND delta=-1", (deal,))
        movements = c.fetchone()["n"]
    report.update(reconcileSeconds=round(time.monotonic()-start_time, 3), pgRows=len(charges), ledgerMismatch=len(charges ^ approvals),
                  stockMovements=movements, redisLeft=int(redis("HGET",key,"left")),
                  redisPending=int(redis("ZCARD",key+":pending")))
    report["passed"] = (report["db_ok"] and len(rows)==len(charges)==movements==expected
                        and not report["ledgerMismatch"] and not report["redisPending"]
                        and report["redisLeft"]==stock-deducted)
    return report


def run(args, root):
    seconds, rate = args.seconds, args.rate
    jar = Path(args.app_jar or "target/timedeal-0.1.0-SNAPSHOT.jar")
    digest = hashlib.sha256(jar.read_bytes()).hexdigest()
    stock = seconds*rate + rate*10
    with connect() as db, tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        with db.cursor() as c:
            c.execute("SELECT COUNT(*) AS n FROM deals")
            require(c.fetchone()["n"]==0 and redis("DBSIZE")=="0", "Use fresh MySQL and Redis")
        broker, _, base, _ = start(stack, root, Path(tmp),
            SimpleNamespace(port=int(os.getenv("MYSQL_PORT","3306"))),
            SimpleNamespace(port=int(os.getenv("REDIS_PORT","6379"))),
            lifetime=seconds+600, flash_only=True, timings=args.timings, ledger_mode=args.ledger_mode,
            permits=args.permits, app_jar=args.app_jar, coupon_case=args.coupon_case,
            payment_backpressure=args.payment_backpressure, pg_delay_ms=args.pg_delay_ms,
            recovery_outage=args.recovery_outage, recovery_parallelism=args.recovery_parallelism,
            pg_capacity=args.pg_capacity, pg_backlog=args.pg_backlog)
        deal = seed(db, stock)
        env = dict(os.environ, BASE_URL=base, PROFILE="soak", PHASE="payment", DEAL=str(deal),
                   VUS=str(args.vus), SOAK_SECONDS=str(seconds), SOAK_RATE=str(rate),
                   REPORT=str(root/"k6.json"), K6_NO_USAGE_REPORT="true")
        scrape_timeouts = []
        with (root/"samples.jsonl").open("w") as stream:
            def collect(phase):
                require(broker.poll() is None, "Kafka broker exited early")
                row = sample(base,db,deal,time.monotonic()-started,phase)
                print(json.dumps(row),file=stream,flush=True)
                print(phase,row["seconds"],row["orders"],row["issued"],flush=True)

            started = time.monotonic()
            collect("idle")
            with (root/"k6.log").open("w") as log, subprocess.Popen(
                    [env.get("K6","k6"),"run","--quiet","load/spike.js"],
                    env=env,stdout=log,stderr=subprocess.STDOUT) as proc:
                try:
                    while proc.poll() is None:
                        try:
                            proc.wait(timeout=2 if args.recovery_outage else 10)
                        except subprocess.TimeoutExpired:
                            try:
                                collect("load")
                            except ScrapeTimeout:
                                # Preserve the load schedule and fail the observation separately.
                                scrape_timeouts.append(round(time.monotonic()-started, 2))
                                print("scrape timeout", scrape_timeouts[-1], flush=True)
                finally:
                    if proc.poll() is None:
                        proc.terminate()
                        proc.wait(timeout=10)
            collect("stop")
            for _ in range(3):
                time.sleep(10)
                collect("cooldown")
        k6 = json.loads((root/"k6.json").read_text())
        expected = int(k6["iterations"]["count"])
        result = reconcile(db,deal,expected,root,stock)
        passed = (proc.returncode==0 and result["passed"] and expected >= seconds*rate-1
                  and k6["reserved"]["count"] == expected and not k6["technical_errors"]["rate"]
                  and not k6["dropped_iterations"]["count"])
        report = dict(seconds=seconds, rate=rate, vus=args.vus, permits=args.permits, stock=stock, k6=k6,
                      couponCase=args.coupon_case, jarSha256=digest, paymentBackpressure=args.payment_backpressure,
                      pgDelayMs=args.pg_delay_ms, recoveryOutage=args.recovery_outage,
                      recoveryParallelism=args.recovery_parallelism, pgCapacity=args.pg_capacity,
                      pgBacklog=args.pg_backlog,
                      ledgerMode=args.ledger_mode, timings=args.timings,
                      reconciliation=result, scrapeTimeouts=scrape_timeouts, passed=passed and not scrape_timeouts)
        (root/"report.json").write_text(json.dumps(report,indent=2))
        print(result,flush=True)
        require(report["passed"], "Soak gates failed, see report.json and k6.log")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--isolated-db", action="store_true", required=True)
    parser.add_argument("--ledger-mode", choices=("legacy", "wal"), default="wal")
    parser.add_argument("--timings", action="store_true", help="Trace transaction and PG durations for local analysis")
    parser.add_argument("--seconds", type=int, default=900)
    parser.add_argument("--rate", type=int, default=8)
    parser.add_argument("--coupon-case", choices=list("ABCD"), help="A/B shared, C/D isolated, B/D batched")
    parser.add_argument("--app-jar", help="Local Spring Boot JAR for controlled comparisons")
    parser.add_argument("--payment-backpressure", action="store_true")
    parser.add_argument("--pg-delay-ms", type=int, default=0)
    parser.add_argument("--recovery-outage", action="store_true")
    parser.add_argument("--recovery-parallelism", type=int, default=4)
    parser.add_argument("--pg-capacity", type=int, default=8)
    parser.add_argument("--pg-backlog", type=int, default=ThreadingHTTPServer.request_queue_size)
    parser.add_argument("--vus", type=int, default=32)
    parser.add_argument("--permits", type=int, default=50)
    args = parser.parse_args()
    if not (0 <= args.pg_delay_ms <= 10000 and args.pg_backlog > 0
            and 1 <= args.recovery_parallelism <= min(12, args.pg_capacity)):
        parser.error("Invalid PG delay, recovery parallelism or PG capacity")
    if not (60 <= args.seconds <= 6600 and 1 <= args.rate <= 200
            and 1 <= args.vus <= 256 and 1 <= args.permits <= 200):
        parser.error("seconds must be 60..6600 and rate and permits 1..200, vus 1..256")
    root = Path("load/results") / ("soak-"+str(time.time_ns()))
    root.mkdir(parents=True)
    print(root,flush=True)
    run(args,root)
