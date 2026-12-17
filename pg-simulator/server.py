"""Local-only mock card processor. No real payment data."""
import argparse
import json
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from threading import Lock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

parser = argparse.ArgumentParser()
parser.add_argument("--bind", default="127.0.0.1")
parser.add_argument("--port", type=int, default=8091)
parser.add_argument("--backlog", type=int, default=ThreadingHTTPServer.request_queue_size)
parser.add_argument("--db", default="pg-simulator/ledger.sqlite")
parser.add_argument("--timings", action="store_true")
parser.add_argument("--delay-ms", type=int, default=0)
parser.add_argument("--recovery-outage", action="store_true",
                    help="Return 503 in [20,25)s after first charge endpoint access")
parser.add_argument("--ledger-mode", choices=("legacy", "wal"), default="wal")
args = parser.parse_args()
if not 0 <= args.delay_ms <= 10000:
    parser.error("delay-ms must be 0..10000")
if args.backlog < 1:
    parser.error("backlog must be positive")


class ProcessorServer(ThreadingHTTPServer):
    request_queue_size = args.backlog
    first_call = None

    def in_outage(self):
        with self.clock_lock:
            now = time.monotonic()
            if self.first_call is None:
                self.first_call = now
            return 20 <= now - self.first_call < 25


@contextmanager
def ledger(server):
    if server.shared is None:
        with closing(sqlite3.connect(args.db)) as conn:
            yield conn
    else:
        # SQLite transactions belong to the connection. Never share one concurrently.
        with server.writer:
            yield server.shared


class Processor(BaseHTTPRequestHandler):
    def log_request(self, code="-", size="-"):
        if args.timings and hasattr(self, "ledger_us"):
            self.log_message('"%s" %s %s ledgerUs=%d commitUs=%d',
                             self.requestline, str(code), str(size), self.ledger_us, self.commit_us)
        else:
            super().log_request(code, size)

    def reply(self, code, data):
        body = json.dumps(data).encode()
        self.send_response(code)
        # BaseHTTPRequestHandler serves one request per HTTP/1.0 connection.
        self.send_header("Connection", "close")
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_PUT(self):
        mode = self.path.removeprefix("/mode/")
        if mode not in ("normal", "decline", "slow", "down", "lost"):
            return self.reply(400, {})
        self.server.mode = mode
        self.reply(200, {"mode": mode})

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"mode": self.server.mode})
        self.charge(False)

    def do_POST(self):
        self.charge(True)

    def charge(self, create):
        mode = self.server.mode
        if mode == "down" or (args.recovery_outage and self.server.in_outage()):
            return self.reply(503, {})
        try:
            if not self.path.startswith("/charges/"):
                raise ValueError()
            key = str(uuid.UUID(self.path[len("/charges/"):]))
            if create:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 19:
                    raise ValueError()
                amount = int(self.rfile.read(length))
                if not 0 < amount < 2**63:
                    raise ValueError()
        except ValueError:
            return self.reply(400, {})
        # Delay each lookup and charge outside the SQLite writer lock.
        if args.delay_ms:
            time.sleep(args.delay_ms / 1000)
        started = time.perf_counter_ns()
        with ledger(self.server) as conn:
            if create:
                decision = "DECLINED" if mode == "decline" else "APPROVED"
                with conn:
                    conn.execute("INSERT INTO charges VALUES (?, ?, ?, ?) "
                                 "ON CONFLICT(merchant_id) DO NOTHING",
                                 (key, amount, decision, str(uuid.uuid4())))
                    committing = time.perf_counter_ns()
                self.commit_us = (time.perf_counter_ns() - committing) // 1000
            row = conn.execute("SELECT amount, status, reference FROM charges WHERE merchant_id=?",
                               (key,)).fetchone()
        if create:
            self.ledger_us = (time.perf_counter_ns() - started) // 1000
        if not row:
            return self.reply(404, {})
        if create and row[0] != amount:
            return self.reply(409, {})
        if create and mode == "lost":
            self.close_connection = True
            return
        if create and mode == "slow":
            time.sleep(3)
        self.reply(200, dict(merchantId=key, amount=row[0], status=row[1], reference=row[2]))


with closing(sqlite3.connect(args.db, check_same_thread=False)) as db:
    journal = "WAL" if args.ledger_mode == "wal" else "DELETE"
    if db.execute("PRAGMA journal_mode=" + journal).fetchone()[0].upper() != journal:
        raise RuntimeError("Requested SQLite journal mode unavailable")
    db.execute("PRAGMA synchronous=FULL")
    db.execute("CREATE TABLE IF NOT EXISTS charges (merchant_id TEXT PRIMARY KEY, "
               "amount INTEGER NOT NULL, status TEXT NOT NULL, reference TEXT UNIQUE NOT NULL)")
    with ProcessorServer((args.bind, args.port), Processor) as server:
        server.daemon_threads = False  # drain handlers before closing the shared DB
        server.mode = "normal"
        server.writer = Lock()
        server.clock_lock = Lock()
        print(f"delayMs={args.delay_ms} recoveryOutage={args.recovery_outage} backlog={args.backlog}", flush=True)
        server.shared = db if args.ledger_mode == "wal" else None
        server.serve_forever()
