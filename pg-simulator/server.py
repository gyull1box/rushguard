"""Local-only mock card processor. No real payment data."""
import argparse
import json
import sqlite3
import time
import uuid
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

parser = argparse.ArgumentParser()
parser.add_argument("--bind", default="127.0.0.1")
parser.add_argument("--port", type=int, default=8091)
parser.add_argument("--db", default="pg-simulator/ledger.sqlite")
args = parser.parse_args()
with closing(sqlite3.connect(args.db)) as db:
    db.execute("CREATE TABLE IF NOT EXISTS charges (merchant_id TEXT PRIMARY KEY, "
               "amount INTEGER NOT NULL, status TEXT NOT NULL, reference TEXT UNIQUE NOT NULL)")


class Processor(BaseHTTPRequestHandler):
    def reply(self, code, data):
        body = json.dumps(data).encode()
        self.send_response(code)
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
        if mode == "down":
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
        with closing(sqlite3.connect(args.db)) as conn:
            if create:
                decision = "DECLINED" if mode == "decline" else "APPROVED"
                with conn:
                    conn.execute("INSERT INTO charges VALUES (?, ?, ?, ?) "
                                 "ON CONFLICT(merchant_id) DO NOTHING",
                                 (key, amount, decision, str(uuid.uuid4())))
            row = conn.execute("SELECT amount, status, reference FROM charges WHERE merchant_id=?",
                               (key,)).fetchone()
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


server = ThreadingHTTPServer((args.bind, args.port), Processor)
server.mode = "normal"
server.serve_forever()
