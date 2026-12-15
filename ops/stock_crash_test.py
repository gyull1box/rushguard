"""Crash only the Java and Redis subprocesses started by this isolated Linux test."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import urllib.request
from reconciliation.check import connect, seed


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(condition, seconds):
    start = time.monotonic()
    while time.monotonic()-start < seconds:
        try:
            if condition():
                return round(time.monotonic()-start, 2)
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(.2)
    raise TimeoutError("Test condition not met")


def run(args, db, directory, log):
    http_port, redis_port = port(), port()
    base = "http://127.0.0.1:" + str(http_port)
    children = []

    def launch(*cmd):
        child = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        children.append(child)
        return child

    def redis(*cmd):
        return subprocess.check_output(["redis-cli","-p",str(redis_port),"--raw",*cmd],
                                       text=True,stderr=subprocess.DEVNULL).strip()

    def start_redis():
        proc = launch(args.redis, "--port", str(redis_port), "--bind", "127.0.0.1",
                      "--dir",directory,"--save","","--appendonly","no")
        wait_for(lambda: redis("PING")=="PONG", 10)
        assert proc.poll() is None
        return proc

    def request(path, buyer=None, token=None):
        headers = {}
        if buyer:
            headers["X-Buyer-Id"] = str(buyer)
        if token:
            headers["X-Admission-Id"] = token
        req = urllib.request.Request(base+path,headers=headers,method="POST" if buyer else "GET")
        with urllib.request.urlopen(req,timeout=8) as response:
            return json.load(response)

    def start_app():
        proc = launch("java","-Xmx384m","-jar",args.jar,"--server.address=127.0.0.1",
                      "--server.port="+str(http_port),"--spring.profiles.active=payment",
                      "--spring.kafka.listener.auto-startup=false","--deal.strategy=LUA",
                      "--deal.redis=redis://127.0.0.1:"+str(redis_port))
        wait_for(lambda: request("/actuator/health")["status"]=="UP", 90)
        assert proc.poll() is None
        return proc

    try:
        with db.cursor() as c:
            c.execute("SELECT COUNT(*) AS n FROM deals")
            if c.fetchone()["n"]:
                raise ValueError("Use a dedicated empty schema")
            c.execute("SET time_zone='+00:00'")
            deal = seed(db, 10)
            key = "deal:{" + str(deal) + "}:stock"
            path = "/deals/" + str(deal)
            server = start_redis()
            app = start_app()
            ticket = request(path+"/queue",1)["admissionId"]
            receipt = request(path+"/orders",1,ticket)
            assert redis("HGET",key,"left")=="9"
            token = request(path+"/queue",2)["admissionId"]
            # Block the second reservation between Redis hold and MySQL commit.
            db.begin()
            c.execute("SELECT * FROM inventory WHERE deal_id=%s FOR UPDATE",(deal,))
            with ThreadPoolExecutor(1) as pool:
                pool.submit(request,path+"/orders",2,token)
                wait_for(lambda: redis("HGET",key,"left")=="8", 4)
                app.kill()
                app.wait(10)
                db.rollback()
            assert redis("ZCARD",key+":pending")=="1"
            started = time.monotonic()
            app = start_app()
            wait_for(lambda: redis("HGET",key,"left")=="9" and redis("ZCARD",key+":pending")=="0", 40)
            recovered = round(time.monotonic()-started,2)
            c.execute("SELECT COUNT(*) AS n FROM orders WHERE deal_id=%s",(deal,))
            assert c.fetchone()["n"]==1

            # Force Redis loss while the expiry worker commits a durable return.
            server.kill()
            server.wait(10)
            c.execute("""UPDATE orders SET created_at=UTC_TIMESTAMP()-INTERVAL 10 MINUTE,
                         expires_at=UTC_TIMESTAMP()-INTERVAL 1 MINUTE WHERE id=%s""",(receipt["orderId"],))

            def failed_sync():
                c.execute("""SELECT i.available_qty,r.failures FROM inventory i
                             JOIN stock_recovery r USING(deal_id) WHERE deal_id=%s""",(deal,))
                row = c.fetchone()
                return row["available_qty"]==10 and row["failures"]>0

            wait_for(failed_sync, 40)
            start_redis()
            restored = wait_for(lambda: redis("HGET",key,"left")=="10", 90)
            c.execute("""SELECT COUNT(*) AS movements,SUM(delta) AS net
                         FROM stock_movements WHERE deal_id=%s""",(deal,))
            assert c.fetchone()==dict(movements=2,net=0)
            assert redis("HGET",key,"version")=="2"
            print(json.dumps(dict(deal=str(deal), restartAndRepairSeconds=recovered,
                                  redisRepairSeconds=restored, left=10, movements=2, net=0)))
    finally:
        db.rollback()
        for child in reversed(children):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(12)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--isolated-db",action="store_true",required=True)
    parser.add_argument("--jar",default="target/timedeal-0.1.0-SNAPSHOT.jar")
    parser.add_argument("--redis",default="redis-server")
    args = parser.parse_args()
    Path("target").mkdir(exist_ok=True)
    with connect() as db, tempfile.TemporaryDirectory() as directory, open("target/stock-crash.log","w") as log:
        run(args, db, directory, log)
