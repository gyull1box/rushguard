"""Compare fixed and adaptive admission on fresh deals in a disposable environment."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request
from isolation_benchmark import child, port, post, url
from reconciliation.check import connect, seed


def rate(base):
    with urllib.request.urlopen(base+"/actuator/prometheus",timeout=4) as response:
        for line in response.read().decode().splitlines():
            if line.startswith("admission_rate{"):
                return int(float(line.split()[-1]))
    raise RuntimeError("Missing admission rate")


def wait_ready(base, proc, adaptive):
    for _ in range(240):
        if proc.poll() is not None:
            raise RuntimeError("JVM exited; see experiment logs")
        try:
            with urllib.request.urlopen(base+"/actuator/health",timeout=3) as res:
                if json.load(res)["status"] == "UP" and (not adaptive or rate(base)==50):
                    return
        except OSError:
            pass
        time.sleep(.5)
    raise TimeoutError("Waiting for healthy server and full admission rate")


def trial(db, base, output, adaptive):
    deal = seed(db, 40)
    env = dict(os.environ, SERVER=base, DEAL=str(deal), REPORT=str(output), K6_NO_USAGE_REPORT="true")
    with db.cursor() as c:
        db.begin()
        try:
            c.execute("SELECT available_qty FROM inventory WHERE deal_id=%s FOR UPDATE", (deal,))
            with subprocess.Popen([env.get("K6","k6"), "run", "--quiet", "load/admission.js"], env=env) as k6:
                try:
                    start = time.monotonic()
                    time.sleep(2)
                    during = rate(base) if adaptive else 50
                    time.sleep(max(0, 3.8 - (time.monotonic()-start)))
                finally:
                    db.rollback()
                if k6.wait(55):
                    raise RuntimeError("k6 failed")
        finally:
            db.rollback()
        result = json.loads(output.read_text())
        c.execute("""SELECT initial_qty-available_qty AS deducted,
                  (SELECT COUNT(*) FROM orders WHERE deal_id=i.deal_id) AS orders,
                  (SELECT COUNT(*) FROM stock_movements WHERE deal_id=i.deal_id AND delta=-1) AS movements
                  FROM inventory i WHERE deal_id=%s""",(deal,))
        counts = c.fetchone()
        result.update(deal=str(deal), duringRate=during, db=counts)
        print(output.name, result,flush=True)
        if (result["buyers"] != 40 or result["other"] or result["reserved"]+result["order503"] != 40
                or any(n != result["reserved"] for n in counts.values())):
            raise RuntimeError("Missing buyer, unexpected error or inventory mismatch")
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--isolated-db", required=True, action="store_true")
    parser.parse_args()
    root = Path("load/results") / ("admission-"+str(time.time_ns()))
    root.mkdir(parents=True)
    print(root, flush=True)
    results = {}
    with connect() as db:
        for label, burst, capacity, adaptive in [
                ("fixed",50,100,False), ("smoothed",4,100,False),
                ("capped",4,8,False), ("adaptive",4,100,True)]:
            number = port()
            base = url(number)
            results[label] = []
            with child(root/(label+".log"), "java", "-Xmx384m", "-jar", "target/timedeal-0.1.0-SNAPSHOT.jar",
                       "--server.address=127.0.0.1","--server.port="+str(number),"--spring.profiles.active=flash",
                       "--spring.datasource.hikari.maximum-pool-size=8",  # no coupon listener in this scenario
                       "--deal.queue.adaptive="+str(adaptive).lower(),"--deal.queue.burst="+str(burst),
                       "--deal.strategy=PESSIMISTIC","--stock.recovery.enabled=false",
                       "--deal.queue.permits-per-second=50","--deal.queue.capacity="+str(capacity)) as proc:
                wait_ready(base,proc,adaptive)
                warm = seed(db, 5)
                for i in range(1,6):
                    path = f"/deals/{warm}"
                    token = post(base,path+"/queue",i)["admissionId"]
                    if not token:
                        time.sleep(.3)
                        token = post(base,path+"/queue",i)["admissionId"]
                    if not token:
                        raise RuntimeError("Warm-up admission failed")
                    post(base,path+"/orders",i,token)
                for i in range(3):
                    wait_ready(base,proc,adaptive)
                    result = trial(db,base,root/f"{label}-{i}.json",adaptive)
                    results[label].append(result)
                    (root/"results.json").write_text(json.dumps(results,indent=2))
                wait_ready(base,proc,adaptive)
    if any(r["order503"] or r["duringRate"] != 1 for r in results["adaptive"]):
        raise RuntimeError("Dynamic admission missed the target")


if __name__ == "__main__":
    main()
