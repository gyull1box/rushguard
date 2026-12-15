"""Run from repository root against isolated local services."""
import json
import os
import pathlib
import subprocess
import sys
import time
import urllib.request
from reconciliation.check import connect, seed, verify

root = pathlib.Path("load/results")
root.mkdir(exist_ok=True)
fault = os.getenv("FAULT","normal")
if fault not in ("normal","lost","slow","down"):
    raise ValueError("FAULT must be normal, lost, slow or down")


def set_mode(mode):
    url = os.getenv("PG_URL","http://127.0.0.1:8091")
    with urllib.request.urlopen(urllib.request.Request(url+"/mode/"+mode,method="PUT"),timeout=3) as res:
        if json.load(res)["mode"] != mode:
            raise RuntimeError("PG mode was not applied")


stock = int(os.getenv("STOCK","120"))
with connect() as db:
    deal = seed(db, stock)
    report = root / f"{deal}.json"
    env = dict(os.environ, DEAL=str(deal), REPORT=str(report), K6_NO_USAGE_REPORT="true")
    cmd = [env.get("K6","k6"),"run","--quiet"]
    if "K6_PROMETHEUS_RW_SERVER_URL" in env:
        cmd.extend(["-o","experimental-prometheus-rw"])
    print("deal",deal,flush=True)
    if fault != "normal":
        set_mode(fault)
    try:
        start = time.monotonic()
        proc = subprocess.run(cmd+["load/spike.js"], env=env, stdout=subprocess.DEVNULL)
    finally:
        if fault != "normal":
            set_mode("normal")
    if not report.exists():
        sys.exit(proc.returncode or 1)
    data = json.loads(report.read_text())
    data["exitCode"] = proc.returncode
    data["fault"] = fault
    data["stock"] = stock
    data["parameters"] = {name:env[name] for name in (
        "BUYERS","VUS","MAX_VUS","PEAK","MIN_RESERVED_TPS","MIN_QUEUE_RPS") if name in env}
    if data["phase"]=="payment":
        expected = min(stock,int(data["iterations"].get("count",0)))
        result = verify(db,deal,int(env.get("WAIT_SECONDS","90")),expected)
        data["settlement"] = result
        data["wallSeconds"] = round(time.monotonic()-start,3)
    report.write_text(json.dumps(data,indent=2)+"\n")
    print(json.dumps(data))
    sys.exit(proc.returncode or int(not data.get("settlement",{}).get("passed",True)))
