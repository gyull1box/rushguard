"""Export aggregate capacity evidence from ordered soak directories, including failures."""
import argparse
import csv
import json
from pathlib import Path
import re
from math import ceil


def p95(values):
    return round(sorted(values)[ceil(len(values)*.95)-1]/1000, 3) if values else None


def stage(root, seconds=90):
    data = json.loads((root/"summary.json").read_text())
    run, obs = data["run"], data["observation"]
    k, r = run["k6"], run["reconciliation"]
    if (run["seconds"], run["ledgerMode"], run["timings"], k["phase"], k["profile"]) != (
            seconds, "wal", True, "payment", "soak") or run["vus"] not in (128, 256):
        raise ValueError(f"Expected {seconds}s WAL checkout soak with timings and 128 or 256 VUs")
    with (root/"series.csv").open() as stream:
        series = list(csv.DictReader(stream))
    load = [x for x in series if x["phase"] == "load" and float(x["seconds"]) < run["seconds"]]
    if len(load) < 2:
        raise ValueError("Missing load samples")
    samples = [{key:float(x[key]) if key == "seconds" else int(x[key]) for key in
                ("seconds","orders","paid","issued","waiting","active","unresolved","outbox","unissued")}
               for x in load]
    a, b = samples[0], samples[-1]
    if b["seconds"] <= a["seconds"]:
        raise ValueError("Invalid sample interval")
    throughput = {key:round((b[key]-a[key])/(b["seconds"]-a["seconds"]), 2)
                  for key in ("orders","paid","issued")}
    calls = [tuple(map(int, m)) for m in re.findall(
        r"beginUs=([0-9]+) gatewayUs=([0-9]+) finishUs=([0-9]+)", (root/"flash.log").read_text())]
    ledger = [tuple(map(int, m)) for m in re.findall(
        r"ledgerUs=([0-9]+) commitUs=([0-9]+)", (root/"pg.log").read_text())]
    spans = {key:p95([row[i] for row in calls]) for i,key in enumerate(("begin","gateway","finish"))}
    spans.update(ledger=p95([row[0] for row in ledger]), commit=p95([row[1] for row in ledger]),
                 outsideCommit=p95([x-y for x,y in ledger]))
    def count(name):
        return k[name].get("count", 0)

    cooldown = [dict(seconds=float(x["seconds"]), paid=int(x["paid"]), issued=int(x["issued"]),
                     unissued=int(x["unissued"]), outbox=int(x["outbox"])) for x in series
                if x["phase"] in ("stop", "cooldown")]
    latency = {key:round(k[key+"_ms"]["p(95)"], 2) for key in
               ("checkout","admission","order","payment","early_checkout","late_checkout")}
    passed = bool(run["passed"] and obs["passed"] and r["passed"] and count("iterations") == r["paid"]
                  and not count("dropped_iterations") and not k["technical_errors"]["rate"])
    return dict(vus=run["vus"], rate=run["rate"], permits=run["permits"], passed=passed, gates=obs["gates"],
                counts={key:count(key) for key in ("iterations","registered","admitted","reserved",
                        "approved_sync","deferred","dropped_iterations","throttled","sold_out")},
                technicalErrorRate=k["technical_errors"]["rate"], checkoutP99=round(k["checkout_ms"]["p(99)"],2),
                orderP99=round(k["order_ms"]["p(99)"],2), p95Ms=latency, tps=throughput,
                spanP95Ms=spans, syncSamples=len(calls), ledgerSamples=len(ledger), pg=obs["pgHttp"],
                peaks={key:obs["metrics"][key]["peak"] for key in
                       ("cpuPct","waiting","active","acquireMaxMs","unresolved","outbox","unissued","breaker","lagMax")},
                connectionTimeouts=obs["timeoutDelta"], reconciliation={k:v for k,v in r.items() if k!="badOrders"},
                badOrderCount=len(r["badOrders"]), samples=samples, cooldown=cooldown)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directories", nargs="+", type=Path)
    paths = parser.parse_args().directories
    if len(set(p.resolve() for p in paths)) != len(paths):
        parser.error("Duplicate input")
    print(json.dumps([stage(p) for p in paths], indent=2, allow_nan=False))
