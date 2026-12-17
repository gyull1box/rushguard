"""Verify the 18-run B matrix. A stable cell requires three full gate passes."""
import argparse
import csv
import json
from pathlib import Path
import re
from statistics import median

from capacity import stage
from coupon_compare import pool_stats

SECONDS = 1800
RATES = (30, 35, 40)
PLAN = (
    ((30, 4), (35, 8), (40, 4), (30, 8), (35, 4), (40, 8)),
    ((35, 4), (40, 8), (30, 4), (35, 8), (40, 4), (30, 8)),
    ((40, 8), (30, 8), (35, 4), (40, 4), (30, 4), (35, 8)),
)


def read(root):
    summary = json.loads((root/"summary.json").read_text())
    run, obs = summary["run"], summary["observation"]
    row = stage(root, SECONDS)
    if (run["couponCase"], run["stock"], run["permits"], run["vus"], run["pgCapacity"],
            run["pgBacklog"], run["pgDelayMs"], run["paymentBackpressure"], run["recoveryOutage"]) != (
            "B", run["rate"]*(SECONDS+10), 50, 128, 8, 64, 0, False, False):
        raise ValueError(f"Unexpected B or PG settings in {root}")
    with (root/"pg.log").open() as log:
        if log.readline().strip() != "delayMs=0 recoveryOutage=False backlog=64":
            raise ValueError("PG launch settings differ from metadata")
    flash = (root/"flash.log").read_text()
    pools = pool_stats(root/"samples.jsonl", SECONDS)
    if (re.findall(r"Coupon delivery mode=(\w+) pool=(\w+)", flash) != [("batch","flash")]
            or {k:v["max"] for k,v in pools.items()} != {"flash":8}):
        raise ValueError("Expected batch with shared flash pool of eight")
    workers = run["recoveryParallelism"]
    for line in (root/"samples.jsonl").read_text().splitlines():
        sample = json.loads(line)
        m = {k.split("{")[0]:float(v) for k,v in sample["metrics"].items()}
        if (m["pg_bulkhead_limit"] != 8 or m["pg_recovery_limit"] != workers
                or m["pg_recovery_peak"] > workers or any(k.startswith("admission_") for k in m)):
            raise ValueError(f"Unexpected policy or PG limits in {root}")
    row.update(source=root.name, jar=run["jarSha256"], workers=workers, peakWorkers=int(m["pg_recovery_peak"]),
               connectTimeouts=flash.count("HttpConnectTimeoutException"),
               blocked=int(m.get("pg_deferred_total", 0)), loadSamples=obs["loadSamples"],
               maxGapSeconds=obs["maxGapSeconds"], scrapeTimeouts=run["scrapeTimeouts"],
               dbIntervalsMs=obs.get("dbIntervalsMs"), resources=obs["metrics"])
    return row


def metrics(row):
    counts, rec, p95 = row["counts"], row["reconciliation"], row["p95Ms"]
    return dict(passed=row["passed"], settled=rec["passed"], drained=row["gates"]["drained"],
                sampling=row["gates"]["sampling"], iterations=counts["iterations"],
                dropped=counts["dropped_iterations"], technicalErrorRate=row["technicalErrorRate"],
                checkout=p95["checkout"], checkout99=row["checkoutP99"], early=p95["early_checkout"],
                late=p95["late_checkout"], admission=p95["admission"], order=p95["order"],
                payment=p95["payment"], order99=row["orderP99"], deferred=counts["deferred"],
                paidTps=row["tps"]["paid"], issuedTps=row["tps"]["issued"],
                paid=rec["paid"], coupons=rec["coupons"], pending=rec["pending"],
                pending30=rec["orders"]-row["cooldown"][-1]["paid"],
                peakPending=row["peaks"]["unresolved"], peakUnissued=row["peaks"]["unissued"],
                peakWorkers=row["peakWorkers"], peakWaiting=row["peaks"]["waiting"],
                acquireMax=row["peaks"]["acquireMaxMs"], ledger=row["spanP95Ms"]["ledger"],
                blocked=row["blocked"], connectTimeouts=row["connectTimeouts"],
                requestTimeouts=row["pg"]["timeoutWarnings"])


def compare(rows):
    expected = [(rate, workers) for block in PLAN for rate, workers in block]
    if [(r["rate"], r["workers"]) for r in rows] != expected:
        raise ValueError("Expected all three ordered blocks")
    stamps = [int(r["source"].removeprefix("soak-")) for r in rows]
    if stamps != sorted(set(stamps)) or not rows[0]["jar"] or len({r["jar"] for r in rows}) != 1:
        raise ValueError("Expected unique chronological runs of one JAR")
    result = {}
    for rate in RATES:
        groups = [[metrics(r) for r in rows if (r["rate"], r["workers"]) == (rate, n)] for n in (4, 8)]
        cells = {}
        for n, group in zip((4,8), groups):
            cells[n] = dict(passes=sum(x["passed"] for x in group),
                            settled=sum(x["settled"] for x in group),
                            stable=all(x["passed"] for x in group),
                            total={k:sum(x[k] for x in group) for k in
                                   ("iterations","dropped","deferred","paid","pending","coupons")})
        differences = {}
        for key in ("checkout", "checkout99", "paidTps", "pending", "dropped", "deferred", "peakPending"):
            delta = [round(b[key]-a[key], 3) for a,b in zip(*groups)]
            differences[key] = dict(paired=delta, median=median(delta))
        result[rate] = dict(cells=cells, eightMinusFour=differences)
    highest = max((r for r in RATES if any(x["stable"] for x in result[r]["cells"].values())), default=None)
    return dict(highestPassingRate=highest, comparisons=result, runs=rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directories", type=Path, nargs=18)
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    rows = [read(root) for root in args.directories]
    result = compare(rows)
    if args.csv:
        with args.csv.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, ["block", "rate", "workers", *metrics(rows[0])], lineterminator="\n")
            writer.writeheader()
            for i, row in enumerate(rows):
                writer.writerow(dict(block=1+i//6, rate=row["rate"], workers=row["workers"], **metrics(row)))
    print(json.dumps(result, allow_nan=False, separators=(",",":")))
