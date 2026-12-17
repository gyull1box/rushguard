"""Blocked PG delay x recovery parallelism experiment, plus optional paired backlog controls."""
import argparse
import csv
import json
from pathlib import Path
import re
from statistics import median

from capacity import stage
from coupon_compare import pool_stats

DELAYS = (0, 100, 10, 300, 50)
WORKERS = (4, 8, 12)


def plan(probe=False):
    for block in range(3):
        for turn in range(3):
            for i in range(5):
                j = (i + 2 * turn) % 5
                yield block + 1, DELAYS[j], WORKERS[(j + block + turn) % 3], 5
    if probe:
        for block, pair in enumerate(((5, 64), (64, 5), (5, 64)), 4):
            for backlog in pair:
                yield block, 50, 12, backlog


def read(root):
    summary = json.loads((root/"summary.json").read_text())
    run, obs = summary["run"], summary["observation"]
    row = stage(root)
    if (run["couponCase"], run["stock"], row["rate"], row["permits"], row["vus"],
            run["paymentBackpressure"], run["recoveryOutage"], run["pgCapacity"]) != (
            "B", 4000, 40, 50, 128, False, True, 24):
        raise ValueError(f"Unexpected experiment settings in {root}")
    delay, jobs = run["pgDelayMs"], run["recoveryParallelism"]
    # Initial runs used Python 3.14.4's verified default before explicit backlog logging.
    backlog = run.get("pgBacklog", 5)
    pg = (root/"pg.log").read_text()
    header = f"delayMs={delay} recoveryOutage=True"
    if "pgBacklog" in run:
        header += f" backlog={backlog}"
    if header != pg.splitlines()[0]:
        raise ValueError(f"PG settings mismatch in {root}")
    flash = (root/"flash.log").read_text()
    pools = pool_stats(root/"samples.jsonl")
    if (re.findall(r"Coupon delivery mode=(\w+) pool=(\w+)", flash) != [("batch","flash")]
            or {k:v["max"] for k,v in pools.items()} != {"flash":8}):
        raise ValueError(f"Expected B runtime in {root}")
    samples = [json.loads(line) for line in (root/"samples.jsonl").read_text().splitlines()]
    for sample in samples:
        m = {k.split("{")[0]: float(v) for k,v in sample["metrics"].items()}
        if (m["pg_bulkhead_limit"], m["pg_recovery_limit"]) != (24, jobs) or any(
                k.startswith("admission_") for k in m):
            raise ValueError(f"Unexpected runtime limits in {root}")
    with (root/"series.csv").open() as stream:
        missing = [float(x["seconds"]) for x in csv.DictReader(stream)
                   if x["phase"] == "load" and not x["lagMax"]]
    rec = row["reconciliation"]
    counts = row["counts"]
    return dict(source=root.name, jar=run["jarSha256"], delay=delay, workers=jobs, backlog=backlog,
                peakWorkers=int(m["pg_recovery_peak"]), blocked=int(m.get("pg_deferred_total", 0)),
                outage503=len(re.findall(r' /charges/[^ ]+ HTTP/[^"]+" 503', pg)),
                connectTimeouts=flash.count("HttpConnectTimeoutException"),
                requestTimeouts=row["pg"]["timeoutWarnings"], missingLag=missing,
                passed=row["passed"], gates=row["gates"], settled=rec["passed"],
                pendingStop=rec["orders"]-row["cooldown"][0]["paid"],
                pending30=rec["orders"]-row["cooldown"][-1]["paid"], pending=rec["pending"],
                peakUnresolved=row["peaks"]["unresolved"], peakWaiting=row["peaks"]["waiting"],
                acquiredMs=row["peaks"]["acquireMaxMs"], paidTps=row["tps"]["paid"],
                checkout=row["p95Ms"]["checkout"], checkout99=row["checkoutP99"],
                admission=row["p95Ms"]["admission"], payment=row["p95Ms"]["payment"],
                gateway=row["spanP95Ms"]["gateway"], ledger=row["spanP95Ms"]["ledger"],
                early=row["p95Ms"]["early_checkout"], late=row["p95Ms"]["late_checkout"],
                dropped=counts["dropped_iterations"], deferred=counts["deferred"],
                iterations=counts["iterations"], technicalErrorRate=row["technicalErrorRate"],
                pgRows=rec["pgRows"], paid=rec["paid"], coupons=rec["coupons"],
                orders=rec["orders"], approvedKrw=rec["approvedKrw"],
                ledgerMismatch=rec["ledgerMismatch"], samples=row["samples"])


def analyze(rows):
    if len(rows) not in (45, 51) or len({r["jar"] for r in rows}) != 1 or not rows[0]["jar"]:
        raise ValueError("Expected 45 or 51 runs with identical JAR")
    stamps = [int(r["source"].removeprefix("soak-")) for r in rows]
    if stamps != sorted(set(stamps)):
        raise ValueError("Runs must be distinct and chronological")
    index = {}
    for spec, row in zip(plan(len(rows) == 51), rows, strict=True):
        if spec[1:] != (row["delay"], row["workers"], row["backlog"]):
            raise ValueError(f"Expected {spec}, got {row['source']}")
        index[spec] = row

    def contrast(left, right):
        out = {}
        for key in ("checkout", "paidTps", "connectTimeouts", "pending30", "pending",
                    "dropped", "deferred", "payment"):
            changes = [round(index[b][key]-index[a][key], 3) for a,b in zip(left, right)]
            out[key] = dict(deltas=changes, median=median(changes))
        return out

    def keys(delay, jobs):
        return [(b,delay,jobs,5) for b in (1,2,3)]

    effects = {}
    for delay in sorted(DELAYS):
        for jobs in (8,12):
            effects[f"{delay}ms/{jobs}-4"] = contrast(keys(delay, 4), keys(delay, jobs))
        if delay:
            for jobs in WORKERS:
                effects[f"{delay}-0ms/{jobs}"] = contrast(keys(0, jobs), keys(delay, jobs))
    if len(rows) == 51:
        effects["50ms/12/backlog64-5"] = contrast(
            [(b,50,12,5) for b in (4,5,6)], [(b,50,12,64) for b in (4,5,6)])
    return effects


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directories", nargs="*", type=Path)
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    if args.plan:
        for spec in plan(True):
            print(*spec)
    else:
        rows = [read(path) for path in args.directories]
        effects = analyze(rows)
        if args.csv:
            with args.csv.open("w", newline="") as stream:
                fields = [k for k in rows[0] if k not in ("samples","gates","missingLag","jar")]
                writer = csv.DictWriter(stream, ["block", *fields], lineterminator="\n")
                writer.writeheader()
                for spec, row in zip(plan(True), rows):
                    writer.writerow(dict(block=spec[0], **{k:row[k] for k in fields}))
        print(json.dumps(dict(effects=effects, runs=rows), allow_nan=False, separators=(",",":")))
