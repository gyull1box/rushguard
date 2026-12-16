"""Compare three alternating pairs of 30-minute B/D runs. Keep failed gates."""
import argparse
import csv
import json
from pathlib import Path
import re
from statistics import median

from capacity import stage
from coupon_compare import pool_stats
from soak_report import sample_values

SECONDS = 1800
LABELS = ("B1", "D1", "B2", "D2", "B3", "D3")


def collect(root):
    data = json.loads((root / "summary.json").read_text())
    run, obs = data["run"], data["observation"]
    row = stage(root, SECONDS)
    if (row["rate"], row["permits"], row["vus"], run["stock"]) != (40, 50, 128, 72400):
        raise ValueError("Expected 40/s, 50 permits/s, 128 VUs and 72400 stock")
    modes = re.findall(r"Coupon delivery mode=(\w+) pool=(\w+)", (root / "flash.log").read_text())
    if len(modes) != 1:
        raise ValueError("Missing or ambiguous listener configuration")
    series = [sample_values(json.loads(line)) for line in (root / "samples.jsonl").read_text().splitlines()]
    row.pop("samples")  # Full numeric series exported separately.
    row.update(case=run["couponCase"], jar=run["jarSha256"], source=root.name,
               mode=modes[0][0], pool=modes[0][1], pools=pool_stats(root / "samples.jsonl", SECONDS),
               observation=obs, scrapeTimeouts=run.get("scrapeTimeouts", []))
    for window in ("early", "late"):
        for phase in ("admission", "order", "payment"):
            key = f"{window}_{phase}"
            row["p95Ms"][key] = round(run["k6"][key+"_ms"]["p(95)"], 2)
    return row, series


def measures(row):
    latency = row["p95Ms"]
    db = row["observation"].get("dbIntervalsMs", {})
    return dict(checkoutP95=latency["checkout"], checkoutP99=row["checkoutP99"],
                driftP95=round(latency["late_checkout"]-latency["early_checkout"], 2),
                paidTps=row["tps"]["paid"], issuedTps=row["tps"]["issued"],
                deferred=row["counts"]["deferred"], peakUnissued=row["peaks"]["unissued"],
                flashAcquireMaxMs=round(row["pools"]["flash"]["acquire_seconds_max"]*1000, 3),
                lateDecisionToCouponP95=db.get("decisionToCoupon", {}).get("lateP95"),
                lateOrderToCouponP95=db.get("orderToCoupon", {}).get("lateP95"))


def compare(rows):
    if len(rows) != 6 or len({r["jar"] for r in rows}) != 1 or not rows[0]["jar"]:
        raise ValueError("Six runs of the same JAR required")
    stamps = [int(r["source"].removeprefix("soak-")) for r in rows]
    if stamps != sorted(set(stamps)):
        raise ValueError("Expected six distinct runs in chronological order")
    for label, row in zip(LABELS, rows):
        shared = label.startswith("B")
        expected = {"flash": 8} if shared else {"flash": 7, "coupon": 1}
        if (row["case"], row["mode"], row["pool"]) != (label[0], "batch", "flash" if shared else "coupon"):
            raise ValueError(f"Unexpected listener for {label}")
        if {name: p["max"] for name, p in row["pools"].items()} != expected:
            raise ValueError(f"Unexpected pool budget for {label}")
    values = [measures(row) for row in rows]
    stats = {}
    for key in values[0]:
        b, d = ([v[key] for v in values[i::2]] for i in (0, 1))
        delta = [round(y-x, 3) if None not in (x, y) else None for x, y in zip(b, d)]
        stats[key] = {name: median(seq) if None not in seq else None
                      for name, seq in (("B", b), ("D", d), ("pairedMedian", delta))}
        stats[key]["D-B"] = delta
    return dict(seconds=SECONDS, stock=72400, passed=all(r["passed"] for r in rows),
                medians=stats, runs=dict(zip(LABELS, rows)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directories", type=Path, nargs=6, help="B1 D1 B2 D2 B3 D3")
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    rows, series = zip(*(collect(root) for root in args.directories))
    comparison = compare(rows)
    if args.csv:
        with args.csv.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["run", *series[0][0]], lineterminator="\n")
            writer.writeheader()
            for label, samples in zip(LABELS, series):
                writer.writerows(dict(run=label, **sample) for sample in samples)
    print(json.dumps(comparison, indent=2, allow_nan=False))
