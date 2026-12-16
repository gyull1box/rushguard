"""Export anonymized coupon A/B evidence for the 90 second overload."""
import argparse
import json
from pathlib import Path
import re
from statistics import median

from capacity import stage


def pool_stats(path, seconds=90):
    samples = [json.loads(line) for line in path.read_text().splitlines()]
    pools = {}
    for sample in samples:
        if sample["phase"] != "load" or sample["seconds"] >= seconds:
            continue
        for key, value in sample["metrics"].items():
            m = re.match(r'hikaricp_connections_(max|active|pending|acquire_seconds_max)\{.*?pool="([^"]+)"', key)
            if m:
                metric, pool = m.groups()
                stats = pools.setdefault(pool, {})
                stats[metric] = max(stats.get(metric, 0), float(value))
    return pools


def collect(root):
    row = stage(root)
    if (row["rate"], row["permits"], row["vus"]) != (100, 120, 256):
        raise ValueError("Unexpected arrival rate, permits or VUs")
    obs = json.loads((root/"summary.json").read_text())["observation"]
    row["dbIntervalsMs"] = obs.get("dbIntervalsMs")
    row["pools"] = pool_stats(root/"samples.jsonl")
    return row


def compare(rows):
    if len(rows) != 6:
        raise ValueError("Expected three alternating pairs")
    for i, row in enumerate(rows):
        pools = {name: pool["max"] for name, pool in row["pools"].items()}
        if pools != ({"flash": 8} if i % 2 == 0 else {"flash": 7, "coupon": 1}):
            raise ValueError(f"Check pool budget and run order at position {i+1}: {pools}")
    result = {}
    for key, get in {
            "issuedTps": lambda r:r["tps"]["issued"],
            "paidTps": lambda r:r["tps"]["paid"],
            "checkoutP95Ms": lambda r:r["p95Ms"]["checkout"],
            "checkoutP99Ms": lambda r:r["checkoutP99"],
            "dropped": lambda r:r["counts"]["dropped_iterations"],
            "peakUnissued": lambda r:r["peaks"]["unissued"],
            "peakLag": lambda r:r["peaks"]["lagMax"],
            "unissuedAtStop": lambda r:r["cooldown"][0]["unissued"],
            "unissuedAt30": lambda r:r["cooldown"][-1]["unissued"],
            "pendingAt30": lambda r:r["reconciliation"]["orders"]-r["cooldown"][-1]["paid"],
            "pendingFinal": lambda r:r["reconciliation"]["pending"],
            "lateDecisionToCouponP95Ms": lambda r:(r["dbIntervalsMs"] or {}).get("decisionToCoupon", {}).get("lateP95"),
            "lateOrderToCouponP95Ms": lambda r:(r["dbIntervalsMs"] or {}).get("orderToCoupon", {}).get("lateP95"),
            }.items():
        values = [get(row) for row in rows]
        result[key] = {label:median(group) if None not in group else None
                       for label, group in (("before", values[::2]), ("after", values[1::2]))}
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("runs", nargs=6, type=Path, help="A1 B1 A2 B2 A3 B3")
    paths = parser.parse_args().runs
    if len({path.resolve() for path in paths}) != 6:
        parser.error("Duplicate input")
    rows = [collect(p) for p in paths]
    print(json.dumps(dict(medians=compare(rows), runs=rows), indent=2, allow_nan=False))
