"""Compare alternating 100 buyers/s overloads without hiding failed checkouts."""
import argparse
import json
from pathlib import Path
from statistics import median

from capacity import stage


def measure(row):
    if (row["rate"], row["permits"], row["vus"]) != (100, 120, 256):
        raise ValueError("Expected 100 buyers/s, 120 permits/s and 256 VUs")
    c, samples, r = row["counts"], row["cooldown"], row["reconciliation"]
    if (len(samples) != 4 or not 29 <= samples[-1]["seconds"]-samples[0]["seconds"] < 40
            or c["iterations"] != c["reserved"] or c["reserved"] != r["orders"]
            or c["approved_sync"] + c["deferred"] != r["orders"]
            or row["technicalErrorRate"] or r["orders"] != r["paid"] + r["pending"]):
        raise ValueError("Cannot infer unresolved approvals from this run")
    backlog = [r["orders"]-s["paid"] for s in samples]
    if not c["deferred"] >= backlog[0] >= backlog[1] >= backlog[2] >= backlog[3] >= r["pending"]:
        raise ValueError("Inconsistent recovery samples")
    return dict(pendingAtStop=backlog[0], pendingAt30=backlog[-1], pendingFinal=r["pending"],
                approvalsIn30=backlog[0]-backlog[-1],
                unissuedAt30=samples[-1]["unissued"], deferred=c["deferred"],
                dropped=c["dropped_iterations"], orders=r["orders"],
                checkoutP95=row["p95Ms"]["checkout"], paidTps=row["tps"]["paid"],
                settlementPassed=r["passed"], allPassed=row["passed"])


def compare(rows):
    if len(rows) != 6:
        raise ValueError("Expected three pairs")
    values = [measure(r) for r in rows]
    return {mode: {k:median(v[k] for v in values[i::2]) for k in values[0] if not k.endswith('Passed')}
            for i, mode in enumerate(("before", "after"))}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("runs", nargs=6, type=Path, help="A1 B1 A2 B2 A3 B3 in execution order")
    paths = parser.parse_args().runs
    if len({p.resolve() for p in paths}) != 6:
        parser.error("Duplicate runs")
    rows = [stage(p) for p in paths]
    print(json.dumps(dict(medians=compare(rows), runs=rows), indent=2, allow_nan=False))
