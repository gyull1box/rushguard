"""Compare fixed (F) and payment backlog limited (P) B runs, retaining failed gates."""
import argparse
import csv
import json
from pathlib import Path
from statistics import median

from endurance import collect, measures, SECONDS

LABELS = ("F1", "P1", "F2", "P2", "F3", "P3")


def annotate(samples, series, enabled):
    for raw, row in zip(samples, series, strict=True):
        metrics = {key.split("{")[0]: float(v) for key, v in raw["metrics"].items()
                   if key.startswith("admission_")}
        if "admission_rate" in metrics or ("admission_payment_limit" in metrics) != enabled:
            raise ValueError("Unexpected admission policy")
        row.update(limit=int(metrics["admission_payment_limit"]) if enabled else 50,
                   stale=int(metrics["admission_payment_stale"]) if enabled else 0,
                   reductions=int(metrics["admission_payment_reductions_total"]) if enabled else 0)
    load = [x for x in series if x["phase"] == "load" and x["seconds"] < SECONDS]
    return dict(loadSamples=len(load), limitedSamples=sum(x["limit"] < 50 for x in load),
                staleSamples=sum(x["stale"] for x in load), reductions=series[-1]["reductions"],
                above80=sum(x["unresolved"] >= 80 for x in load),
                medianUnresolved=median(x["unresolved"] for x in load))


def read(root):
    row, series = collect(root)
    run = json.loads((root / "summary.json").read_text())["run"]
    row["enabled"] = run["paymentBackpressure"]
    samples = (json.loads(line) for line in (root / "samples.jsonl").read_text().splitlines())
    row["pressure"] = annotate(samples, series, row["enabled"])
    return row, series


def validate(rows):
    if len(rows) != 6 or len({r["jar"] for r in rows}) != 1 or not rows[0]["jar"]:
        raise ValueError("Expected six runs with one JAR")
    times = [int(r["source"].removeprefix("soak-")) for r in rows]
    if times != sorted(set(times)):
        raise ValueError("Expected distinct chronological runs")
    for name, row in zip(LABELS, rows):
        if (row["enabled"] is not name.startswith("P") or row["case"] != "B"
                or (row["mode"], row["pool"]) != ("batch", "flash")
                or {p:s["max"] for p,s in row["pools"].items()} != {"flash": 8}):
            raise ValueError(f"Expected B with matching admission policy at {name}")


def compare(rows):
    validate(rows)
    values = [dict(measures(r), admissionP95=r["p95Ms"]["admission"],
                   paymentP95=r["p95Ms"]["payment"], peakPending=r["peaks"]["unresolved"],
                   dropped=r["counts"]["dropped_iterations"], paid=r["reconciliation"]["paid"],
                   finalPending=r["reconciliation"]["pending"],
                   pendingAt30=r["reconciliation"]["orders"]-r["cooldown"][-1]["paid"])
              for r in rows]
    stats = {}
    for key in values[0]:
        f, p = ([v[key] for v in values[i::2]] for i in (0, 1))
        diff = [round(y-x, 3) if None not in (x, y) else None for x, y in zip(f, p)]
        stats[key] = {name: median(seq) if None not in seq else None
                      for name, seq in (("fixed", f), ("pressure", p), ("pairedMedian", diff))}
        stats[key]["P-F"] = diff
    return dict(seconds=SECONDS, stock=72400, medians=stats, runs=dict(zip(LABELS, rows)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directories", type=Path, nargs=6, help="F1 P1 F2 P2 F3 P3")
    parser.add_argument("--csv", type=Path)
    args = parser.parse_args()
    rows, series = zip(*(read(root) for root in args.directories))
    result = compare(rows)
    if args.csv:
        with args.csv.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=["run", *series[0][0]], lineterminator="\n")
            writer.writeheader()
            for name, samples in zip(LABELS, series):
                writer.writerows(dict(run=name, **sample) for sample in samples)
    print(json.dumps(result, indent=2, allow_nan=False))
