"""Blocked 2x2 coupon experiment. Retain overload failures and verify actual runtime settings."""
import argparse
import json
from pathlib import Path
import re
from statistics import median

from coupon_compare import collect

BLOCKS = ("ABCD", "BDAC", "DCBA")


def read_run(root):
    meta = json.loads((root / "summary.json").read_text())["run"]
    modes = re.findall(r"Coupon delivery mode=(\w+) pool=(\w+)", (root / "flash.log").read_text())
    if len(modes) != 1 or meta["stock"] != 10000:
        raise ValueError("Missing or ambiguous listener settings or incorrect stock")
    mode, pool = modes[0]
    return dict(case=meta["couponCase"], jar=meta["jarSha256"], mode=mode, pool=pool, **collect(root))


def metrics(row):
    end, later = row["cooldown"][0], row["cooldown"][-1]
    counts = row["counts"]
    intervals = row["dbIntervalsMs"] or {}
    return dict(issuedTps=row["tps"]["issued"], paidTps=row["tps"]["paid"],
                checkoutP95=row["p95Ms"]["checkout"], checkoutP99=row["checkoutP99"],
                orderP95=row["p95Ms"]["order"], paymentP95=row["p95Ms"]["payment"],
                lagPeak=row["peaks"]["lagMax"], poolWaitPeak=row["pools"]["flash"]["pending"],
                acquireMaxMs=round(row["pools"]["flash"]["acquire_seconds_max"]*1000, 3),
                unissuedAtStop=end["unissued"], unissuedAt30=later["unissued"],
                pendingAt30=row["reconciliation"]["orders"]-later["paid"],
                dropped=counts["dropped_iterations"], approvedSync=counts["approved_sync"],
                deferred=counts["deferred"], orders=counts["iterations"],
                decisionToCouponLateP95=intervals.get("decisionToCoupon", {}).get("lateP95"),
                orderToCouponLateP95=intervals.get("orderToCoupon", {}).get("lateP95"))


def contrasts(blocks):
    # Signed differences in the original unit. One contrast per independent block.
    effects = {key: [] for key in ("B-A", "D-C", "C-A", "D-B", "batch", "isolation", "interaction")}
    for a, b, c, d in blocks:
        if None in (a, b, c, d):
            for values in effects.values():
                values.append(None)
            continue
        for values, delta in zip(effects.values(), (b-a, d-c, c-a, d-b,
                                  ((b-a)+(d-c))/2, ((c-a)+(d-b))/2, (d-c)-(b-a))):
            values.append(round(delta, 4))
    return {name: dict(blocks=v, median=None if None in v else median(v)) for name, v in effects.items()}


def summarize(rows):
    if "".join(r["case"] for r in rows) != "".join(BLOCKS) or len(rows) != 12:
        raise ValueError("Expected ABCD BDAC DCBA in execution order")
    if len({r["jar"] for r in rows}) != 1 or not re.fullmatch("[a-f0-9]{64}", rows[0]["jar"]):
        raise ValueError("Expected a single JAR")
    by_case = {key: [] for key in "ABCD"}
    for row in rows:
        key = row["case"]
        isolated = key in "CD"
        pools = {k:v["max"] for k,v in row["pools"].items()}
        if (row["mode"] != ("batch" if key in "BD" else "record")
                or row["pool"] != ("coupon" if isolated else "flash")
                or pools != ({"flash":7, "coupon":1} if isolated else {"flash":8})
                or (row["rate"], row["permits"], row["vus"]) != (100,120,256)):
            raise ValueError(f"Runtime settings differ for {key}")
        by_case[key].append(metrics(row))
    summary, effects = {}, {}
    for name in by_case["A"][0]:
        groups = {key: [x[name] for x in group] for key, group in by_case.items()}
        summary[name] = {k: median(v) if None not in v else None for k,v in groups.items()}
        effects[name] = contrasts(zip(*groups.values()))
    return dict(medians=summary, effects=effects)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("runs", nargs=12, type=Path)
    paths = parser.parse_args().runs
    if len({p.resolve() for p in paths}) != 12 or paths != sorted(paths, key=lambda p:p.name):
        parser.error("Use distinct timestamped soak directories in execution order")
    rows = [read_run(p) for p in paths]
    print(json.dumps(dict(**summarize(rows), runs=rows), indent=2, allow_nan=False))
