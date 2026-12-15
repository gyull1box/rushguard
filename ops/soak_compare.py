"""Compare six ordered, independently reconciled 15-minute checkout soaks."""
import argparse
import json
from pathlib import Path
from statistics import median

MODES = ("legacy", "wal") * 3


def extract(data, mode):
    run, observation = data["run"], data["observation"]
    k6, ledger = run["k6"], run["reconciliation"]
    if (run["ledgerMode"], run["seconds"], run["rate"], run["stock"], run["timings"],
            k6["profile"], k6["phase"]) != (mode, 900, 8, 7280, True, "soak", "payment"):
        raise ValueError("Expected alternating legacy/wal under the same soak settings")
    n = k6["iterations"]["count"]
    windows = data["paymentWindows"]
    if not (run["passed"] and observation["passed"] and all(observation["gates"].values())
            and ledger["passed"] and not ledger["ledgerMismatch"]
            and n == ledger["orders"] == ledger["paid"] == ledger["coupons"] == ledger["deducted"]
            and ledger["approvedKrw"] == 10000*n and not k6["technical_errors"]["rate"]
            and not k6["dropped_iterations"]["count"] and len(windows) == 5
            and sum(w["orders"] for w in windows) == n
            and sum(w["paired"] for w in windows) == k6["approved_sync"]["count"]):
        raise ValueError("Incomplete or failed run. Inspect the original reports")
    return dict(checkoutP95=k6["checkout_ms"]["p(95)"], checkoutP99=k6["checkout_ms"]["p(99)"],
                earlyP95=k6["early_checkout_ms"]["p(95)"], lateP95=k6["late_checkout_ms"]["p(95)"],
                paymentP95=k6["payment_ms"]["p(95)"], orderP95=k6["order_ms"]["p(95)"],
                lateGatewayP95=windows[-1]["p95Ms"]["gateway"],
                lateLedgerP95=windows[-1]["p95Ms"]["ledger"],
                lateCouponP95=observation["dbIntervalsMs"]["orderToCoupon"]["lateP95"])


def compare(reports):
    if len(reports) != len(MODES):
        raise ValueError("Expected three pairs")
    rows = [extract(report, mode) for report, mode in zip(reports, MODES)]
    result = {}
    for name in rows[0]:
        before = [r[name] for r in rows[::2]]
        after = [r[name] for r in rows[1::2]]
        reductions = [100 * (a-b)/a for a, b in zip(before, after)]
        result[name] = dict(legacyMs=before, walMs=after,
                            legacyMedianMs=median(before), walMedianMs=median(after),
                            pairReductionPct=[round(value, 2) for value in reductions],
                            medianPairReductionPct=round(median(reductions), 2),
                            improvedPairs=sum(value > 0 for value in reductions))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("reports", nargs=6, type=Path, help="latency.json files in execution order")
    paths = parser.parse_args().reports
    if len({p.resolve() for p in paths}) != 6:
        parser.error("Provide six distinct files")
    print(json.dumps(compare([json.loads(p.read_text()) for p in paths]), indent=2, allow_nan=False))
