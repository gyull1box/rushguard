"""Join local soak traces without publishing order IDs or payment keys."""
import argparse
import json
from math import ceil
from pathlib import Path
import re


def unique(pattern, text):
    result = {}
    for key, *values in re.findall(pattern, text):
        if key in result:
            raise ValueError("Multiple traces for one key, cannot pair attempts")
        result[key] = tuple(map(int, values))
    return result


def p95(values):
    if not values:
        raise ValueError("Empty timing window")
    return sorted(values)[ceil(.95 * len(values)) - 1] / 1000


def analyze(orders, flash, pg, synchronous):
    calls = unique(r"checkout order=(\d+) beginUs=(\d+) gatewayUs=(\d+) finishUs=(\d+)", flash)
    ledger = unique(r'POST /charges/([0-9a-f-]+) HTTP/[^"]+" 200 \S+ ledgerUs=(\d+) commitUs=(\d+)', pg)
    if (len(orders) < 5 or len(calls) != synchronous
            or not calls.keys() <= {str(o["id"]) for o in orders}
            or ledger.keys() != {o["merchant"] for o in orders}):
        raise ValueError("Incomplete timings. Use --timings and the same isolated database")
    windows = []
    width = len(orders) // 5
    edges = [0, width, 2*width, len(orders)-2*width, len(orders)-width, len(orders)]
    for i in range(5):
        group = orders[edges[i]:edges[i+1]]
        rows = []
        for order in group:
            call = calls.get(str(order["id"]))
            if call is None:  # 202 recovery does not represent a synchronous checkout
                continue
            begin, gateway, finish = call
            storage, commit = ledger[order["merchant"]]
            if commit > storage or storage > gateway:
                raise ValueError("Timing spans are not nested")
            rows.append(dict(begin=begin, gateway=gateway, finish=finish,
                             ledger=storage, commit=commit, outsideLedger=gateway-storage,
                             outsideCommit=storage-commit, transactions=begin+finish))
        if not rows:
            raise ValueError("No synchronous calls in window")
        windows.append(dict(orders=len(group), paired=len(rows),
                            p95Ms={k:p95([r[k] for r in rows]) for k in rows[0]}))
    return windows


if __name__ == "__main__":
    from reconciliation.check import connect
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    root = parser.parse_args().directory
    summary = json.loads((root/"summary.json").read_text())
    run = summary["run"]
    with connect() as db, db.cursor() as c:
        c.execute("""SELECT id, BIN_TO_UUID(admission_id) AS merchant FROM orders
                     WHERE deal_id=%s ORDER BY buyer_id""", (run["k6"]["deal"],))
        orders = c.fetchall()
    if len(orders) != run["k6"]["iterations"]["count"]:
        raise ValueError("Expected one order per iteration")
    summary["paymentWindows"] = analyze(orders, (root/"flash.log").read_text(),
                                        (root/"pg.log").read_text(), run["k6"]["approved_sync"]["count"])
    (root/"latency.json").write_text(json.dumps(summary, indent=2, allow_nan=False)+"\n")
