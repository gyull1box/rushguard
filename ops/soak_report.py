"""Summarize the local soak run without exporting customer IDs or application logs."""
import argparse
from collections import Counter
import csv
import json
import math
import re
from pathlib import Path
from statistics import median


def sample_values(row):
    def metric(name, label=None, optional=False):
        values = [float(value) for key, value in row["metrics"].items()
                  if key.split("{",1)[0] == name and (not label or label in key)]
        if not values or not all(math.isfinite(value) for value in values):
            if optional:
                return None
            raise ValueError(f"Missing or invalid {name} at {row['seconds']}s")
        # Pool capacities and pending counts add up, latency maxima do not.
        return max(values) if name.endswith("_seconds_max") else sum(values)

    def mib(n):
        return round(n / 1048576, 3)

    return dict(seconds=row["seconds"], phase=row["phase"], orders=row["orders"],
                paid=row["paid"], issued=row["issued"], unissued=row["paid"]-row["issued"],
                heapMiB=mib(metric("jvm_memory_used_bytes", 'area="heap"')),
                oldMiB=mib(metric("jvm_memory_used_bytes", 'id="G1 Old Gen"')),
                liveMiB=mib(metric("jvm_gc_live_data_size_bytes")),
                gcPauses=int(metric("jvm_gc_pause_seconds_count", optional=True) or 0),
                threads=int(metric("jvm_threads_live_threads")),
                files=int(metric("process_files_open_files")),
                cpuPct=round(100*metric("process_cpu_usage"), 2),
                poolMax=int(metric("hikaricp_connections_max")),
                active=int(metric("hikaricp_connections_active")),
                waiting=int(metric("hikaricp_connections_pending")),
                timeouts=int(metric("hikaricp_connections_timeout_total")),
                acquireMaxMs=round(1000*metric("hikaricp_connections_acquire_seconds_max"),3),
                redisMiB=mib(row["redisBytes"]), redisKeys=row["redisKeys"],
                unresolved=int(metric("payment_unresolved")), outbox=int(metric("outbox_pending")),
                outboxAgeMs=int(metric("outbox_oldest_milliseconds")),
                failed=int(metric("outbox_failed")), breaker=int(metric("pg_breaker_open")),
                lagMax=metric("kafka_consumer_fetch_manager_records_lag_max", optional=True))


def summarize(report, series):
    seconds = report["seconds"]
    load = [s for s in series if s["phase"]=="load"]
    if not load or not series or series[0]["phase"] != "idle" or series[-1]["phase"] != "cooldown":
        raise ValueError("Expected idle, load and cooldown samples")
    gaps = [round(b["seconds"]-a["seconds"],2) for a,b in zip(series,series[1:])]
    if min(gaps) <= 0:
        raise ValueError("Non-monotonic samples")
    size = max(1, len(load)//5)
    start, end = load[:size], load[-size:]
    windows = {}
    for key in ("heapMiB","oldMiB","liveMiB","threads","files","cpuPct","active","waiting",
                "acquireMaxMs","redisMiB","redisKeys","unresolved","outbox","outboxAgeMs",
                "unissued","failed","breaker","lagMax"):
        def values(group):
            return [r[key] for r in group if r[key] is not None]
        if not values(start) or not values(end):
            raise ValueError(f"No comparable samples for {key}")
        windows[key] = dict(firstMedian=round(median(values(start)),3),
                            lastMedian=round(median(values(end)),3),
                            peak=max(values(load)), final=series[-1][key])
    last = series[-1]
    gates = dict(
        checkoutAndLedger=bool(report["passed"]),
        sampling=not report.get("scrapeTimeouts") and len(load)>=math.floor(seconds*.09) and max(gaps)<=25
                 and all(s["lagMax"] is not None for s in load),
        noConnectionTimeout=last["timeouts"]==series[0]["timeouts"],
        noFailedEvents=all(s["failed"]==0 for s in series),
        drained=last["orders"]==last["paid"]==last["issued"]==report["k6"]["iterations"]["count"]
                and last["outbox"]==last["unresolved"]==last["waiting"]==0)
    return dict(passed=all(gates.values()), gates=gates, loadSamples=len(load),
                medianWindowSamples=size, maxGapSeconds=max(gaps),
                gcPauseDelta=last["gcPauses"]-series[0]["gcPauses"],
                timeoutDelta=last["timeouts"]-series[0]["timeouts"], metrics=windows)


def pg_evidence(log):
    """Count transport attempts separately from unique charges in the PG ledger."""
    posts = Counter()
    found = set()
    missed = 0
    for method, key, code in re.findall(r'"(GET|POST) /charges/([0-9a-f-]+) HTTP/[^"]+" (\d+)',log):
        if method == "POST":
            posts[key] += 1
        elif code == "200":
            found.add(key)
        elif code == "404":
            missed += 1
    return dict(chargeRequests=sum(posts.values()), repeatedPostKeys=sum(n>1 for n in posts.values()),
                lookupFoundKeys=len(found), lookupMisses=missed,
                lookupFoundWithOnePost=sum(posts[key]==1 for key in found))


def stage_times(db, deal, expected):
    """DB timestamp intervals, independent of HTTP response and client timing."""
    with db.cursor() as cursor:
        cursor.execute("""
            SELECT TIMESTAMPDIFF(MICROSECOND,o.created_at,p.updated_at) AS orderToDecision,
                   TIMESTAMPDIFF(MICROSECOND,p.updated_at,e.published_at) AS decisionToPublish,
                   TIMESTAMPDIFF(MICROSECOND,p.updated_at,c.issued_at) AS decisionToCoupon,
                   TIMESTAMPDIFF(MICROSECOND,o.created_at,c.issued_at) AS orderToCoupon
            FROM orders o JOIN payments p ON p.order_id=o.id
            JOIN outbox_events e ON e.payment_id=p.id AND e.event_type='payment.approved.v1'
            JOIN coupons c ON c.order_id=o.id
            WHERE o.deal_id=%s AND o.status='PAID' ORDER BY o.created_at,o.id
        """, (deal,))
        rows = cursor.fetchall()
    if not rows or len(rows) != expected:
        raise ValueError("DB trace count differs from the report")
    width = max(1, len(rows)//5)
    result = {"ordersPerWindow":width}
    for key in rows[0]:
        durations = [row[key] / 1000 for row in rows]
        result[key] = {label:sorted(group)[math.ceil(.95*len(group))-1] for label,group in
                       (("earlyP95",durations[:width]),("lateP95",durations[-width:]))}
        result[key]["max"] = max(durations)
    return result


def write_report(root, db_stages=False):
    report = json.loads((root/"report.json").read_text())
    series = [sample_values(json.loads(line)) for line in (root/"samples.jsonl").read_text().splitlines()]
    summary = summarize(report, series)
    if db_stages:
        from reconciliation.check import connect
        with connect() as db:
            summary["dbIntervalsMs"] = stage_times(db, int(report["k6"]["deal"]),
                                                  report["reconciliation"]["orders"])
    summary["pgHttp"] = pg_evidence((root/"pg.log").read_text())
    summary["pgHttp"]["timeoutWarnings"] = sum(
        "PG result unknown" in line and "HttpTimeoutException" in line
        for line in (root/"flash.log").read_text().splitlines())
    with (root/"series.csv").open("w", newline="") as stream:
        table = csv.DictWriter(stream, fieldnames=list(series[0]), lineterminator="\n")
        table.writeheader()
        table.writerows(series)
    (root/"summary.json").write_text(json.dumps(dict(run=report, observation=summary),indent=2,allow_nan=False)+"\n")
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--db-stages", action="store_true")
    args = parser.parse_args()
    summary = write_report(args.directory, args.db_stages)
    print(json.dumps(summary,indent=2))
    raise SystemExit(0 if summary["passed"] else 1)
