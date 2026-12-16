from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from soak import reconcile, sample, ScrapeTimeout
from soak_report import sample_values, summarize, pg_evidence


def row(t, phase="load"):
    return dict(seconds=t, phase=phase, orders=480, paid=480, issued=480, unissued=0,
                heapMiB=64, oldMiB=43, liveMiB=42, gcPauses=t, threads=44, files=123,
                cpuPct=10, poolMax=8, active=1, waiting=0, timeouts=0, acquireMaxMs=1,
                redisMiB=2, redisKeys=20, unresolved=0, outbox=0, outboxAgeMs=0,
                failed=0, breaker=0, lagMax=0)


class SoakReportTest(unittest.TestCase):
    def setUp(self):
        self.report = dict(seconds=60, passed=True, k6={"iterations":{"count":480}})
        self.series = [row(0,"idle")] + [row(t) for t in range(10,60,10)] + [
            row(60,"stop"), row(70,"cooldown"), row(80,"cooldown"), row(90,"cooldown")]

    def test_control_and_sample_windows(self):
        self.series[1]["heapMiB"] = 72
        self.series[2]["outbox"] = 4
        self.series[5]["heapMiB"] = 58
        result = summarize(self.report,self.series)
        self.assertTrue(result["passed"])
        self.assertEqual(4,result["metrics"]["outbox"]["peak"])
        self.assertEqual(72,result["metrics"]["heapMiB"]["firstMedian"])
        self.assertEqual(58,result["metrics"]["heapMiB"]["lastMedian"])

    def test_intermediate_failure_and_final_timeout_are_not_hidden(self):
        self.series[2]["failed"] = 1
        self.series[-1]["timeouts"] = 2
        result = summarize(self.report,self.series)
        self.assertFalse(result["passed"])
        self.assertFalse(result["gates"]["noFailedEvents"])
        self.assertFalse(result["gates"]["noConnectionTimeout"])

    def test_backlog_and_missing_samples(self):
        self.series[-1]["issued"] -= 1
        del self.series[2:4]
        result = summarize(self.report,self.series)
        self.assertFalse(result["gates"]["drained"])
        self.assertFalse(result["gates"]["sampling"])

    @patch("soak.urllib.request.urlopen", side_effect=TimeoutError())
    def test_scrape_timeout_fails_sampling_even_with_enough_samples(self, request):
        with self.assertRaises(ScrapeTimeout):
            sample("http://localhost", None, 1, 20, "load")
        self.report["scrapeTimeouts"] = [25]
        self.assertFalse(summarize(self.report, self.series)["gates"]["sampling"])

    def test_report_must_pass_even_with_healthy_resources(self):
        self.report["passed"] = False
        self.assertFalse(summarize(self.report,self.series)["passed"])

    def test_counter_reset_and_out_of_order_rows(self):
        self.series[0]["timeouts"] = 4
        self.assertFalse(summarize(self.report,self.series)["passed"])
        self.series[2]["seconds"] = 5
        with self.assertRaises(ValueError):
            summarize(self.report,self.series)

    def test_missing_telemetry_is_not_zero(self):
        with self.assertRaisesRegex(ValueError,"jvm_memory_used_bytes"):
            sample_values(dict(seconds=0,phase="load",orders=0,paid=0,issued=0,metrics={}))

    def test_pg_lookup_is_not_an_extra_charge(self):
        log = """
        "POST /charges/ab-1 HTTP/1.1" 200 -
        "GET /charges/ab-1 HTTP/1.1" 200 -
        "GET /charges/ab-2 HTTP/1.1" 404 -
        "POST /charges/ab-2 HTTP/1.1" 503 -
        "POST /charges/ab-2 HTTP/1.1" 200 -
        """
        self.assertEqual(dict(chargeRequests=3, repeatedPostKeys=1, lookupFoundKeys=1,
                              lookupMisses=1, lookupFoundWithOnePost=1), pg_evidence(log))


class LedgerTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.ledger = self.root / "pg.sqlite"
        with closing(sqlite3.connect(self.ledger)) as db, db:
            db.execute("CREATE TABLE charges(merchant_id TEXT, amount INTEGER, status TEXT, reference TEXT)")
            db.execute("INSERT INTO charges VALUES ('buyer',10000,'APPROVED','ref')")

    def verify(self, pending=0, left=9):
        orders = [dict(id=1, merchant="buyer", status="PAID", price_krw=10000,
                       payment="APPROVED", amount_krw=10000, reference="ref",
                       coupon=1, consumed=b"x", delivery="PUBLISHED")]
        db = MagicMock()
        db.cursor.return_value.__enter__.return_value.fetchone.return_value = {"n":1}
        with patch("soak.snapshot", return_value=(1,orders)), patch("soak.redis", side_effect=[left,pending]):
            return reconcile(db,1,1,self.root,10)

    def test_pg_only_charge_fails_even_when_mysql_reconciles(self):
        self.assertTrue(self.verify()["passed"])
        with closing(sqlite3.connect(self.ledger)) as db, db:
            db.execute("INSERT INTO charges VALUES ('extra',10000,'APPROVED','orphan')")
        result = self.verify()
        self.assertTrue(result["db_ok"])
        self.assertEqual(1,result["ledgerMismatch"])
        self.assertFalse(result["passed"])

    def test_unreleased_hold_or_stale_stock_fails(self):
        self.assertFalse(self.verify(pending=1)["passed"])
        self.assertFalse(self.verify(left=8)["passed"])


if __name__ == "__main__":
    unittest.main()
