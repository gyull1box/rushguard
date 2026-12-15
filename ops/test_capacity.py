import json
from pathlib import Path
import unittest


class CapacityEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = json.loads((Path(__file__).resolve().parents[1] /
                              "docs/benchmarks/capacity.json").read_text())

    def test_approval_and_coupon_rates_exclude_cooldown(self):
        for row in self.rows:
            first, last = row["samples"][0], row["samples"][-1]
            self.assertTrue(0 < first["seconds"] < last["seconds"] < 90)
            for key in ("orders", "paid", "issued"):
                expected = (last[key]-first[key]) / (last["seconds"]-first["seconds"])
                self.assertEqual(round(expected, 2), row["tps"][key])

    def test_load_failures_are_retained(self):
        self.assertTrue(any(not r["passed"] and r["reconciliation"]["passed"] for r in self.rows))
        self.assertTrue(any(r["passed"] for r in self.rows))
        for r in self.rows:
            if r["passed"]:
                self.assertTrue(all(r["gates"].values()))
                self.assertEqual(r["counts"]["dropped_iterations"], 0)
                self.assertEqual(r["technicalErrorRate"], 0)
                self.assertTrue(r["reconciliation"]["passed"])
                self.assertLessEqual(r["p95Ms"]["checkout"], 500)
                self.assertLessEqual(r["checkoutP99"], 1500)
            if r["reconciliation"]["passed"]:
                ledger = r["reconciliation"]
                self.assertEqual(ledger["approvedKrw"], 10000*ledger["paid"])
                for key in ("orders", "deducted", "coupons", "pgRows", "stockMovements"):
                    self.assertEqual(ledger[key], ledger["paid"])
                self.assertEqual(ledger["ledgerMismatch"], 0)
                self.assertEqual(r["badOrderCount"], 0)
                self.assertNotIn("badOrders", ledger)
