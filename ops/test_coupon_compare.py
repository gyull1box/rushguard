import json
from pathlib import Path
import unittest

from coupon_compare import compare


class CouponComparisonTests(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[1] / "docs/benchmarks/coupon.json"
        self.data = json.loads(path.read_text())
        self.rows = self.data["runs"]

    def test_recompute_pair_results_and_settlement(self):
        self.assertEqual(self.data["medians"], compare(self.rows))
        for row in self.rows:
            first, last = row["samples"][0], row["samples"][-1]
            rate = (last["issued"]-first["issued"])/(last["seconds"]-first["seconds"])
            self.assertEqual(round(rate, 2), row["tps"]["issued"])
            ledger = row["reconciliation"]
            self.assertTrue(ledger["passed"])
            for key in ("orders", "paid", "coupons", "stockMovements", "pgRows"):
                self.assertEqual(row["counts"]["iterations"], ledger[key])
            self.assertEqual(0, ledger["ledgerMismatch"])
            self.assertFalse(row["passed"])
        for a, b in zip(self.rows[::2], self.rows[1::2]):
            self.assertLess(a["tps"]["issued"], b["tps"]["issued"])
            self.assertGreater(a["cooldown"][0]["unissued"], b["cooldown"][0]["unissued"])

    def test_wrong_budget_or_order_rejected(self):
        with self.assertRaises(ValueError):
            compare(self.rows[::-1])
        self.rows[1]["pools"]["flash"]["max"] = 8
        with self.assertRaises(ValueError):
            compare(self.rows)

    def test_missing_latency_is_not_zero(self):
        self.rows[1]["dbIntervalsMs"] = None
        self.assertIsNone(compare(self.rows)["lateDecisionToCouponP95Ms"]["after"])
