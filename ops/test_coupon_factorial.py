import json
from pathlib import Path
import unittest

from coupon_factorial import contrasts, summarize


class FactorialTests(unittest.TestCase):
    def setUp(self):
        self.data = json.loads((Path(__file__).resolve().parents[1] /
                                "docs/benchmarks/factorial.json").read_text())
        self.rows = self.data.pop("runs")

    def test_recompute_results_and_check_settlement(self):
        self.assertEqual(self.data, summarize(self.rows))
        self.assertEqual(75169, sum(r["counts"]["iterations"] for r in self.rows))
        for row in self.rows:
            self.assertFalse(row["passed"])
            self.assertTrue(row["reconciliation"]["passed"])
            self.assertEqual(0, row["pg"]["repeatedPostKeys"])
            self.assertEqual(0, row["reconciliation"]["ledgerMismatch"])
            for key in ("orders", "paid", "coupons", "stockMovements", "pgRows", "approved"):
                self.assertEqual(row["counts"]["iterations"], row["reconciliation"][key])
            self.assertEqual(10000*row["counts"]["iterations"], row["reconciliation"]["approvedKrw"])

    def test_signed_differences(self):
        result = contrasts([(10, 15, 17, 19)])
        self.assertEqual(5, result["B-A"]["median"])
        self.assertEqual(2, result["D-C"]["median"])
        self.assertEqual(3.5, result["batch"]["median"])
        self.assertEqual(5.5, result["isolation"]["median"])
        self.assertEqual(-3, result["interaction"]["median"])

    def test_wrong_order_or_runtime_rejected(self):
        with self.assertRaises(ValueError):
            summarize(self.rows[::-1])
        for field, value in (("mode", "batch"), ("pool", "coupon"), ("jar", "a"*64), ("vus", 128)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                summarize([dict(self.rows[0], **{field:value}), *self.rows[1:]])
        self.rows[2]["pools"]["coupon"]["max"] = 2
        with self.assertRaises(ValueError):
            summarize(self.rows)

    def test_missing_db_trace_does_not_drop_a_block(self):
        self.rows[1]["dbIntervalsMs"] = None
        result = summarize(self.rows)
        self.assertIsNone(result["medians"]["decisionToCouponLateP95"]["B"])
        self.assertIsNone(result["effects"]["decisionToCouponLateP95"]["batch"]["median"])
