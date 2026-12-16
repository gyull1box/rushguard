import json
from pathlib import Path
import unittest

from recovery_compare import compare, measure


class RecoveryEvidenceTests(unittest.TestCase):
    def setUp(self):
        report = Path(__file__).resolve().parents[1] / "docs/benchmarks/recovery.json"
        self.data = json.loads(report.read_text())
        self.rows = self.data["runs"]

    def test_recompute_medians_including_failed_baselines(self):
        self.assertEqual(self.data["medians"], compare(self.rows))
        self.assertEqual([1332, 0, 1215, 0, 624, 0],
                         [measure(r)["pendingFinal"] for r in self.rows])
        for a, b in zip(self.rows[::2], self.rows[1::2]):
            self.assertGreater(measure(b)["approvalsIn30"], measure(a)["approvalsIn30"])
            self.assertFalse(a["reconciliation"]["passed"])
            self.assertTrue(b["reconciliation"]["passed"])
            self.assertFalse(b["passed"])
            self.assertEqual(0, b["pg"]["repeatedPostKeys"])
            self.assertEqual(0, b["reconciliation"]["ledgerMismatch"])
            for k in ("paid", "coupons", "approved", "pgRows", "deducted", "stockMovements"):
                self.assertEqual(b["counts"]["iterations"], b["reconciliation"][k])

    def test_no_unissued_coupons_does_not_imply_all_paid(self):
        result = measure(self.rows[0])
        self.assertEqual(0, result["unissuedAt30"])
        self.assertEqual(1956, result["pendingAt30"])

    def test_incomplete_mismatched_or_nonmonotonic_runs_rejected(self):
        with self.assertRaises(ValueError):
            compare(self.rows[:-1])
        self.rows[0]["vus"] = 128
        with self.assertRaises(ValueError):
            compare(self.rows)
        self.rows[1]["cooldown"][1]["paid"] = 0
        with self.assertRaises(ValueError):
            measure(self.rows[1])
