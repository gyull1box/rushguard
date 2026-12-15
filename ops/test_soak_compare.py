import json
from pathlib import Path
import unittest

from soak_compare import compare


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1] / "docs/benchmarks/cross"
        self.reports = [json.loads(p.read_text()) for p in sorted(root.glob("[1-6]-*.json"))]
        self.expected = json.loads((root / "comparison.json").read_text())

    def test_published_totals_and_pairwise_reductions(self):
        metrics = compare(self.reports)
        self.assertEqual(self.expected, metrics)
        self.assertEqual(36.17, metrics["checkoutP95"]["medianPairReductionPct"])
        self.assertEqual(3, metrics["lateP95"]["improvedPairs"])
        self.assertEqual(43203, sum(x["run"]["reconciliation"]["orders"] for x in self.reports))

    def test_regression_counts_against_reproducibility(self):
        self.reports[1]["run"]["k6"]["checkout_ms"]["p(95)"] = 262
        result = compare(self.reports)["checkoutP95"]
        self.assertEqual(2, result["improvedPairs"])
        self.assertEqual(-100, result["pairReductionPct"][0])

    def test_reject_incomplete_swapped_or_mismatched_runs(self):
        with self.assertRaises(ValueError):
            compare(self.reports[:-1])
        with self.assertRaises(ValueError):
            compare(self.reports[::-1])
        self.reports[0]["run"]["rate"] = 9
        with self.assertRaises(ValueError):
            compare(self.reports)

    def test_reject_unsettled_orders(self):
        self.reports[3]["run"]["reconciliation"]["coupons"] -= 1
        with self.assertRaises(ValueError):
            compare(self.reports)
