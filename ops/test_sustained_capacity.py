import unittest
from unittest.mock import patch

from sustained_capacity import PLAN, compare


class SustainedCapacityTest(unittest.TestCase):
    def setUp(self):
        self.rows = [dict(jar="same", rate=r, workers=w, settled=True, passed=r < 40,
                          iterations=1800*r, dropped=0, deferred=0, paid=1800*r, pending=0,
                          coupons=1800*r, checkout=w, checkout99=w, paidTps=r, peakPending=0)
                     for block in PLAN for r,w in block]
        for i, row in enumerate(self.rows):
            row["source"] = f"soak-{i}"

    @patch("sustained_capacity.metrics", side_effect=lambda row:row)
    def test_requires_every_run_and_pairs_by_block(self, _):
        self.assertEqual(35, compare(self.rows)["highestPassingRate"])
        for row in self.rows[:6]:
            row["passed"] = False
        result = compare(self.rows)
        self.assertIsNone(result["highestPassingRate"])
        self.assertEqual([4,4,4], result["comparisons"][30]["eightMinusFour"]["checkout"]["paired"])
        self.assertEqual(3, result["comparisons"][30]["cells"][4]["settled"])

    def test_reject_missing_reordered_duplicate_or_mixed_runs(self):
        with self.assertRaises(ValueError):
            compare(self.rows[:-1])
        for change in (dict(jar="other"), dict(source="soak-0"), dict(rate=40), dict(workers=4)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                compare([self.rows[0], dict(self.rows[1], **change), *self.rows[2:]])
