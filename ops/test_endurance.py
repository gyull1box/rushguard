import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from coupon_compare import pool_stats
from endurance import compare, LABELS


def runs():
    return [dict(case=label[0], source=f"soak-{i}", jar="same", mode="batch",
                 pool="flash" if i % 2 == 0 else "coupon", passed=True,
                 pools={"flash": dict(max=8-i%2, acquire_seconds_max=.002),
                        **({"coupon": dict(max=1)} if i % 2 else {})},
                 p95Ms=dict(checkout=[10, 12, 20, 19, 30, 40][i], early_checkout=10, late_checkout=13),
                 checkoutP99=45, tps=dict(issued=40, paid=40), counts=dict(deferred=0),
                 peaks=dict(unissued=5), observation={}) for i, label in enumerate(LABELS)]


class EnduranceTest(unittest.TestCase):
    def test_pair_before_median_and_keep_failures(self):
        rows = runs()
        rows[1]["passed"] = False
        result = compare(rows)
        self.assertFalse(result["passed"])
        self.assertEqual(result["medians"]["checkoutP95"],
                         {"B":20, "D":19, "D-B":[2, -1, 10], "pairedMedian":2})
        self.assertIsNone(result["medians"]["lateDecisionToCouponP95"]["B"])

    def test_reject_mixed_conditions(self):
        for patch in (dict(jar="other"), dict(source="soak-0"), dict(case="B"),
                      dict(pool="flash"), dict(mode="single"), dict(pools={"flash":dict(max=8)})):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                rows = runs()
                rows[1].update(patch)
                compare(rows)

    def test_capture_late_peak_and_exclude_cooldown(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "samples.jsonl"
            path.write_text("\n".join(json.dumps(dict(phase="load", seconds=t,
                metrics={'hikaricp_connections_pending{pool="flash"}':v}))
                for t, v in [(10, 1), (1700, 4), (1800, 5)]))
            self.assertEqual(pool_stats(path)["flash"]["pending"], 1)
            self.assertEqual(pool_stats(path, 1800)["flash"]["pending"], 4)
