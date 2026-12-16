import unittest

from backpressure import annotate, validate


class BackpressureTest(unittest.TestCase):
    def test_reject_reordered_mixed_or_mislabeled_runs(self):
        rows = [dict(jar="same", source=f"soak-{i}", case="B", enabled=bool(i%2),
                     mode="batch", pool="flash", pools={"flash":{"max":8}}) for i in range(6)]
        validate(rows)
        for patch in (dict(source="soak-0"), dict(jar="other"), dict(enabled=False),
                      dict(pools={"flash":{"max":7}}), dict(case="D")):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                validate([rows[0], dict(rows[1], **patch), *rows[2:]])

    def test_verify_actual_controller_and_exclude_cooldown(self):
        raw = {"metrics":dict(admission_payment_limit=25, admission_payment_stale=0,
                              admission_payment_reductions_total=2)}
        series = [dict(phase=phase, seconds=t, unresolved=80)
                  for phase, t in [("load", 1750), ("cooldown", 1810)]]
        result = annotate([raw, raw], series, True)
        self.assertEqual(1, result["limitedSamples"])
        self.assertEqual(1, result["above80"])
        self.assertEqual(2, result["reductions"])
        with self.assertRaises(ValueError):
            annotate([raw, raw], series, False)
        with self.assertRaises(ValueError):
            annotate([{"metrics":{}}, raw], series, True)
