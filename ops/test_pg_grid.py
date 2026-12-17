import unittest

from pg_grid import analyze, plan


class PgGridTests(unittest.TestCase):
    def rows(self):
        return [dict(source=f"soak-{i}", jar="same", delay=d, workers=w, backlog=q,
                     checkout=d+w, paidTps=40, connectTimeouts=0, pending30=0,
                     pending=1, dropped=0, deferred=0, payment=d+w)
                for i, (_,d,w,q) in enumerate(plan(True))]

    def test_complete_blocks_and_matched_contrasts(self):
        self.assertEqual(len(set(plan())), 45)
        result = analyze(self.rows())
        self.assertEqual(result["50ms/12-4"]["checkout"]["deltas"], [8]*3)
        self.assertEqual(result["100-0ms/8"]["payment"]["median"], 100)
        self.assertEqual(result["50ms/12/backlog64-5"]["pending"]["median"], 0)

    def test_reject_mixed_or_duplicate_runs(self):
        for patch in (dict(source="soak-0"), dict(jar="different"), dict(backlog=64),
                      dict(workers=4), dict(delay=0)):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                rows = self.rows()
                rows[1].update(patch)
                analyze(rows)
