import unittest

from soak_latency import analyze, p95


class TimingTests(unittest.TestCase):
    def setUp(self):
        self.orders = [dict(id=i, merchant=str(i)) for i in range(11)]
        self.calls = "\n".join(f"checkout order={i} beginUs=10 gatewayUs={2000+i} finishUs=20"
                               for i in range(10))
        self.pg = "\n".join(f'"POST /charges/{i} HTTP/1.1" 200 - ledgerUs={1000+i} commitUs=300'
                            for i in reversed(range(11)))

    def test_pair_by_key_excluding_recovery_and_keep_remainder(self):
        groups = analyze(self.orders, self.calls, self.pg, 10)
        self.assertEqual([2, 2, 3, 2, 2], [g["orders"] for g in groups])
        self.assertEqual(1, groups[-1]["paired"])
        self.assertEqual(1, groups[-1]["p95Ms"]["outsideLedger"])
        self.assertEqual(1.009, groups[-1]["p95Ms"]["ledger"])
        self.assertEqual(.019, p95(list(range(20, 0, -1))))

    def test_incomplete_or_ambiguous_pairing_fails(self):
        for pg in ("", self.pg + "\n" + self.pg, self.pg.replace("1001", "9001")):
            with self.assertRaises(ValueError):
                analyze(self.orders, self.calls, pg, 10)
        with self.assertRaises(ValueError):
            analyze(self.orders, self.calls, self.pg, 11)
