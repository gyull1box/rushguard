import unittest
from reconciliation.check import inspect
from summarize import evidence


class Checks(unittest.TestCase):
    paid = dict(id=1,status="PAID",price_krw=10000,payment="APPROVED",amount_krw=10000,
                coupon=1,consumed=b"x",delivery="PUBLISHED")

    def test_consistent(self):
        self.assertTrue(inspect(1,[self.paid],1)["db_ok"])

    def test_equal_totals_cannot_hide_wrong_orders(self):
        rows = [dict(self.paid,amount_krw=9000),dict(self.paid,id=2,amount_krw=11000)]
        result = inspect(2,rows,2)
        self.assertEqual(result["approvedKrw"],result["orderKrw"])
        self.assertEqual([1,2],result["badOrders"])
        self.assertFalse(result["db_ok"])

    def test_missing_and_unfinished(self):
        for row in [dict(self.paid,coupon=None),dict(self.paid,status="PAYING"),
                    dict(self.paid,consumed=None),dict(self.paid,delivery="FAILED")]:
            self.assertFalse(inspect(1,[row])["db_ok"])
        self.assertFalse(inspect(0,[])["db_ok"])
        self.assertFalse(inspect(2,[self.paid])["db_ok"])
        self.assertFalse(inspect(1,[self.paid],2)["db_ok"])

    def test_no_raw_logs(self):
        facts = evidence(["PG result unknown order=SECRET cause=PG HTTP 503"],{})
        self.assertNotIn("SECRET",str(facts))
        self.assertEqual(1,facts["로그 패턴별 줄 수"]["PG 서비스 불가"])


if __name__ == "__main__":
    unittest.main()
