"""One local sale. Replay the payment and reconcile it against the mock PG."""
import json
import os
import time
from urllib.parse import urlsplit

from chaos import call, require
from reconciliation.check import connect, seed, verify


def demo():
    base = os.getenv("BASE_URL", "http://127.0.0.1:8080").rstrip("/")
    pg = os.getenv("PG_URL", "http://127.0.0.1:8091").rstrip("/")
    for endpoint in (base, pg):
        require(urlsplit(endpoint).hostname in {"localhost", "127.0.0.1", "::1"},
                "Use local services for the demo")
    require(call(pg + "/health", method="GET")["mode"] == "normal",
            "Start the local simulator in normal mode")
    require(call(base + "/actuator/health", method="GET")["status"] == "UP",
            "Start the payment,flash application")
    with connect() as db:
        deal = seed(db, 1)
        path = f"{base}/deals/{deal}"
        buyer = 501
        for _ in range(40):
            token = call(path + "/queue", buyer)["admissionId"]
            if token:
                break
            time.sleep(.25)
        require(token, "Admission timed out")
        order = call(path + "/orders", buyer, token)
        oid = order["orderId"]
        require(order["priceKrw"] == 10000, "Unexpected demo price")
        pay = f"{base}/orders/{oid}/payments"
        key = f"demo-{oid}"
        first = call(pay, buyer, key=key, expected=(200, 202))
        replay = call(pay, buyer, key=key, expected=(200, 202))
        call(pay, buyer, key=key+"-conflict", expected=409)
        result = verify(db, deal, timeout=60, expected=1)
        print(json.dumps(dict(deal=str(deal), order=str(oid), first=first["status"],
                              replay=replay["status"], conflict=409, settlement=result), indent=2))
        require(result["passed"] and result["orders"] == 1 and result["approvedKrw"] == 10000,
                "Reconciliation failed")
        final = call(pay, buyer, key=key)
        require(final["status"] == "APPROVED" and final["orderId"] == oid
                and all(not r["pgReference"] or r["pgReference"] == final["pgReference"]
                        for r in (first, replay)), "Inconsistent payment receipt")


if __name__ == "__main__":
    demo()
