from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import time
import unittest
from urllib.error import HTTPError
from urllib.request import urlopen
import uuid

from chaos import call, child, port, ready, url


class LedgerTests(unittest.TestCase):
    def test_fixed_delay_applies_to_charge_and_lookup(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            number = port()
            base = url(number)
            with child(root/"pg.log", "python3", "pg-simulator/server.py",
                       "--port", str(number), "--db", str(root/"ledger.sqlite"),
                       "--delay-ms", "50", "--backlog", "64", "--recovery-outage") as proc:
                ready(proc, lambda: call(base+"/health", method="GET")["mode"] == "normal")
                endpoint = base+"/charges/"+str(uuid.uuid4())
                for data in (b"10000", None):
                    start = time.monotonic()
                    with urlopen(endpoint, data=data, timeout=5) as response:
                        self.assertEqual(json.load(response)["status"], "APPROVED")
                    self.assertGreaterEqual(time.monotonic()-start, .05)

    def test_concurrent_replay_conflict_and_restart(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            key = str(uuid.uuid4())
            for attempt in range(2):
                number = port()
                base = url(number)
                endpoint = base + "/charges/" + key
                with child(root / f"{attempt}.log", "python3", "pg-simulator/server.py",
                           "--port", str(number), "--db", str(root / "ledger.sqlite")) as proc:
                    ready(proc, lambda: call(base + "/health", method="GET")["mode"] == "normal")
                    if attempt:
                        self.assertEqual(first, call(endpoint, method="GET"))
                        break

                    def approve(_):
                        with urlopen(endpoint, data=b"10000", timeout=5) as response:
                            return json.load(response)

                    with ThreadPoolExecutor(6) as pool:
                        results = list(pool.map(approve, range(24)))
                    first = results[0]
                    self.assertEqual("APPROVED", first["status"])
                    self.assertEqual([first] * 24, results)
                    with self.assertRaises(HTTPError) as caught:
                        urlopen(endpoint, data=b"20000", timeout=5)
                    self.assertEqual(409, caught.exception.code)
                    caught.exception.close()
