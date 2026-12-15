"""Local SQLite sensitivity check. Run on the same mount as the soak output."""
from contextlib import closing, ExitStack, nullcontext
import json
from pathlib import Path
import random
import sqlite3
import tempfile
import time
from uuid import UUID

from soak_latency import p95


def run(root, samples=120):
    rng = random.Random(42)

    def row():
        return (str(UUID(int=rng.getrandbits(128))), 10000, "APPROVED",
                str(UUID(int=rng.getrandbits(128))))

    with ExitStack() as stack:
        cases = []
        seed = [row() for _ in range(7200)]
        for size in (0, 7200):
            for mode in ("legacy", "reuse", "wal"):
                path = root / f"{mode}-{size}.sqlite"
                db = sqlite3.connect(path)
                stack.callback(db.close)
                if mode == "wal":
                    if db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                        raise RuntimeError("WAL unavailable")
                if db.execute("PRAGMA synchronous").fetchone()[0] != 2:
                    raise RuntimeError("Expected synchronous=FULL")
                with db:
                    db.execute("CREATE TABLE charges (merchant_id TEXT PRIMARY KEY, "
                               "amount INTEGER NOT NULL, status TEXT NOT NULL, reference TEXT UNIQUE NOT NULL)")
                    db.executemany("INSERT INTO charges VALUES (?, ?, ?, ?)", seed[:size])
                if mode == "legacy":
                    db.close()
                cases.append((path, mode, size, db, []))
        for _ in range(samples):
            rng.shuffle(cases)
            data = row()
            for path, mode, size, db, times in cases:
                started = time.perf_counter_ns()
                with (closing(sqlite3.connect(path)) if mode == "legacy" else nullcontext(db)) as conn:
                    with conn:
                        conn.execute("INSERT INTO charges VALUES (?, ?, ?, ?) "
                                     "ON CONFLICT(merchant_id) DO NOTHING", data)
                    conn.execute("SELECT amount, status, reference FROM charges WHERE merchant_id=?",
                                 (data[0],)).fetchone()
                times.append((time.perf_counter_ns()-started)//1000)
        return {path.stem: p95(times) for path, _, _, _, times in cases}


if __name__ == "__main__":
    Path("load/results").mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir="load/results") as directory:
        print(json.dumps(dict(sqlite=sqlite3.sqlite_version, samplesPerCase=120,
                              p95Ms=run(Path(directory))), sort_keys=True, indent=2))
