"""Rows per second with 1, 2 and 4 workers (median of 5 runs each).
    python tools/bench.py [--workers 1 4] [--runs 5]"""
import argparse
import os
import statistics
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipeline import run  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4])
ap.add_argument("--runs", type=int, default=5)
a = ap.parse_args()
out = tempfile.mkdtemp()
print(f"cpus available: {os.cpu_count()}")
print("workers  median rows/s   median ingest s   runs")
for w in a.workers:
    rs = [run.main(["--workers", str(w), "--out", out, "--quiet"])["perf"] for _ in range(a.runs)]
    print(f"{w:>7}  {statistics.median(r['rows_per_sec'] for r in rs):>13,}   "
          f"{statistics.median(r['ingest_seconds'] for r in rs):>15.3f}   {a.runs}")
