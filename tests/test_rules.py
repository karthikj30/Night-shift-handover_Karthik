"""Rule tests on a tiny hand-made feed. Run: python -m unittest -v"""
import json
import os
import tempfile
import unittest

from pipeline import run

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def ts(iv):
    m = iv * 5
    return f"2026-12-07T{m // 60:02d}:{m % 60:02d}:00Z"


class Feed:
    def __init__(self):
        self.rows = []
        self.seq = 0

    def add(self, iv, cell, dl, prb="10", avail=300, rrc=5, seq=None):
        self.seq += 1
        self.rows.append(f"{seq or self.seq},{ts(iv)},{cell},{dl},{prb},{rrc},0,5,{avail}")


def run_feed(feed, workers=2, maint="", cfg_over=None, late=None, extra=()):
    d = tempfile.mkdtemp()
    with open(os.path.join(d, "kpi.csv"), "w") as f:
        f.write("ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n")
        f.write("\n".join(feed.rows) + "\n")
    args = list(extra)
    if late is not None:
        with open(os.path.join(d, "late.csv"), "w") as f:
            f.write("ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n")
            f.write("\n".join(late.rows) + "\n")
        args += ["--late", os.path.join(d, "late.csv")]
    with open(os.path.join(d, "cells.csv"), "w") as f:
        f.write("cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n")
        for s, v in (("AA1000", "ALPHA"), ("CC2000", "CHARLIE")):
            for k in (1, 2, 3):
                f.write(f"{s}-{k},{s},CL-01,{v},700,active,\n")
    with open(os.path.join(d, "maint.csv"), "w") as f:
        f.write("ticket,site_id,activity,start_ist,end_ist\n" + maint)
    with open(os.path.join(ROOT, "config.json")) as f:
        cfg = json.load(f)
    cfg["num_intervals"] = 48
    cfg.update(cfg_over or {})
    with open(os.path.join(d, "config.json"), "w") as f:
        json.dump(cfg, f)
    return run.main(["--input", os.path.join(d, "kpi.csv"), "--cells", os.path.join(d, "cells.csv"),
                     "--maintenance", os.path.join(d, "maint.csv"), "--config", os.path.join(d, "config.json"),
                     "--out", d, "--workers", str(workers), "--batch", "3", "--quiet"] + args)


class Rules(unittest.TestCase):
    def test_r1_highest_seq_wins_even_if_it_arrives_first(self):
        f = Feed()
        f.add(0, "AA1000-1", 1000)
        f.add(1, "AA1000-1", 5000, seq=100)
        f.add(1, "AA1000-1", 4, seq=50)          # older copy arrives later, KiB-scaled
        doc = run_feed(f)
        self.assertEqual(doc["answers"]["A1_clean_readings"], 2)
        self.assertEqual(doc["quality"]["stats"]["duplicates"], 1)
        self.assertAlmostEqual(doc["answers"]["A2_total_traffic_gb"], round(4000 / 1e9, 2))

    def test_r3_first_zero_restart_counts_reading(self):
        f = Feed()
        f.add(0, "AA1000-1", 10_000_000_000)    # first reading -> 0
        f.add(1, "AA1000-1", 13_000_000_000)    # +3 GB
        f.add(2, "AA1000-1", 2_000_000_000)     # restart -> +2 GB
        f.add(4, "AA1000-1", 2_500_000_000)     # gap (missing iv 3) -> +0.5 GB
        doc = run_feed(f)
        self.assertEqual(doc["answers"]["A2_total_traffic_gb"], 5.5)
        self.assertEqual(doc["quality"]["stats"]["restarts"], 1)

    def test_r2_rows_later_than_two_hours_are_dropped(self):
        f = Feed()
        f.add(0, "AA1000-1", 1)
        f.add(30, "AA1000-1", 2)                 # 150 min later
        f.add(1, "AA1000-1", 3)                  # 145 min late -> dropped
        doc = run_feed(f)
        self.assertEqual(doc["quality"]["stats"]["too_late"], 1)
        self.assertEqual(doc["answers"]["A1_clean_readings"], 2)

    def test_change_request_late_rows_fill_gaps_and_replace_by_r1(self):
        f = Feed()
        f.add(0, "AA1000-1", 1_000_000_000, seq=10)
        f.add(1, "AA1000-1", 2_000_000_000, seq=11)
        # ivs 2-4 never arrive in the normal feed (collector offline)
        f.add(5, "AA1000-1", 500_000_000, seq=15)      # looks like a restart with no outage
        f.add(6, "AA1000-1", 700_000_000, seq=16)
        for iv in range(7, 40):                        # feed moves on > 2 h, ivs 0-6 are closed
            f.add(iv, "AA1000-2", iv, seq=100 + iv)
        late = Feed()
        late.add(2, "AA1000-1", 2_100_000_000, seq=900)           # fills a gap (up)
        late.add(3, "AA1000-1", 2_100_000_000, avail=0, seq=901)  # down
        late.add(4, "AA1000-1", 2_100_000_000, avail=0, seq=902)  # down
        late.add(6, "AA1000-1", 800_000_000, seq=903)             # replaces iv 6 (higher seq)
        late.add(1, "AA1000-1", 1, seq=5)                          # older copy: R1 ignores it
        base = run_feed(f)
        doc = run_feed(f, late=late)
        cr = doc["change_request"]
        self.assertEqual(base["quality"]["stats"]["too_late"], 0)
        self.assertEqual((cr["late_rows"], cr["late_filled"], cr["late_replaced"], cr["late_ignored"]), (5, 3, 1, 1))
        self.assertEqual(doc["answers"]["A1_clean_readings"], base["answers"]["A1_clean_readings"] + 3)
        # AA1000-1: 0, +1 GB, +0.1, 0, 0, restart 0.5, +0.3  -> 1.9 GB (was 1 + 0.5 + 0.2 = 1.7)
        self.assertAlmostEqual(base["summary"]["traffic_by_vendor_gb"]["ALPHA"] + 0.2, doc["summary"]["traffic_by_vendor_gb"]["ALPHA"], places=6)
        self.assertEqual(base["answers"]["A3_unplanned_incidents"], 0)
        self.assertEqual(doc["answers"]["A3_unplanned_incidents"], 1)     # the outage the collector held back
        self.assertEqual(run_feed(f, late=late, extra=["--set", "min_down_intervals=3"])["answers"]["A3_unplanned_incidents"], 0)
        # same result whatever the worker count
        self.assertEqual(run_feed(f, late=late, workers=1)["answers"], run_feed(f, late=late, workers=3)["answers"])

    def test_r4_r5_single_blip_and_missing_rows(self):
        f = Feed()
        for iv in range(10):
            f.add(iv, "AA1000-1", iv, avail=0 if iv == 3 else 300)                 # 1 interval -> blip
            if iv != 6:                                                            # missing at 6
                f.add(iv, "AA1000-2", iv, avail=0 if iv in (5, 7) else 300)       # down, missing, down
        doc = run_feed(f)
        self.assertEqual(doc["summary"]["incidents_total"], 0)
        self.assertEqual(doc["summary"]["down_blips"], 3)

    def test_r5_overlapping_runs_on_one_site_are_one_incident(self):
        f = Feed()
        for iv in range(12):
            f.add(iv, "AA1000-1", iv, avail=0 if 2 <= iv <= 5 else 300)
            f.add(iv, "AA1000-2", iv, avail=0 if 4 <= iv <= 8 else 300)
            f.add(iv, "AA1000-3", iv, avail=0 if 10 <= iv <= 11 else 300)   # separate, later
        doc = run_feed(f)
        self.assertEqual(doc["answers"]["A3_unplanned_incidents"], 2)
        first = doc["incidents"][0]
        self.assertEqual((first["start_iv"], first["end_iv"]), (2, 8))
        self.assertEqual(first["cells"], ["AA1000-1", "AA1000-2"])

    def test_r6_planned_only_when_fully_inside_ist_window(self):
        f = Feed()
        for iv in range(14):
            f.add(iv, "AA1000-1", iv, avail=0 if 2 <= iv <= 4 else 300)     # 00:10-00:25 UTC
            f.add(iv, "CC2000-1", iv, avail=0 if 10 <= iv <= 13 else 300)   # 00:50-01:10 UTC
        # 05:30-06:00 IST = 00:00-00:30 UTC covers the first; second runs past 06:30 IST
        maint = "CHG-1,AA1000,x,2026-12-07 05:30,2026-12-07 06:00\nCHG-2,CC2000,x,2026-12-07 05:30,2026-12-07 06:30\n"
        doc = run_feed(f, maint=maint)
        planned = {i["site_id"]: i["planned"] for i in doc["incidents"]}
        self.assertEqual(planned, {"AA1000": True, "CC2000": False})
        self.assertEqual(doc["answers"]["A3_unplanned_incidents"], 1)

    def test_r7_prb_fraction_vendor_scaled_and_empty_skipped(self):
        f = Feed()
        f.add(0, "AA1000-1", 1, prb="40")
        f.add(0, "AA1000-2", 1, prb="")          # empty -> left out
        f.add(0, "CC2000-1", 1, prb="0.6")       # CHARLIE reports a fraction
        doc = run_feed(f)
        self.assertEqual(doc["answers"]["A4_mean_prb_pct"], 50.0)

    def test_same_answers_for_any_worker_count(self):
        f = Feed()
        for iv in range(40):
            for c in ("AA1000-1", "AA1000-2", "CC2000-3"):
                f.add(iv, c, iv * 1000 + (7 if c.endswith("2") else 0), avail=0 if iv % 9 in (1, 2) else 300)
        a = run_feed(f, workers=1)["answers"]
        b = run_feed(f, workers=3)["answers"]
        self.assertEqual(a, b)


if __name__ == "__main__":
    unittest.main()
