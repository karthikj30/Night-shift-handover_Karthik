"""Tests for USP features: telemetry trust profiles, evidence packs, severity,
multi-KPI MAD screening, fault-injection replay, and API handover_ref contract.
Run: python -m unittest -v
"""
import json
import os
import unittest

import server
from pipeline import replay
from tests.test_rules import Feed, run_feed


class UspFeatures(unittest.TestCase):
    def test_cell_quality_profile_penalties_and_flags(self):
        f = Feed()
        f.add(0, "AA1000-1", 10_000_000_000, prb="20", seq=10)
        f.add(1, "AA1000-1", 12_000_000_000, prb="22", seq=20)
        f.add(1, "AA1000-1", 11_718_750, prb="22", seq=5)     # KiB-scaled duplicate
        f.add(2, "AA1000-1", 500_000_000, prb="", seq=30)      # restart + empty PRB
        # AA1000-2 has 48/48 clean rows with no conflicts or restarts
        for iv in range(48):
            f.add(iv, "AA1000-2", (iv + 1) * 1000, prb="20", seq=100 + iv)
        doc = run_feed(f)
        by_cid = {c["cell_id"]: c for c in doc["quality"]["cell_profiles"]["cells"]}
        c1 = by_cid["AA1000-1"]
        c2 = by_cid["AA1000-2"]
        self.assertLess(c1["quality_score"], c2["quality_score"])
        self.assertEqual(c2["quality_score"], 100.0)
        self.assertIn("kib_duplicate_seen", c1["flags"])
        self.assertIn("counter_reset", c1["flags"])
        self.assertIn("empty_prb_seen", c1["flags"])
        self.assertIn("low_coverage", c1["flags"])
        self.assertEqual(c1["dup_kib_scaled"], 1)

    def test_incident_severity_fingerprint_and_evidence_pack(self):
        f = Feed()
        for iv in range(20):
            for k in (1, 2, 3):
                # 6 intervals (30 min) whole-site outage on AA1000 + post-outage restart
                if 4 <= iv <= 9:
                    f.add(iv, f"AA1000-{k}", (iv + 1) * 1000, avail=0, seq=100 + iv * 10 + k)
                elif iv == 10:
                    f.add(iv, f"AA1000-{k}", 500, avail=300, seq=100 + iv * 10 + k)
                else:
                    f.add(iv, f"AA1000-{k}", (iv + 1) * 1000, avail=300, seq=100 + iv * 10 + k)
        doc = run_feed(f)
        self.assertEqual(len(doc["incidents"]), 1)
        inc = doc["incidents"][0]
        self.assertEqual(inc["fingerprint"], "whole_site_outage")
        self.assertIn(inc["severity"], ("P1", "P2", "P3", "P4"))
        self.assertGreater(inc["priority_score"], 0)
        ep = inc["evidence_pack"]
        self.assertEqual(ep["rule_version"], doc["config"]["rule_version"])
        self.assertEqual(ep["baseline_shortfall"]["estimation_method"], "same_time_other_day_pm_slots")
        self.assertGreaterEqual(len(ep["telemetry_quality"]["restarts_near_window"]), 3)
        self.assertIn("impact", doc)
        self.assertEqual(doc["impact"]["severity_breakdown"][inc["severity"]], 1)

    def test_multi_kpi_mad_screening_detects_outlier_cell(self):
        f = Feed()
        # Build 6 cells with varying baseline drop rates (~0.2% - 0.6%) so MAD > 0, plus 1 outlier at 15%
        base_drops = {"AA1000-1": 1, "AA1000-2": 2, "AA1000-3": 1, "CC2000-1": 3, "CC2000-2": 2}
        for iv in range(20):
            for cid, d in base_drops.items():
                f.rows.append(f"{iv*10+1},2026-12-07T{(iv*5)//60:02d}:{(iv*5)%60:02d}:00Z,{cid},{iv*1000},20,10,{d},500,300")
            f.rows.append(f"{iv*10+9},2026-12-07T{(iv*5)//60:02d}:{(iv*5)%60:02d}:00Z,CC2000-3,{iv*1000},20,10,15,100,300")
        doc = run_feed(f)
        mk = doc["quality"]["multi_kpi"]
        self.assertEqual(mk["cells_evaluated"], 6)
        flagged_ids = [x["cell_id"] for x in mk["flagged_cells"]]
        self.assertEqual(flagged_ids, ["CC2000-3"])
        self.assertGreaterEqual(mk["flagged_cells"][0]["mad_z"], 3.5)

    def test_fault_injection_replay_suite_all_pass(self):
        report = replay.run_replay_suite(workers=2)
        self.assertEqual(report["handover_ref"], "NOC-8239")
        self.assertTrue(report["all_passed"], msg=json.dumps(report, indent=2))
        self.assertEqual(report["scenarios_passed"], 6)

    def test_api_endpoints_and_handover_ref_contract(self):
        out_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "out")
        base = server.State.read(out_dir)
        change = server.State.read(os.path.join(out_dir, "change"))
        for path in ("/api/quality/cells", "/api/impact/summary", "/api/incidents/INC-001/evidence",
                     "/api/change/quality/cells", "/api/change/impact/summary", "/api/change/incidents/INC-001/evidence"):
            code, obj = server.api_route(base, change, path)
            self.assertEqual(code, 200, path)
            wrapped = server.with_ref(obj)
            self.assertEqual(wrapped["handover_ref"], "NOC-8239")
        # Error paths must also carry handover_ref
        code_404, err_obj = server.api_route(base, change, "/api/incidents/INC-999/evidence")
        self.assertEqual(code_404, 404)
        self.assertEqual(server.with_ref(err_obj)["handover_ref"], "NOC-8239")


if __name__ == "__main__":
    unittest.main()
