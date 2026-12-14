"""Tests for USP features: telemetry trust profiles, evidence packs, severity,
multi-KPI MAD screening, fault-injection replay, and API handover_ref contract.
Run: python -m unittest -v
"""
import json
import os
import shutil
import tempfile
import unittest

import server
from pipeline import copilot, replay, report_pdf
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

        # Topology, patterns, and copilot status
        c_pat, pat = server.api_route(base, change, "/api/patterns")
        self.assertEqual(c_pat, 200)
        self.assertIn("by_fingerprint", pat["incident_patterns"])
        self.assertEqual(pat["alert_lifecycle"]["suppressed_blips"], base[0]["summary"]["down_blips"])

        c_top, top = server.api_route(base, change, "/api/topology/MH3944")
        self.assertEqual(c_top, 200)
        self.assertEqual(len(top["cells"]), 3)
        self.assertGreater(len(top["cluster_peers"]), 0)

        c_st, st = server.api_route(base, change, "/api/copilot/status")
        self.assertEqual(c_st, 200)
        self.assertIn("configured", st)
        self.assertIn("tools", st)
        self.assertNotIn("gsk_", json.dumps(st))

        c_au, au = server.api_route(base, change, "/api/agent/automations")
        self.assertEqual(c_au, 200)
        self.assertEqual(len(au["playbooks"]), 3)

    def test_copilot_grounding_mocked_groq_and_abstention(self):
        out_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "out")
        base_doc, _ = server.State.read(out_dir)
        change_doc, _ = server.State.read(os.path.join(out_dir, "change"))

        # Deterministic agent fallback abstains on unobservable physical root cause / revenue
        code_fb, fb = copilot.ask_copilot("What is the hardware root cause and revenue lost?", base_doc, change_doc, api_key="")
        self.assertEqual(code_fb, 200)
        self.assertEqual(fb["mode"], "deterministic_agent_fallback")
        self.assertTrue(fb["abstained"])
        self.assertGreaterEqual(len(fb["steps"]), 1)

        # Mocked multi-step Groq tool-calling agent (step 1: tool_call, step 2: final JSON)
        calls = []

        class _FakeResp:
            def __init__(self, payload):
                self._payload = payload

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps(self._payload).encode("utf-8")

        class _FakeOpener:
            def open(self, req, timeout=25):
                calls.append(json.loads(req.data.decode("utf-8")))
                if len(calls) == 1:
                    return _FakeResp({
                        "model": "openai/gpt-oss-120b",
                        "usage": {"total_tokens": 110},
                        "choices": [{"message": {
                            "role": "assistant",
                            "content": "",
                            "tool_calls": [{
                                "id": "call_1",
                                "type": "function",
                                "function": {"name": "query_incidents", "arguments": "{\"severity\":\"P1\",\"planned\":false}"},
                            }],
                        }}],
                    })
                return _FakeResp({
                    "model": "openai/gpt-oss-120b",
                    "usage": {"total_tokens": 90},
                    "choices": [{"message": {
                        "role": "assistant",
                        "content": json.dumps({
                            "answer": "INC-023 (MH5256) was the P1 whole-site outage last night (90 min).",
                            "citations": ["INC-023", "MH5256"],
                            "abstained": False,
                            "confidence": "high",
                            "limitations": ["Single prior-day baseline only."],
                            "recommended_actions": ["Dispatch field crew to MH5256."],
                        }),
                    }}],
                })

        code_g, res_g = copilot.run_noc_agent(
            "What P1 outage broke last night?", base_doc, change_doc, api_key="gsk_fake_test_key", opener=_FakeOpener()
        )
        self.assertEqual(code_g, 200)
        self.assertEqual(res_g["mode"], "groq_agent")
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(res_g["steps"]), 1)
        self.assertEqual(res_g["steps"][0]["tool"], "query_incidents")
        self.assertIn("INC-023", res_g["citations"])
        self.assertNotIn("gsk_fake_test_key", json.dumps(res_g))

    def test_agent_automations_triage_and_watchdog(self):
        out_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "out")
        base_doc, _ = server.State.read(out_dir)
        change_doc, _ = server.State.read(os.path.join(out_dir, "change"))
        tmp = tempfile.mkdtemp(prefix="ns_agent_test_")
        try:
            triage_path = os.path.join(tmp, "triage.json")
            log_path = os.path.join(tmp, "auto.json")
            # Auto-triage P1 & sleeping cells (deterministic agent mode)
            code1, res1 = copilot.run_automation(
                "auto_triage_p1_and_sleepers", base_doc, change_doc,
                api_key="", triage_path=triage_path, automation_log_path=log_path,
            )
            self.assertEqual(code1, 200)
            self.assertEqual(res1["playbook_id"], "auto_triage_p1_and_sleepers")
            self.assertGreaterEqual(len(res1["executed_actions"]), 1)
            tstore = copilot.load_triage_store(triage_path)
            self.assertEqual(tstore["handover_ref"], "NOC-8239")
            self.assertTrue(any(v["status"] == "escalated" for v in tstore["items"].values()))

            # Integrity watchdog automation (runs 6-scenario fault-injection replay)
            code2, res2 = copilot.run_automation(
                "integrity_watchdog", base_doc, change_doc,
                api_key="", triage_path=triage_path, automation_log_path=log_path,
            )
            self.assertEqual(code2, 200)
            self.assertTrue(any(a["tool"] == "run_fault_injection_replay" and a["all_passed"] for a in res2["executed_actions"]))
            self.assertEqual(len(copilot.load_automation_runs(log_path)), 2)

            # Agent PDF generation tool (via query)
            code3, res3 = copilot.ask_copilot(
                "Please generate a PDF report with charts and all findings.",
                base_doc, change_doc, api_key="", triage_path=triage_path,
            )
            self.assertEqual(code3, 200)
            pdf_acts = [a for a in res3["executed_actions"] if a["tool"] == "generate_pdf_report"]
            self.assertEqual(len(pdf_acts), 1)
            self.assertTrue(os.path.isfile(os.path.join(tmp, pdf_acts[0]["filename"])))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_vector_pdf_report_and_whisper_transcription(self):
        out_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "out")
        base_doc, _ = server.State.read(out_dir)
        change_doc, _ = server.State.read(os.path.join(out_dir, "change"))

        pdf_bytes = report_pdf.generate_pdf_bytes(base_doc, change_doc, view="base")
        self.assertTrue(pdf_bytes.startswith(b"%PDF-1.4"))
        self.assertTrue(pdf_bytes.strip().endswith(b"%%EOF"))
        self.assertIn(b"NOC-8239", pdf_bytes)
        self.assertIn(b"272,903", pdf_bytes)
        self.assertIn(b"MH1453-3", pdf_bytes)
        self.assertIn(b"/Type /Page", pdf_bytes)

        # Mocked Groq Whisper transcription (verifies multipart build & zero key leak)
        class _FakeAudioResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"text": "What broke last night?"}).encode("utf-8")

        class _FakeAudioOpener:
            def __init__(self):
                self.seen_body = b""

            def open(self, req, timeout=25):
                self.seen_body = req.data
                return _FakeAudioResp()

        op = _FakeAudioOpener()
        code, res = copilot.transcribe_audio(b"RIFF\x00\x00\x00\x00WAVEfmt ", filename="test.wav", content_type="audio/wav", api_key="gsk_fake_key", opener=op)
        self.assertEqual(code, 200)
        self.assertEqual(res["mode"], "groq_whisper")
        self.assertEqual(res["text"], "What broke last night?")
        self.assertIn(b"whisper-large-v3-turbo", op.seen_body)
        self.assertNotIn(b"gsk_fake_key", op.seen_body)


if __name__ == "__main__":
    unittest.main()
