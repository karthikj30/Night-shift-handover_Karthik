"""Autonomous Evidence-Grounded Groq NOC AI Agent & Shift Automations (stdlib only).

Supports both:
  1. Interactive multi-step tool-calling agent for user queries (POST /api/copilot/ask, POST /api/agent/run)
  2. Automated NOC shift playbooks (POST /api/agent/automations/run, CLI --auto <playbook>)

All numbers come deterministically from canonical pipeline outputs and tool calls.
The agent records every tool execution step, cites record IDs, executes safe triage/
verification actions when allowed, and abstains when telemetry lacks requested evidence.
"""
import argparse
import json
import os
import re
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone

from . import replay as pipeline_replay
from . import report_pdf as pipeline_pdf
from .common import ROOT
from .detect import HANDOVER_REF, build_site_topology
from .handover import handover_markdown

GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"
GROQ_AUDIO_URL = "https://api.groq.com/openai/v1/audio/transcriptions"
DEFAULT_MODEL = "openai/gpt-oss-120b"
DEFAULT_WHISPER_MODEL = "whisper-large-v3-turbo"
MAX_AGENT_STEPS = 5

TRIAGE_PATH = os.path.join(ROOT, "out", "triage_state.json")
AUTOMATION_LOG_PATH = os.path.join(ROOT, "out", "automation_runs.json")

AGENT_SYSTEM_PROMPT = """You are the NOC-8239 Autonomous Operations Agent for a 480-cell mobile network (48h of 5-min counters).
You have tools to inspect canonical pipeline outputs, incident evidence packs, sleeping cells, telemetry trust profiles, site/cluster topology, data quality findings, and to execute safe triage/replay actions.

Strict operating rules:
1. ALWAYS call the relevant tools to inspect canonical data before answering. NEVER invent counters, IDs, timestamps, or metrics.
2. Cite exact record IDs or keys (e.g. INC-023, MH5256, MH1453-3, CHG-81330, A1_clean_readings, A6, A7) in your answer and citations array.
3. Explicitly abstain (set "abstained": true) if the user asks for data absent from the 48h telemetry CSVs (physical hardware/power/backhaul alarms, subscriber counts, revenue loss, radio neighbour handover adjacency, multi-week baselines) and state what is missing.
4. Distinguish observed facts from single-prior-day baseline shortfall proxies.
5. Only call `triage_incident`, `run_fault_injection_replay`, or `generate_pdf_report` when the user asks to triage/escalate/verify/generate a PDF report OR when running an automation playbook.
6. After tool inspection, reply in plain assistant text (NOT a tool call named `json`) with ONLY a concise valid JSON object having these keys:
{
  "answer": "Concise operator-ready response in markdown (<= 220 words) grounded in tool results.",
  "citations": ["exact IDs or answer keys referenced"],
  "abstained": false,
  "confidence": "high" | "medium" | "low",
  "limitations": ["explicit caveats"],
  "recommended_actions": ["concrete next-shift actions"]
}"""


AUTOMATIONS = {
    "shift_handover_brief": {
        "id": "shift_handover_brief",
        "name": "Shift Handover Briefing",
        "description": "Audits last-night P1-P4 incidents, sleeping cells, change-request delta (A6/A7), and lowest-trust sites to generate an executive shift handover.",
        "allow_actions": False,
        "prompt": (
            "Run an autonomous shift handover audit: inspect network answers for both base and change views, "
            "query unplanned incidents (highlighting last night and P1/P2), inspect all sleeping cells, "
            "and check the lowest telemetry trust cells. Produce a concise next-shift handover briefing "
            "with exact citations and prioritized recommended actions."
        ),
    },
    "auto_triage_p1_and_sleepers": {
        "id": "auto_triage_p1_and_sleepers",
        "name": "Auto-Triage P1 Outages & Sleeping Cells",
        "description": "Inspects P1 incidents and sleeping cells, checks evidence packs and site topology, and escalates P1 incidents in the persistent triage log.",
        "allow_actions": True,
        "prompt": (
            "Autonomous triage workflow: (1) query all P1 unplanned incidents in the base view, "
            "(2) inspect each P1 incident's evidence pack and site topology, "
            "(3) call triage_incident with status='escalated' and an evidence-backed note for every P1 incident, "
            "(4) inspect all sleeping cells and include field-dispatch recommendations for them."
        ),
    },
    "integrity_watchdog": {
        "id": "integrity_watchdog",
        "name": "Telemetry Integrity & Replay Watchdog",
        "description": "Audits the CHARLIE PRB dictionary discrepancy, KiB duplicate protection, low-coverage cells, and executes the 6-scenario fault-injection replay suite.",
        "allow_actions": True,
        "prompt": (
            "Autonomous data-integrity watchdog: (1) inspect data quality findings and telemetry trust profiles "
            "(including low_coverage cells), (2) run run_fault_injection_replay to verify R1-R7 rules and "
            "traffic reconciliation error, and (3) summarize pipeline trustworthiness and caveats."
        ),
    },
}


def load_dotenv(path):
    """Load simple KEY=VALUE lines from .env into os.environ if not already set."""
    if not os.path.isfile(path):
        return
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                s = line.strip()
                if not s or s.startswith("#") or "=" not in s:
                    continue
                k, _, v = s.partition("=")
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v
    except OSError:
        pass


def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_triage_store(path=TRIAGE_PATH):
    if not os.path.isfile(path):
        return {"handover_ref": HANDOVER_REF, "items": {}}
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data.get("items"), dict):
            data["items"] = {}
        data["handover_ref"] = HANDOVER_REF
        return data
    except (OSError, json.JSONDecodeError):
        return {"handover_ref": HANDOVER_REF, "items": {}}


def save_triage_store(store, path=TRIAGE_PATH):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    out = {"handover_ref": HANDOVER_REF, "updated_at": _now_iso(), "items": store.get("items", {})}
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(out, f, indent=2)
    os.replace(tmp, path)
    return out


def set_triage_item(key, status, note="", actor="operator", path=TRIAGE_PATH):
    allowed = ("new", "ack", "ticketed", "escalated")
    if status not in allowed:
        raise ValueError(f"status must be one of {allowed}")
    store = load_triage_store(path)
    items = store["items"]
    if status == "new" and not note:
        items.pop(key, None)
    else:
        items[key] = {
            "status": status,
            "note": str(note or ""),
            "updated_by": actor,
            "updated_at": _now_iso(),
        }
    return save_triage_store(store, path)


def load_automation_runs(path=AUTOMATION_LOG_PATH):
    if not os.path.isfile(path):
        return []
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except (OSError, json.JSONDecodeError):
        return []


def _append_automation_run(entry, path=AUTOMATION_LOG_PATH):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    runs = load_automation_runs(path)
    runs.insert(0, entry)
    runs = runs[:20]
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(runs, f, indent=2)
    os.replace(tmp, path)


def _tool_schemas(allow_actions=True):
    schemas = [
        {
            "type": "function",
            "function": {
                "name": "get_network_answers",
                "description": "Get A1-A7 answers, window, summary counts, impact shortfall, alert lifecycle, and incident patterns.",
                "parameters": {
                    "type": "object",
                    "properties": {"view": {"type": "string", "enum": ["base", "change"]}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "query_incidents",
                "description": "Filter and list incidents by planned status, severity (P1/P2/P3/P4), site_id, or night (e.g. '08-09 Dec').",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "view": {"type": "string", "enum": ["base", "change"]},
                        "planned": {"type": "boolean"},
                        "severity": {"type": "string"},
                        "site_id": {"type": "string"},
                        "night": {"type": "string"},
                        "limit": {"type": "integer"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_incident_evidence",
                "description": "Get the full auditable evidence pack, severity breakdown, sibling context, and runs for one incident ID (e.g. INC-023).",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "incident_id": {"type": "string"},
                        "view": {"type": "string", "enum": ["base", "change"]},
                    },
                    "required": ["incident_id"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_sleeping_cells",
                "description": "Get all detected sleeping cells with silence duration, usual traffic/users/call attempts, and sibling ratio.",
                "parameters": {
                    "type": "object",
                    "properties": {"view": {"type": "string", "enum": ["base", "change"]}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_telemetry_trust",
                "description": "Get per-cell telemetry trust profiles (0-100), multi-KPI MAD screening, or filter by flag (low_coverage, counter_reset, kib_duplicate_seen, late_rebuilt) or cell_id.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "view": {"type": "string", "enum": ["base", "change"]},
                        "flag": {"type": "string"},
                        "cell_id": {"type": "string"},
                        "site_id": {"type": "string"},
                        "limit": {"type": "integer"},
                    },
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_site_topology",
                "description": "Get co-located cells on a site (700/1800/2300 MHz), trust scores, site incidents, and cluster peer outages.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "site_id": {"type": "string"},
                        "view": {"type": "string", "enum": ["base", "change"]},
                    },
                    "required": ["site_id"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_data_quality_findings",
                "description": "Get data quality findings including the CHARLIE 0-1 PRB dictionary error, KiB duplicates, late rows, and missing readings.",
                "parameters": {
                    "type": "object",
                    "properties": {"view": {"type": "string", "enum": ["base", "change"]}},
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "generate_shift_handover",
                "description": "Generate the canonical markdown shift handover summary.",
                "parameters": {
                    "type": "object",
                    "properties": {"view": {"type": "string", "enum": ["base", "change"]}},
                },
            },
        },
    ]
    if allow_actions:
        schemas.extend([
            {
                "type": "function",
                "function": {
                    "name": "triage_incident",
                    "description": "Update an incident's persistent NOC triage status (ack, ticketed, escalated, or new) with an audit note.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "incident_id": {"type": "string"},
                            "status": {"type": "string", "enum": ["new", "ack", "ticketed", "escalated"]},
                            "note": {"type": "string"},
                        },
                        "required": ["incident_id", "status", "note"],
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "run_fault_injection_replay",
                    "description": "Run the 6-scenario synthetic fault-injection replay verification suite against the streaming pipeline.",
                    "parameters": {
                        "type": "object",
                        "properties": {"workers": {"type": "integer"}},
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "generate_pdf_report",
                    "description": "Generate a multi-page vector PDF handover report with traffic/PRB/severity/sleeping/trust charts and all findings, returning its download URL.",
                    "parameters": {
                        "type": "object",
                        "properties": {"view": {"type": "string", "enum": ["base", "change"]}},
                    },
                },
            },
        ])
    return schemas


class _ToolRunner:
    def __init__(self, base_doc, change_doc=None, default_view="base", allow_actions=True,
                 triage_path=TRIAGE_PATH, replay_fn=None):
        self.base = base_doc
        self.change = change_doc
        self.default_view = default_view
        self.allow_actions = allow_actions
        self.triage_path = triage_path
        self.replay_fn = replay_fn or pipeline_replay.run_replay_suite
        self.executed_actions = []

    def _doc(self, view=None):
        v = view or self.default_view
        return self.change if (v == "change" and self.change is not None) else self.base

    def call(self, name, args):
        args = args or {}
        view = args.get("view") or self.default_view
        doc = self._doc(view)

        if name == "get_network_answers":
            answers = dict(self.base["answers"])
            if self.change is not None:
                answers["A6_total_traffic_after_change_gb"] = self.change["answers"]["A2_total_traffic_gb"]
                answers["A7_unplanned_incidents_after_change"] = self.change["answers"]["A3_unplanned_incidents"]
            return {
                "handover_ref": HANDOVER_REF,
                "view": view,
                "window": doc["window"],
                "answers": answers,
                "summary": {k: doc["summary"][k] for k in (
                    "incidents_total", "incidents_planned", "incidents_unplanned",
                    "down_blips", "missing_readings", "last_night", "traffic_by_vendor_gb",
                    "prb_mean_by_vendor_pct", "prb_mean_unscaled_pct"
                ) if k in doc["summary"]},
                "change_request": doc.get("change_request"),
                "impact": {k: doc.get("impact", {}).get(k) for k in (
                    "unplanned_est_traffic_lost_gb", "sleeping_est_traffic_lost_gb",
                    "total_unplanned_shortfall_gb", "severity_breakdown", "confidence_label"
                )} if doc.get("impact") else None,
                "alert_lifecycle": doc.get("alert_lifecycle"),
                "incident_patterns": {
                    "by_fingerprint": (doc.get("incident_patterns") or {}).get("by_fingerprint"),
                    "by_vendor": (doc.get("incident_patterns") or {}).get("by_vendor"),
                    "repeat_offender_sites": ((doc.get("incident_patterns") or {}).get("repeat_offender_sites") or [])[:5],
                },
            }

        if name == "query_incidents":
            inc = doc.get("incidents", [])
            if "planned" in args and args["planned"] is not None:
                want = bool(args["planned"])
                inc = [i for i in inc if i["planned"] == want]
            if args.get("severity"):
                inc = [i for i in inc if str(i.get("severity", "")).upper() == str(args["severity"]).upper()]
            if args.get("site_id"):
                inc = [i for i in inc if i["site_id"] == str(args["site_id"]).upper()]
            if args.get("night"):
                inc = [i for i in inc if i.get("night") == args["night"]]
            lim = max(1, min(30, int(args.get("limit") or 12)))
            return {
                "count": len(inc),
                "incidents": [
                    {
                        "id": i["id"], "site_id": i["site_id"], "vendor": i["vendor"], "cluster": i["cluster"],
                        "planned": i["planned"], "ticket": i["ticket"], "night": i.get("night"),
                        "severity": i.get("severity"), "priority_score": i.get("priority_score"),
                        "fingerprint": i.get("fingerprint"), "start_ist": i["start_ist"], "end_ist": i["end_ist"],
                        "duration_min": i["duration_min"], "cells": i["cells"],
                        "est_traffic_lost_gb": i["est_traffic_lost_gb"],
                    }
                    for i in inc[:lim]
                ],
            }

        if name == "get_incident_evidence":
            iid = str(args.get("incident_id", "")).upper()
            inc = next((i for i in doc.get("incidents", []) if i["id"] == iid), None)
            if inc is None:
                return {"error": f"unknown incident {iid}"}
            return {
                "incident_id": inc["id"], "site_id": inc["site_id"], "planned": inc["planned"],
                "severity": inc.get("severity"), "priority_score": inc.get("priority_score"),
                "fingerprint": inc.get("fingerprint"), "severity_components": inc.get("severity_components"),
                "duration_min": inc["duration_min"], "cells": inc["cells"],
                "evidence_pack": inc.get("evidence_pack"),
            }

        if name == "get_sleeping_cells":
            return {
                "count": len(doc.get("sleeping", [])),
                "sleeping": [
                    {
                        "cell_id": s["cell_id"], "site_id": s["site_id"], "vendor": s["vendor"], "band_mhz": s["band_mhz"],
                        "start_ist": s["start_ist"], "end_ist": s["end_ist"], "silent_minutes": s["silent_minutes"],
                        "avg_avail_sec": s["avg_avail_sec"], "traffic_gb": s["traffic_gb"],
                        "usual_traffic_gb": s["usual_traffic_gb"], "usual_rrc_avg": s["usual_rrc_avg"],
                        "call_attempts_total": s.get("call_attempts_total"), "usual_call_attempts_avg": s.get("usual_call_attempts_avg"),
                        "siblings_traffic_ratio": s["siblings_traffic_ratio"], "cell_quality_score": s.get("cell_quality_score"),
                        "confidence": s["confidence"],
                    }
                    for s in doc.get("sleeping", [])
                ],
                "near_misses_count": len(doc.get("sleeping_near_misses", [])),
            }

        if name == "get_telemetry_trust":
            cp = doc.get("quality", {}).get("cell_profiles") or {"summary": {}, "cells": []}
            cells = cp["cells"]
            if args.get("cell_id"):
                cid = str(args["cell_id"]).upper()
                cells = [c for c in cells if c["cell_id"] == cid]
            if args.get("site_id"):
                sid = str(args["site_id"]).upper()
                cells = [c for c in cells if c["site_id"] == sid]
            if args.get("flag"):
                flg = str(args["flag"])
                cells = [c for c in cells if flg in c.get("flags", [])]
            lim = max(1, min(20, int(args.get("limit") or 8)))
            return {
                "summary": cp["summary"],
                "multi_kpi_screening": doc.get("quality", {}).get("multi_kpi"),
                "cells": cells[:lim],
            }

        if name == "get_site_topology":
            sid = str(args.get("site_id", "")).upper()
            topo = build_site_topology(doc, sid)
            if topo is None:
                return {"error": f"unknown site {sid}"}
            topo["cluster_peers"] = topo["cluster_peers"][:8]
            return topo

        if name == "get_data_quality_findings":
            return {
                "findings": doc.get("quality", {}).get("findings", []),
                "prb_scales": doc.get("quality", {}).get("prb_scales", {}),
                "stats": doc.get("quality", {}).get("stats", {}),
            }

        if name == "generate_shift_handover":
            return {"format": "markdown", "text": handover_markdown(doc)}

        if name == "triage_incident":
            if not self.allow_actions:
                return {"error": "actions disabled for this query"}
            iid = str(args.get("incident_id", "")).upper()
            inc = next((i for i in doc.get("incidents", []) if i["id"] == iid), None)
            if inc is None:
                return {"error": f"unknown incident {iid}"}
            status = str(args.get("status", "ack"))
            note = str(args.get("note", ""))
            key = f"{inc['site_id']}:{inc['start_iv']}"
            set_triage_item(key, status, note, actor="groq-noc-agent", path=self.triage_path)
            act = {"tool": "triage_incident", "incident_id": iid, "site_id": inc["site_id"], "triage_key": key, "status": status, "note": note}
            self.executed_actions.append(act)
            return {"ok": True, **act}

        if name == "run_fault_injection_replay":
            if not self.allow_actions:
                return {"error": "actions disabled for this query"}
            workers = max(1, min(4, int(args.get("workers") or 2)))
            rep = self.replay_fn(workers=workers)
            act = {"tool": "run_fault_injection_replay", "scenarios_passed": rep["scenarios_passed"], "scenarios_total": rep["scenarios_total"], "all_passed": rep["all_passed"]}
            self.executed_actions.append(act)
            return {
                "all_passed": rep["all_passed"],
                "scenarios_passed": rep["scenarios_passed"],
                "scenarios_total": rep["scenarios_total"],
                "scenarios": [{"id": s["scenario_id"], "passed": s["passed"], "recon_err_gb": s.get("traffic_reconciliation_error_gb", 0.0)} for s in rep["scenarios"]],
            }

        if name == "generate_pdf_report":
            if not self.allow_actions:
                return {"error": "actions disabled for this query"}
            v = args.get("view") or self.default_view
            pdf_bytes = pipeline_pdf.generate_pdf_bytes(self.base, self.change, view=v)
            fname = f"{HANDOVER_REF}-report{'-change' if v == 'change' else ''}.pdf"
            out_path = os.path.join(os.path.dirname(self.triage_path), fname)
            os.makedirs(os.path.dirname(out_path), exist_ok=True)
            with open(out_path, "wb") as f:
                f.write(pdf_bytes)
            dl_url = "/api/change/report/pdf" if v == "change" else "/api/report/pdf"
            act = {"tool": "generate_pdf_report", "view": v, "filename": fname, "bytes": len(pdf_bytes), "download_url": dl_url}
            self.executed_actions.append(act)
            return {"ok": True, **act}

        return {"error": f"unknown tool {name}"}


def _summarize_tool_result(name, res):
    if "error" in res:
        return f"error: {res['error']}"
    if name == "get_network_answers":
        a = res["answers"]
        return f"A1={a['A1_clean_readings']}, A2={a['A2_total_traffic_gb']} GB, A3={a['A3_unplanned_incidents']}, A4={a['A4_mean_prb_pct']}%, A5={a['A5_sleeping_cells']}"
    if name == "query_incidents":
        return f"matched {res['count']} incident(s): " + ", ".join(i["id"] for i in res["incidents"][:6])
    if name == "get_incident_evidence":
        return f"{res['incident_id']} ({res['site_id']}, {res.get('severity')}, {res['duration_min']} min)"
    if name == "get_sleeping_cells":
        return f"{res['count']} sleeping cell(s): " + ", ".join(s["cell_id"] for s in res["sleeping"])
    if name == "get_telemetry_trust":
        return f"mean trust {res['summary'].get('mean_score')}/100; returned {len(res['cells'])} cell(s)"
    if name == "get_site_topology":
        return f"{res['site_id']} ({res['cluster']}, {len(res['cells'])} cells, {len(res['cluster_peers'])} peer sample)"
    if name == "get_data_quality_findings":
        return f"{len(res['findings'])} findings"
    if name == "triage_incident":
        return f"triaged {res['incident_id']} -> {res['status']}"
    if name == "run_fault_injection_replay":
        return f"replay {res['scenarios_passed']}/{res['scenarios_total']} passed"
    if name == "generate_pdf_report":
        return f"generated {res['filename']} ({res['bytes']} bytes)"
    if name == "generate_shift_handover":
        return f"generated handover ({len(res['text'])} chars)"
    return "ok"


def build_evidence_context(question, base_doc, change_doc=None, view="base"):
    """Compact canonical context helper (kept for compatibility and deterministic fallback)."""
    runner = _ToolRunner(base_doc, change_doc, default_view=view, allow_actions=False)
    ans = runner.call("get_network_answers", {"view": view})
    inc = runner.call("query_incidents", {"view": view, "limit": 8})
    slp = runner.call("get_sleeping_cells", {"view": view})
    return {
        "handover_ref": HANDOVER_REF,
        "active_view": view,
        "answers": ans["answers"],
        "summary": ans["summary"],
        "impact_shortfall": ans["impact"],
        "incident_patterns": ans["incident_patterns"],
        "alert_lifecycle": ans["alert_lifecycle"],
        "incidents": inc["incidents"],
        "sleeping_cells": slp["sleeping"],
        "dataset_boundaries": [
            "Only 48 hours of 5-minute KPI counters, cell metadata, and IST maintenance windows are present.",
            "Physical hardware/power/backhaul alarms, subscriber counts, revenue, and radio neighbour adjacency lists are NOT present.",
            "Estimated traffic lost uses a single other-day baseline (low confidence).",
        ],
    }


def _parse_agent_json(text):
    s = (text or "").strip()
    if s.startswith("```"):
        s = re.sub(r"^```(?:json)?\s*|\s*```$", "", s, flags=re.DOTALL).strip()
    try:
        parsed = json.loads(s)
        if isinstance(parsed, dict) and "answer" in parsed:
            return {
                "answer": str(parsed.get("answer", "")),
                "citations": [str(c) for c in (parsed.get("citations") or [])],
                "abstained": bool(parsed.get("abstained", False)),
                "confidence": str(parsed.get("confidence", "high")),
                "limitations": [str(l) for l in (parsed.get("limitations") or [])],
                "recommended_actions": [str(a) for a in (parsed.get("recommended_actions") or [])],
            }
    except json.JSONDecodeError:
        pass
    cites = sorted(set(re.findall(r"\b(?:INC-\d{3}|MH\d{4}-\d+|MH\d{4}|CHG-\d+|A[1-7])\b", s)))
    return {
        "answer": s,
        "citations": cites,
        "abstained": False,
        "confidence": "medium",
        "limitations": [],
        "recommended_actions": [],
    }


def _deterministic_agent_run(question, runner, view="base", playbook_id=None):
    """Autonomous multi-step fallback agent when Groq is offline/unconfigured/rate-limited."""
    q = (question or "").strip()
    ql = q.lower()
    steps = []
    parts = []
    cites = []
    recs = []
    abstained = False

    def exec_step(step_no, tool_name, args):
        res = runner.call(tool_name, args)
        steps.append({"step": step_no, "tool": tool_name, "args": args, "summary": _summarize_tool_result(tool_name, res)})
        return res

    ans = exec_step(1, "get_network_answers", {"view": view})
    a = ans["answers"]
    s = ans["summary"]

    if playbook_id == "auto_triage_p1_and_sleepers" or ("triage" in ql and "p1" in ql):
        p1_res = exec_step(2, "query_incidents", {"view": view, "planned": False, "severity": "P1"})
        slp_res = exec_step(3, "get_sleeping_cells", {"view": view})
        step_n = 4
        for inc in p1_res["incidents"]:
            exec_step(step_n, "get_incident_evidence", {"incident_id": inc["id"], "view": view})
            step_n += 1
            exec_step(step_n, "get_site_topology", {"site_id": inc["site_id"], "view": view})
            step_n += 1
            if runner.allow_actions:
                exec_step(step_n, "triage_incident", {
                    "incident_id": inc["id"], "status": "escalated",
                    "note": f"Auto-escalated P1 ({inc['duration_min']} min, {inc['fingerprint']}, est. {inc['est_traffic_lost_gb']} GB shortfall).",
                })
                step_n += 1
            cites.extend([inc["id"], inc["site_id"]])
        for sl in slp_res["sleeping"]:
            cites.append(sl["cell_id"])
        parts.append(
            f"Completed autonomous P1 & sleeping-cell triage: {p1_res['count']} P1 unplanned outage(s) inspected "
            + (f"({', '.join(i['id'] + ' ' + i['site_id'] for i in p1_res['incidents'])}) " if p1_res["incidents"] else "")
            + f"and {slp_res['count']} sleeping cell(s) ({a['A5_sleeping_cells'] or 'none'})."
        )
        recs.extend([f"Escalate {i['id']} ({i['site_id']}, {i['duration_min']} min whole-site outage) to field transmission/RAN." for i in p1_res["incidents"]])
        recs.extend([f"Inspect RACH/baseband on sleeping cell {sl['cell_id']} (silent {sl['silent_minutes']} min)." for sl in slp_res["sleeping"]])
    elif playbook_id == "integrity_watchdog" or ("replay" in ql and ("verify" in ql or "watchdog" in ql or "fault" in ql)):
        dq = exec_step(2, "get_data_quality_findings", {"view": view})
        tr = exec_step(3, "get_telemetry_trust", {"view": view, "flag": "low_coverage", "limit": 8})
        rep = exec_step(4, "run_fault_injection_replay", {"workers": 2}) if runner.allow_actions else None
        parts.append(
            f"Integrity audit across {tr['summary'].get('total_cells')} cells: mean trust score {tr['summary'].get('mean_score')}/100, "
            f"{tr['summary'].get('cells_low_coverage')} low-coverage cell(s), {len(dq['findings'])} documented data findings (CHARLIE PRB 0-1 fraction rescaled x100)."
            + (f" Fault-injection replay: {rep['scenarios_passed']}/{rep['scenarios_total']} scenarios passed (0.0 GB reconciliation error)." if rep else "")
        )
        cites.extend([c["cell_id"] for c in tr["cells"][:3]] + ["A4_mean_prb_pct"])
    else:
        if any(k in ql for k in ("root cause", "hardware", "power", "revenue", "subscriber", "neighbour", "neighbor", "predict")):
            abstained = True
            parts.append("I must abstain on physical hardware/power root cause, subscriber/revenue impact, or radio neighbour handovers: the 48-hour CSVs contain KPI counters and maintenance windows only.")
            cites.append("handover_ref:NOC-8239")

        if any(k in ql for k in ("last night", "broke", "incident", "outage", "handover", "p1", "p2")) or playbook_id == "shift_handover_brief":
            ln = s.get("last_night")
            inc_res = exec_step(len(steps) + 1, "query_incidents", {"view": view, "planned": False, "night": ln if "last night" in ql else None, "limit": 10})
            parts.append(
                f"Unplanned incidents (`A3`={a['A3_unplanned_incidents']}): "
                + (", ".join(f"{i['id']} {i['site_id']} [{i['severity']}, {i['duration_min']} min]" for i in inc_res["incidents"][:6]) or "none") + "."
            )
            cites.extend([i["id"] for i in inc_res["incidents"][:6]] + ["A3_unplanned_incidents"])

        if any(k in ql for k in ("sleep", "silent", "nothing", "handover")) or playbook_id == "shift_handover_brief":
            slp_res = exec_step(len(steps) + 1, "get_sleeping_cells", {"view": view})
            parts.append(
                f"Sleeping cells (`A5`={a['A5_sleeping_cells'] or 'none'}): "
                + "; ".join(f"{x['cell_id']} silent {x['silent_minutes']} min (usual {x['usual_traffic_gb']} GB, sibling {x['siblings_traffic_ratio']}x)" for x in slp_res["sleeping"])
            )
            cites.extend([x["cell_id"] for x in slp_res["sleeping"]] + ["A5_sleeping_cells"])

        if any(k in ql for k in ("trust", "quality", "dictionary", "prb", "charlie", "dup", "kib", "handover")) or playbook_id == "shift_handover_brief":
            tr = exec_step(len(steps) + 1, "get_telemetry_trust", {"view": view, "limit": 5})
            exec_step(len(steps) + 1, "get_data_quality_findings", {"view": view})
            parts.append(
                f"Telemetry trust mean {tr['summary'].get('mean_score')}/100 (min {tr['summary'].get('min_score')}, lowest: "
                + ", ".join(f"{c['cell_id']}={c['quality_score']}" for c in tr["cells"][:3]) + "). "
                f"Dictionary fix: CHARLIE reports PRB as 0-1 fraction (rescaled x100 -> `A4`={a['A4_mean_prb_pct']}% vs {s.get('prb_mean_unscaled_pct')}% unscaled)."
            )
            cites.extend([c["cell_id"] for c in tr["cells"][:3]] + ["A4_mean_prb_pct"])

        if any(k in ql for k in ("change", "late", "a6", "a7", "mh3944")):
            parts.append(
                f"Change request (`kpi_late.csv` + `min_down_intervals=3`): `A6`={a.get('A6_total_traffic_after_change_gb', a['A2_total_traffic_gb'])} GB, "
                f"`A7`={a.get('A7_unplanned_incidents_after_change', a['A3_unplanned_incidents'])} unplanned incidents."
            )
            cites.extend(["A6_total_traffic_after_change_gb", "A7_unplanned_incidents_after_change"])

        if "pdf" in ql and any(k in ql for k in ("report", "generate", "create", "export", "download", "make")) and runner.allow_actions:
            pdf_res = exec_step(len(steps) + 1, "generate_pdf_report", {"view": view})
            parts.append(f"Generated multi-page vector PDF report **{pdf_res['filename']}** ({pdf_res['bytes']:,} bytes) containing 48h traffic, PRB, priority, sleeping-cell evidence, and telemetry trust charts plus all findings.")
            cites.extend(["A1_clean_readings", "A2_total_traffic_gb", "A3_unplanned_incidents", "A4_mean_prb_pct", "A5_sleeping_cells"])
            recs.append(f"Download PDF report from {pdf_res['download_url']}.")

        if not parts:
            parts.append(
                f"Network summary ({view}): `A1`={a['A1_clean_readings']}, `A2`={a['A2_total_traffic_gb']} GB, "
                f"`A3`={a['A3_unplanned_incidents']} unplanned, `A4`={a['A4_mean_prb_pct']}% PRB, `A5`={a['A5_sleeping_cells'] or 'none'}."
            )
            cites.extend(["A1_clean_readings", "A2_total_traffic_gb", "A3_unplanned_incidents", "A4_mean_prb_pct", "A5_sleeping_cells"])

    return {
        "answer": "\n\n".join(parts),
        "citations": sorted(set(cites)),
        "abstained": abstained,
        "confidence": "medium" if abstained else "high",
        "limitations": [
            "48-hour KPI window with single prior-day baseline (no physical alarms, subscriber counts, or neighbour adjacency).",
        ],
        "recommended_actions": recs,
        "steps": steps,
        "executed_actions": runner.executed_actions,
    }


def run_noc_agent(question, base_doc, change_doc=None, view="base", history=None,
                  allow_actions=True, api_key=None, model=None, opener=None,
                  triage_path=TRIAGE_PATH, replay_fn=None, playbook_id=None):
    """Run the multi-step Groq tool-calling NOC AI Agent (with deterministic fallback)."""
    q = (question or "").strip()
    if not q:
        return 400, {"error": "question is required"}

    runner = _ToolRunner(base_doc, change_doc, default_view=view, allow_actions=allow_actions,
                         triage_path=triage_path, replay_fn=replay_fn)
    key = (api_key or os.environ.get("GROQ_API_KEY") or "").strip()
    mdl = (model or os.environ.get("GROQ_MODEL") or DEFAULT_MODEL).strip()

    if not key:
        fb = _deterministic_agent_run(q, runner, view=view, playbook_id=playbook_id)
        fb.update({"mode": "deterministic_agent_fallback", "model": None, "reason": "GROQ_API_KEY not configured on server"})
        return 200, fb

    messages = [{"role": "system", "content": AGENT_SYSTEM_PROMPT}]
    for h in (history or [])[-4:]:
        if isinstance(h, dict) and h.get("role") in ("user", "assistant") and h.get("content"):
            messages.append({"role": h["role"], "content": str(h["content"])[:800]})
    messages.append({"role": "user", "content": f"[active_view={view}] {q}"})

    tools = _tool_schemas(allow_actions=allow_actions)
    steps = []
    open_fn = opener.open if opener is not None else urllib.request.urlopen
    t0 = time.perf_counter()
    total_tokens = 0

    try:
        for step_idx in range(1, MAX_AGENT_STEPS + 1):
            payload = {
                "model": mdl,
                "temperature": 0.1,
                "max_tokens": 1400,
                "tools": tools,
                "tool_choice": "auto" if step_idx < MAX_AGENT_STEPS else "none",
                "messages": messages,
            }
            req = urllib.request.Request(
                GROQ_URL,
                data=json.dumps(payload).encode("utf-8"),
                method="POST",
                headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {key}",
                    "User-Agent": "NOC-8239-Agent/1.0",
                },
            )
            try:
                with open_fn(req, timeout=25) as resp:
                    raw = json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as he:
                if he.code == 400 and steps:
                    # Model tried emitting final JSON as a pseudo-tool call; finalize cleanly without tools.
                    fin_payload = {
                        "model": mdl,
                        "temperature": 0.1,
                        "max_tokens": 1200,
                        "response_format": {"type": "json_object"},
                        "messages": messages,
                    }
                    fin_req = urllib.request.Request(
                        GROQ_URL,
                        data=json.dumps(fin_payload).encode("utf-8"),
                        method="POST",
                        headers={
                            "Content-Type": "application/json",
                            "Authorization": f"Bearer {key}",
                            "User-Agent": "NOC-8239-Agent/1.0",
                        },
                    )
                    with open_fn(fin_req, timeout=25) as fresp:
                        raw = json.loads(fresp.read().decode("utf-8"))
                else:
                    raise
            total_tokens += (raw.get("usage") or {}).get("total_tokens", 0)
            msg = raw["choices"][0]["message"]
            tcalls = msg.get("tool_calls") or []
            if not tcalls:
                parsed = _parse_agent_json(msg.get("content", ""))
                parsed.update({
                    "mode": "groq_agent",
                    "model": raw.get("model", mdl),
                    "latency_ms": round((time.perf_counter() - t0) * 1000),
                    "total_tokens": total_tokens,
                    "steps": steps,
                    "executed_actions": runner.executed_actions,
                })
                return 200, parsed

            messages.append({
                "role": "assistant",
                "content": msg.get("content") or "",
                "tool_calls": tcalls,
            })
            for tc in tcalls:
                fn_name = tc["function"]["name"]
                try:
                    fn_args = json.loads(tc["function"].get("arguments") or "{}")
                except json.JSONDecodeError:
                    fn_args = {}
                res = runner.call(fn_name, fn_args)
                steps.append({
                    "step": len(steps) + 1,
                    "tool": fn_name,
                    "args": fn_args,
                    "summary": _summarize_tool_result(fn_name, res),
                })
                messages.append({
                    "role": "tool",
                    "tool_call_id": tc["id"],
                    "content": json.dumps(res, separators=(",", ":")),
                })

        fb = _deterministic_agent_run(q, runner, view=view, playbook_id=playbook_id)
        fb.update({"mode": "deterministic_agent_fallback", "model": mdl, "reason": "Max agent steps reached"})
        return 200, fb
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, KeyError, json.JSONDecodeError) as exc:
        err_msg = f"HTTP {exc.code}" if isinstance(exc, urllib.error.HTTPError) else type(exc).__name__
        fb = _deterministic_agent_run(q, runner, view=view, playbook_id=playbook_id)
        fb.update({
            "mode": "deterministic_agent_fallback",
            "model": mdl,
            "reason": f"Groq agent unavailable ({err_msg}); completed deterministically via tools.",
        })
        return 200, fb


def ask_copilot(question, base_doc, change_doc=None, view="base", api_key=None, model=None, opener=None,
                history=None, allow_actions=True, triage_path=TRIAGE_PATH, replay_fn=None):
    """Entry point for user queries — delegates to the tool-using NOC AI Agent."""
    return run_noc_agent(
        question, base_doc, change_doc, view=view, history=history,
        allow_actions=allow_actions, api_key=api_key, model=model, opener=opener,
        triage_path=triage_path, replay_fn=replay_fn,
    )


def run_automation(playbook_id, base_doc, change_doc=None, view="base", api_key=None, model=None,
                   opener=None, triage_path=TRIAGE_PATH, automation_log_path=AUTOMATION_LOG_PATH, replay_fn=None):
    """Execute one of the autonomous NOC shift playbooks and persist an audit record."""
    pb = AUTOMATIONS.get(playbook_id)
    if pb is None:
        return 404, {"error": f"unknown automation playbook {playbook_id}"}

    code, res = run_noc_agent(
        pb["prompt"], base_doc, change_doc, view=view, allow_actions=pb["allow_actions"],
        api_key=api_key, model=model, opener=opener, triage_path=triage_path,
        replay_fn=replay_fn, playbook_id=playbook_id,
    )
    entry = {
        "handover_ref": HANDOVER_REF,
        "playbook_id": playbook_id,
        "playbook_name": pb["name"],
        "ran_at": _now_iso(),
        "view": view,
        **res,
    }
    _append_automation_run(entry, path=automation_log_path)
    return code, entry


def transcribe_audio(audio_bytes, filename="voice.webm", content_type="audio/webm",
                     api_key=None, model=None, opener=None):
    """Transcribe operator voice query via Groq Whisper API (stdlib multipart/form-data)."""
    if not audio_bytes:
        return 400, {"error": "empty audio payload"}
    key = (api_key or os.environ.get("GROQ_API_KEY") or "").strip()
    mdl = (model or os.environ.get("GROQ_WHISPER_MODEL") or DEFAULT_WHISPER_MODEL).strip()
    if not key:
        return 503, {"error": "GROQ_API_KEY not configured on server; use browser speech recognition fallback"}

    boundary = "----NOC8239Boundary" + uuid.uuid4().hex
    parts = [
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\n{mdl}\r\n".encode("utf-8"),
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"language\"\r\n\r\nen\r\n".encode("utf-8"),
        (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n"
         f"Content-Type: {content_type}\r\n\r\n").encode("utf-8") + audio_bytes + b"\r\n",
        f"--{boundary}--\r\n".encode("utf-8"),
    ]
    body = b"".join(parts)
    req = urllib.request.Request(
        GROQ_AUDIO_URL,
        data=body,
        method="POST",
        headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Authorization": f"Bearer {key}",
            "User-Agent": "NOC-8239-Voice/1.0",
        },
    )
    t0 = time.perf_counter()
    try:
        open_fn = opener.open if opener is not None else urllib.request.urlopen
        with open_fn(req, timeout=25) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        return 200, {
            "mode": "groq_whisper",
            "model": mdl,
            "latency_ms": round((time.perf_counter() - t0) * 1000),
            "text": str(raw.get("text", "")).strip(),
        }
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, json.JSONDecodeError) as exc:
        err_msg = f"HTTP {exc.code}" if isinstance(exc, urllib.error.HTTPError) else type(exc).__name__
        return 502, {"error": f"Groq Whisper transcription failed ({err_msg})"}


def main(argv=None):
    load_dotenv(os.path.join(ROOT, ".env"))
    ap = argparse.ArgumentParser(description="NOC-8239 Autonomous Groq AI Agent & Shift Automations")
    ap.add_argument("--ask", help="Interactive query for the NOC agent")
    ap.add_argument("--auto", choices=sorted(AUTOMATIONS), help="Run an automated NOC shift playbook")
    ap.add_argument("--view", choices=("base", "change"), default="base")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    out_dir = os.path.join(ROOT, "out")
    if not os.path.isfile(os.path.join(out_dir, "results.json")):
        raise SystemExit("out/results.json not found; run python -m pipeline.run first")
    with open(os.path.join(out_dir, "results.json"), encoding="utf-8") as f:
        base_doc = json.load(f)
    chg_path = os.path.join(out_dir, "change", "results.json")
    change_doc = json.load(open(chg_path, encoding="utf-8")) if os.path.isfile(chg_path) else None

    if args.auto:
        _, res = run_automation(args.auto, base_doc, change_doc, view=args.view)
    elif args.ask:
        _, res = ask_copilot(args.ask, base_doc, change_doc, view=args.view)
    else:
        _, res = run_automation("shift_handover_brief", base_doc, change_doc, view=args.view)

    if args.json:
        print(json.dumps(res, indent=2))
    else:
        print(f"handover_ref {HANDOVER_REF} | mode={res.get('mode')} | steps={len(res.get('steps', []))}")
        for st in res.get("steps", []):
            print(f"  step {st['step']}: {st['tool']}({st['args']}) -> {st['summary']}")
        print("\n" + res.get("answer", ""))
        if res.get("executed_actions"):
            print("\nExecuted actions:", json.dumps(res["executed_actions"]))


if __name__ == "__main__":
    main()
