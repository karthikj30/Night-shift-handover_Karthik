"""Evidence-grounded NOC Copilot powered by Groq AI (stdlib only).

Implements PDF Section 18.3 #13 / 19.1 / 21.2:
  - Deterministic retrieval over canonical results.json (base + change request)
  - LLM explains already-computed evidence, cites exact record IDs, and abstains
    when requested evidence (e.g. physical root cause, subscriber/revenue loss,
    radio neighbour adjacency) is absent from the 48h telemetry dataset
  - Never exposes or persists API keys in responses or tracked files
"""
import json
import os
import re
import time
import urllib.error
import urllib.request

from .detect import HANDOVER_REF

GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"
DEFAULT_MODEL = "openai/gpt-oss-120b"

SYSTEM_PROMPT = """You are the NOC-8239 Evidence-Grounded Handover Copilot for a 480-cell mobile network.
Rules you MUST follow strictly:
1. Answer ONLY from the provided canonical JSON evidence context. NEVER invent counters, traffic totals, alarms, timestamps, or cell IDs.
2. Cite exact record IDs or answer keys (e.g. INC-023, MH5256, MH1453-3, CHG-81330, A1-A7) for every factual statement.
3. Explicitly abstain (set "abstained": true) if the user asks for something not observable in the 48h telemetry CSVs—such as physical hardware/power/fibre root cause without alarms, subscriber/revenue impact, radio neighbour handover adjacency, or multi-week seasonality—and state what additional data would be needed.
4. Distinguish observed facts from estimated baseline shortfall proxies (48h single prior-day baseline).
5. Return ONLY a valid JSON object with these exact keys:
{
  "answer": "Concise, clear operator answer in markdown using only facts from the context.",
  "citations": ["list", "of", "exact", "IDs", "or", "keys", "referenced"],
  "abstained": false,
  "confidence": "high" | "medium" | "low",
  "limitations": ["explicit caveats relevant to this query"]
}"""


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


def build_evidence_context(question, base_doc, change_doc=None, view="base"):
    """Deterministic retrieval of relevant canonical evidence for a user query."""
    doc = change_doc if (view == "change" and change_doc is not None) else base_doc
    q = (question or "").strip()
    ql = q.lower()

    # Extract explicit IDs mentioned in the question
    inc_ids = set(re.findall(r"\bINC-\d{3}\b", q.upper()))
    site_ids = set(re.findall(r"\bMH\d{4}\b", q.upper()))
    cell_ids = set(re.findall(r"\bMH\d{4}-\d+\b", q.upper()))
    tickets = set(re.findall(r"\bCHG-\d+\b", q.upper()))
    clusters = set(re.findall(r"\bCL-\d+\b", q.upper()))
    for c in cell_ids:
        site_ids.add(c.rsplit("-", 1)[0])

    # Score incidents by relevance to the query
    scored_inc = []
    for inc in doc.get("incidents", []):
        score = 0
        if inc["id"] in inc_ids:
            score += 100
        if inc["site_id"] in site_ids:
            score += 60
        if any(c in cell_ids for c in inc["cells"]):
            score += 60
        if inc.get("ticket") in tickets:
            score += 60
        if inc["cluster"] in clusters:
            score += 30
        if inc["vendor"].lower() in ql:
            score += 20
        if "last night" in ql and inc.get("night") == doc["summary"].get("last_night"):
            score += 25
        if "planned" in ql and inc["planned"]:
            score += 15
        if ("unplanned" in ql or "broke" in ql or "outage" in ql) and not inc["planned"]:
            score += 10
        if not inc["planned"]:
            score += (inc.get("priority_score") or 0) * 0.1
        scored_inc.append((score, inc))

    scored_inc.sort(key=lambda x: (-x[0], x[1]["start_iv"]))
    selected_inc = [
        {
            "id": i["id"], "site_id": i["site_id"], "cluster": i["cluster"], "vendor": i["vendor"],
            "planned": i["planned"], "ticket": i["ticket"], "night": i.get("night"),
            "start_ist": i["start_ist"], "end_ist": i["end_ist"], "duration_min": i["duration_min"],
            "cells": i["cells"], "est_traffic_lost_gb": i["est_traffic_lost_gb"],
            "severity": i.get("severity"), "priority_score": i.get("priority_score"), "fingerprint": i.get("fingerprint"),
            "sib_ratio": ((i.get("evidence_pack") or {}).get("sibling_context") or {}).get("siblings_traffic_ratio"),
            "restarts": len(((i.get("evidence_pack") or {}).get("telemetry_quality") or {}).get("restarts_near_window") or []),
            "late_ivs": len(((i.get("evidence_pack") or {}).get("telemetry_quality") or {}).get("late_intervals_in_window") or []),
        }
        for _, i in scored_inc[:8]
    ]

    sleeping_summary = [
        {
            "cell_id": s["cell_id"], "site_id": s["site_id"], "vendor": s["vendor"], "band_mhz": s["band_mhz"],
            "start_ist": s["start_ist"], "end_ist": s["end_ist"], "silent_minutes": s["silent_minutes"],
            "avg_avail_sec": s["avg_avail_sec"], "traffic_gb": s["traffic_gb"],
            "usual_traffic_gb": s["usual_traffic_gb"], "usual_rrc_avg": s["usual_rrc_avg"],
            "call_attempts_total": s.get("call_attempts_total"), "usual_call_attempts_avg": s.get("usual_call_attempts_avg"),
            "siblings_traffic_ratio": s["siblings_traffic_ratio"], "cell_quality_score": s.get("cell_quality_score"),
        }
        for s in doc.get("sleeping", [])
    ]

    cp_cells = (doc.get("quality", {}).get("cell_profiles") or {}).get("cells") or []
    matching_cells = [c for c in cp_cells if c["cell_id"] in cell_ids or c["site_id"] in site_ids]
    lowest_trust = cp_cells[:5]
    seen_c = set()
    trust_sample = []
    for c in matching_cells + lowest_trust:
        if c["cell_id"] not in seen_c:
            seen_c.add(c["cell_id"])
            trust_sample.append({
                "cell_id": c["cell_id"], "site_id": c["site_id"], "vendor": c["vendor"],
                "quality_score": c["quality_score"], "missing_intervals": c["missing_intervals"],
                "dup_kib_scaled": c["dup_kib_scaled"], "restarts": c["restarts"],
                "late_filled": c["late_filled"], "late_replaced": c["late_replaced"], "flags": c["flags"],
            })

    answers = dict(base_doc["answers"])
    if change_doc is not None:
        answers["A6_total_traffic_after_change_gb"] = change_doc["answers"]["A2_total_traffic_gb"]
        answers["A7_unplanned_incidents_after_change"] = change_doc["answers"]["A3_unplanned_incidents"]

    include_mw = any(k in ql for k in ("maint", "window", "plan", "chg-")) or bool(tickets)
    include_findings = any(k in ql for k in ("dict", "prb", "charlie", "dup", "kib", "late", "trust", "qual", "wrong", "missing", "restart"))
    pat = doc.get("incident_patterns") or {}
    imp = doc.get("impact") or {}
    ctx = {
        "handover_ref": HANDOVER_REF,
        "active_view": view,
        "window": doc["window"],
        "answers": answers,
        "summary": {
            "incidents_total": doc["summary"]["incidents_total"],
            "incidents_planned": doc["summary"]["incidents_planned"],
            "incidents_unplanned": doc["summary"]["incidents_unplanned"],
            "down_blips": doc["summary"]["down_blips"],
            "traffic_by_vendor_gb": doc["summary"]["traffic_by_vendor_gb"],
            "prb_mean_by_vendor_pct": doc["summary"]["prb_mean_by_vendor_pct"],
            "prb_mean_unscaled_pct": doc["summary"].get("prb_mean_unscaled_pct"),
            "missing_readings": doc["summary"]["missing_readings"],
            "last_night": doc["summary"].get("last_night"),
        },
        "change_request": change_doc.get("change_request") if change_doc else doc.get("change_request"),
        "impact_shortfall": {
            "unplanned_gb": imp.get("unplanned_est_traffic_lost_gb"),
            "sleeping_gb": imp.get("sleeping_est_traffic_lost_gb"),
            "total_unplanned_shortfall_gb": imp.get("total_unplanned_shortfall_gb"),
            "severity_breakdown": imp.get("severity_breakdown"),
            "confidence_label": imp.get("confidence_label"),
        },
        "incident_patterns": {
            "by_fingerprint": pat.get("by_fingerprint"),
            "by_vendor": pat.get("by_vendor"),
            "repeat_offenders": (pat.get("repeat_offender_sites") or [])[:5],
        },
        "alert_lifecycle": doc.get("alert_lifecycle"),
        "quality_findings": [{"title": f["title"], "detail": f["detail"]} for f in (doc.get("quality", {}).get("findings") or [])] if include_findings else [],
        "prb_scales": {v: {"scale": s["scale"], "max_raw": s["max_raw"], "reported_as": s["reported_as"]}
                       for v, s in (doc.get("quality", {}).get("prb_scales") or {}).items()} if include_findings else {},
        "multi_kpi_screening": doc.get("quality", {}).get("multi_kpi"),
        "cell_trust_summary": (doc.get("quality", {}).get("cell_profiles") or {}).get("summary"),
        "cell_trust_sample": trust_sample[:5],
        "selected_incidents": selected_inc,
        "maintenance_windows": [{"ticket": m["ticket"], "site_id": m["site_id"], "start_ist": m["start_ist"], "end_ist": m["end_ist"], "outcome": m["outcome"], "incidents": m["incidents"]}
                                for m in (doc.get("maintenance") or [])] if include_mw else [],
        "sleeping_cells": sleeping_summary,
        "dataset_boundaries": [
            "Only 48 hours of 5-minute KPI counters, cell metadata, and IST maintenance windows are present.",
            "Physical hardware/power/backhaul alarms, subscriber counts, revenue, and radio neighbour adjacency lists are NOT present.",
            "Estimated traffic lost uses a single other-day baseline (low confidence).",
        ],
    }
    return ctx


def _deterministic_fallback(question, ctx):
    ql = (question or "").lower()
    a = ctx["answers"]
    s = ctx["summary"]
    parts = []
    cites = []

    if any(k in ql for k in ("root cause", "why did", "hardware", "power", "revenue", "subscriber", "neighbour", "neighbor", "predict")):
        parts.append("I must abstain on physical root cause, subscriber/revenue impact, or radio neighbour handovers because the 48-hour telemetry CSVs contain KPI counters and maintenance windows only—no equipment alarms, OSS config logs, subscriber mappings, or adjacency tables.")
        cites.append("handover_ref:NOC-8239")
        abstained = True
    else:
        abstained = False

    if any(k in ql for k in ("last night", "broke", "incident", "outage")):
        ln = s.get("last_night")
        ln_inc = [i for i in ctx["selected_incidents"] if i.get("night") == ln and not i["planned"]]
        parts.append(
            f"Across the 48h window there are {a['A3_unplanned_incidents']} unplanned incidents (`A3_unplanned_incidents`). "
            f"Last night ({ln}): {len(ln_inc)} unplanned incident(s) in retrieved top records: "
            + (", ".join(f"{i['id']} {i['site_id']} ({i['duration_min']} min, {i['severity']})" for i in ln_inc) or "see full incident list") + "."
        )
        cites.extend([i["id"] for i in ln_inc] + ["A3_unplanned_incidents"])
    if any(k in ql for k in ("sleep", "silent", "nothing")):
        sl = ctx["sleeping_cells"]
        parts.append(
            f"Sleeping cells (`A5_sleeping_cells`): {a['A5_sleeping_cells'] or 'none'}. "
            + "; ".join(f"{x['cell_id']} silent {x['silent_minutes']} min (usual {x['usual_traffic_gb']} GB, {x['usual_rrc_avg']} users, sibling ratio {x['siblings_traffic_ratio']}x)" for x in sl)
        )
        cites.extend([x["cell_id"] for x in sl] + ["A5_sleeping_cells"])
    if any(k in ql for k in ("dictionary", "prb", "charlie", "wrong")):
        parts.append(
            f"Dictionary discrepancy: R7 states `prb_util` is 0–100%, but vendor CHARLIE reports a 0–1 fraction (max 0.995). Rescaling CHARLIE x100 yields `A4_mean_prb_pct` = {a['A4_mean_prb_pct']}% (vs {s.get('prb_mean_unscaled_pct')}% unscaled)."
        )
        cites.append("A4_mean_prb_pct")
    if any(k in ql for k in ("change", "late", "a6", "a7", "mh3944")):
        cr = ctx.get("change_request") or {}
        parts.append(
            f"After the change request (`kpi_late.csv` + `min_down_intervals=3`): `A6` = {a.get('A6_total_traffic_after_change_gb', a['A2_total_traffic_gb'])} GB, `A7` = {a.get('A7_unplanned_incidents_after_change', a['A3_unplanned_incidents'])} unplanned incidents ({cr.get('late_filled', 0)} gaps filled, {cr.get('late_replaced', 0)} replaced)."
        )
        cites.extend(["A6_total_traffic_after_change_gb", "A7_unplanned_incidents_after_change"])
    if not parts:
        parts.append(
            f"Summary ({ctx['active_view']} view): `A1`={a['A1_clean_readings']} clean readings, `A2`={a['A2_total_traffic_gb']} GB, `A3`={a['A3_unplanned_incidents']} unplanned incidents, `A4`={a['A4_mean_prb_pct']}% PRB, `A5`={a['A5_sleeping_cells'] or 'none'}."
        )
        cites.extend(["A1_clean_readings", "A2_total_traffic_gb", "A3_unplanned_incidents", "A4_mean_prb_pct", "A5_sleeping_cells"])

    return {
        "answer": "\n\n".join(parts),
        "citations": sorted(set(cites)),
        "abstained": abstained,
        "confidence": "medium" if abstained else "high",
        "limitations": ctx["dataset_boundaries"],
    }


def ask_copilot(question, base_doc, change_doc=None, view="base", api_key=None, model=None, opener=None):
    """Query Groq AI with retrieved canonical evidence, or fall back cleanly if no key/network."""
    q = (question or "").strip()
    if not q:
        return 400, {"error": "question is required"}

    ctx = build_evidence_context(q, base_doc, change_doc, view=view)
    key = (api_key or os.environ.get("GROQ_API_KEY") or "").strip()
    mdl = (model or os.environ.get("GROQ_MODEL") or DEFAULT_MODEL).strip()

    if not key:
        fb = _deterministic_fallback(q, ctx)
        fb.update({"mode": "deterministic_fallback", "model": None, "reason": "GROQ_API_KEY not configured on server"})
        return 200, fb

    payload = {
        "model": mdl,
        "temperature": 0.1,
        "max_tokens": 900,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": json.dumps({"question": q, "evidence_context": ctx}, separators=(",", ":"))},
        ],
    }
    req = urllib.request.Request(
        GROQ_URL,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {key}",
            "User-Agent": "NOC-8239-Handover/1.0",
        },
    )
    t0 = time.perf_counter()
    try:
        open_fn = opener.open if opener is not None else urllib.request.urlopen
        with open_fn(req, timeout=25) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        latency_ms = round((time.perf_counter() - t0) * 1000)
        content = raw["choices"][0]["message"]["content"]
        parsed = json.loads(content)
        return 200, {
            "mode": "groq",
            "model": raw.get("model", mdl),
            "latency_ms": latency_ms,
            "usage": raw.get("usage"),
            "answer": str(parsed.get("answer", "")),
            "citations": [str(c) for c in (parsed.get("citations") or [])],
            "abstained": bool(parsed.get("abstained", False)),
            "confidence": str(parsed.get("confidence", "medium")),
            "limitations": [str(l) for l in (parsed.get("limitations") or [])],
        }
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, KeyError, json.JSONDecodeError) as exc:
        # Never expose api_key in fallback reasons
        err_msg = type(exc).__name__
        if isinstance(exc, urllib.error.HTTPError):
            err_msg = f"HTTP {exc.code}"
        fb = _deterministic_fallback(q, ctx)
        fb.update({"mode": "deterministic_fallback", "model": mdl, "reason": f"Groq request unavailable ({err_msg}); served grounded deterministic answer."})
        return 200, fb
