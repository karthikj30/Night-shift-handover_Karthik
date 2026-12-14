"""Everything that needs the whole network at once: incidents (R5, R6),
sleeping cells, PRB scaling (R7) and the final results document."""
import math
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from .common import iso, iv_to_utc

HANDOVER_REF = "NOC-8239"
IST = timezone(timedelta(hours=5, minutes=30))


def ist(dt):
    return dt.astimezone(IST).strftime("%Y-%m-%d %H:%M")


def night_of(cfg, dt):
    """Which night shift a moment falls in, in local (IST) time.
    Returns e.g. '07-08 Dec' for 18:00 on 7 Dec .. 06:00 on 8 Dec, or None in the day."""
    loc = dt + timedelta(minutes=cfg["maintenance_tz_offset_min"])
    a, b = cfg.get("night_start_hour_local", 18), cfg.get("night_end_hour_local", 6)
    if loc.hour >= a:
        d0 = loc.date()
    elif loc.hour < b:
        d0 = loc.date() - timedelta(days=1)
    else:
        return None
    d1 = d0 + timedelta(days=1)
    return f"{d0.day:02d}-{d1.day:02d} {d1.strftime('%b')}"


def merge_worker_results(results):
    stats = defaultdict(int)
    runs, cells = [], {}
    vol_iv, prb_sum_iv, prb_cnt_iv, prb_tot = {}, {}, {}, {}
    for r in results:
        for k, v in r["stats"].items():
            if k.startswith("max_"):
                stats[k] = max(stats[k], v)
            else:
                stats[k] += v
        runs.extend(r["runs"])
        cells.update(r["cells"])
        for name, src, dst in (("vol_iv", r["vol_iv"], vol_iv),
                               ("prb_sum_iv", r["prb_sum_iv"], prb_sum_iv),
                               ("prb_cnt_iv", r["prb_cnt_iv"], prb_cnt_iv)):
            for v, arr in src.items():
                if v not in dst:
                    dst[v] = list(arr)
                else:
                    d = dst[v]
                    for i, x in enumerate(arr):
                        d[i] += x
        for v, (s, c, m) in r["prb_tot"].items():
            t = prb_tot.setdefault(v, [0.0, 0, 0.0])
            t[0] += s
            t[1] += c
            t[2] = max(t[2], m)
    return dict(stats), runs, cells, vol_iv, prb_sum_iv, prb_cnt_iv, prb_tot


def prb_scales(cfg, prb_tot):
    """R7 says PRB is 0..100. The data says one vendor reports a 0..1 fraction.
    Data wins: a vendor is scaled x100 if configured, or if auto-detect is on
    and its largest reading over 48h is <= 1.0."""
    out = {}
    for v, (s, c, m) in prb_tot.items():
        frac = v in cfg.get("prb_fraction_vendors", []) or (
            cfg.get("prb_auto_detect_fraction", True) and c > 0 and m <= 1.0)
        out[v] = {"scale": 100.0 if frac else 1.0, "max_raw": m, "readings": c,
                  "mean_raw": (s / c) if c else None,
                  "reported_as": "fraction 0..1" if frac else "percent 0..100"}
    return out


def find_incidents(cfg, runs, cells_meta, maint, cell_series, scales=None, quality_by_cell=None):
    n_min = cfg["min_down_intervals"]
    step = cfg["interval_min"]
    n = cfg["num_intervals"]
    gb = cfg["bytes_per_gb"]
    scales = scales or {}
    quality_by_cell = quality_by_cell or {}
    sev_w = cfg.get("severity_weights") or {}
    p1_thr = sev_w.get("p1_threshold", 70)
    p2_thr = sev_w.get("p2_threshold", 45)
    p3_thr = sev_w.get("p3_threshold", 25)
    long_runs = [r for r in runs if r[2] - r[1] + 1 >= n_min]
    blips = [r for r in runs if r[2] - r[1] + 1 < n_min]

    by_site = defaultdict(list)
    all_site_cells = defaultdict(list)
    for cid, m in cells_meta.items():
        all_site_cells[m["site_id"]].append(cid)
    for cid, s, e in long_runs:
        by_site[cells_meta[cid]["site_id"]].append((s, e, cid))

    windows = defaultdict(list)
    for w in maint:
        windows[w["site_id"]].append(w)

    incidents = []
    for site, rs in by_site.items():
        rs.sort()
        groups = []
        for s, e, cid in rs:
            # R5: same site + overlapping in time (share at least one interval) -> one incident
            if groups and cfg["merge_overlapping_on_site"] and s <= groups[-1]["e"]:
                g = groups[-1]
                g["e"] = max(g["e"], e)
                g["runs"].append((cid, s, e))
            else:
                groups.append({"s": s, "e": e, "runs": [(cid, s, e)]})
        site_cells_all = sorted(all_site_cells.get(site, []))
        for g in groups:
            start = iv_to_utc(cfg, g["s"])
            end = iv_to_utc(cfg, g["e"] + 1)          # end of the last down interval
            planned_by = None
            for w in windows.get(site, []):            # R6: fully inside a window
                if w["start_utc"] <= start and end <= w["end_utc"]:
                    planned_by = w
                    break
            meta = cells_meta[g["runs"][0][0]]
            lost = 0.0
            observed_bytes = 0.0
            obs_att = 0
            obs_drops = 0
            usual_att = 0.0
            restarts_near = []
            late_in_win = []
            missing_adj = 0
            affected_cells = sorted({r[0] for r in g["runs"]})
            for cid, s, e in g["runs"]:
                cs = cell_series[cid]
                lost += baseline_volume(cfg, cs, s, e)
                for iv in range(s, e + 1):
                    if cs["avail"][iv] >= 0:
                        observed_bytes += cs["vol"][iv]
                        if cs.get("attempts") and cs["attempts"][iv] > 0:
                            obs_att += cs["attempts"][iv]
                        if cs.get("drops") and cs["drops"][iv] > 0:
                            obs_drops += cs["drops"][iv]
                    b_att = baseline_at(cfg, cs, iv, "attempts") if cs.get("attempts") else None
                    usual_att += b_att or 0.0
                for r_iv in cs.get("restarts", ()):
                    if s <= r_iv <= min(n - 1, e + 2):
                        restarts_near.append({"cell_id": cid, "iv": r_iv, "utc": iso(iv_to_utc(cfg, r_iv))})
                late_ivs = (cs.get("integrity") or {}).get("late_ivs") or []
                for l_iv in late_ivs:
                    if max(0, s - 1) <= l_iv <= min(n - 1, e + 1):
                        late_in_win.append({"cell_id": cid, "iv": l_iv})
                for adj in (s - 1, e + 1):
                    if 0 <= adj < n and cs["avail"][adj] < 0:
                        missing_adj += 1

            # Correlated sibling activity on the same site (not proven diversion)
            sib_cells = [c for c in site_cells_all if c not in affected_cells]
            sib_today = 0.0
            sib_base = 0.0
            sib_prbs = []
            for scid in sib_cells:
                scs = cell_series.get(scid)
                if not scs:
                    continue
                sc_scale = scales.get(cells_meta[scid]["vendor"], {}).get("scale", 1.0)
                for iv in range(g["s"], g["e"] + 1):
                    if scs["avail"][iv] >= 0:
                        sib_today += scs["vol"][iv]
                        p = scs["prb"][iv]
                        if p == p:
                            sib_prbs.append(p * sc_scale)
                    sib_base += baseline_at(cfg, scs, iv, "vol") or 0.0
            sib_ratio = round(sib_today / sib_base, 2) if sib_base > 0 else None
            sib_prb_avg = round(sum(sib_prbs) / len(sib_prbs), 2) if sib_prbs else None

            dur_min = (g["e"] - g["s"] + 1) * step
            lost_gb = round(lost / gb, 2)
            whole_site = len(affected_cells) >= 3

            # Deterministic fingerprint
            if planned_by is not None:
                fingerprint = "planned_maintenance_verified"
            elif late_in_win:
                fingerprint = "late_revealed_outage"
            elif whole_site:
                fingerprint = "whole_site_outage"
            elif len(affected_cells) > 1:
                fingerprint = "multi_cell_outage"
            elif restarts_near:
                fingerprint = "single_cell_outage_with_reset"
            else:
                fingerprint = "single_cell_outage"

            # Explainable priority score (0-100) and severity tier
            c_dur = min(35.0, (dur_min / 90.0) * 35.0)
            c_blast = 30.0 if whole_site else (20.0 if len(affected_cells) == 2 else 10.0)
            c_traffic = min(25.0, (lost_gb / 10.0) * 25.0)
            c_sib = 10.0 if (sib_ratio is not None and sib_ratio >= 1.15) else (5.0 if (sib_prb_avg is not None and sib_prb_avg >= 70.0) else 0.0)
            raw_prio = round(min(100.0, c_dur + c_blast + c_traffic + c_sib), 1)
            if planned_by is not None:
                priority_score = round(raw_prio * 0.35, 1)
                severity = "planned"
            else:
                priority_score = raw_prio
                if priority_score >= p1_thr:
                    severity = "P1"
                elif priority_score >= p2_thr:
                    severity = "P2"
                elif priority_score >= p3_thr:
                    severity = "P3"
                else:
                    severity = "P4"

            limitations = [
                "Baseline traffic shortfall uses a single other-day comparison in a 48h window (low confidence).",
            ]
            if missing_adj > 0:
                limitations.append(f"{missing_adj} adjacent interval(s) were missing telemetry and not counted as down (R4).")
            if sib_cells:
                limitations.append("Sibling metrics show correlated site activity only; user handover/diversion is not proved.")

            inc_obj = {
                "site_id": site,
                "cluster": meta["cluster"],
                "vendor": meta["vendor"],
                "start_iv": g["s"], "end_iv": g["e"],
                "start_utc": iso(start), "end_utc": iso(end),
                "start_ist": ist(start), "end_ist": ist(end),
                "duration_min": dur_min,
                "cells": affected_cells,
                "runs": [{"cell_id": c, "start_utc": iso(iv_to_utc(cfg, s)),
                          "end_utc": iso(iv_to_utc(cfg, e + 1)), "intervals": e - s + 1,
                          "start_iv": s, "end_iv": e}
                         for c, s, e in sorted(g["runs"], key=lambda r: (r[1], r[0]))],
                "whole_site": whole_site,
                "night": night_of(cfg, start) or night_of(cfg, end - timedelta(minutes=step)),
                "planned": planned_by is not None,
                "ticket": planned_by["ticket"] if planned_by else None,
                "activity": planned_by["activity"] if planned_by else None,
                "est_traffic_lost_gb": lost_gb,
                "severity": severity,
                "priority_score": priority_score,
                "fingerprint": fingerprint,
                "severity_components": {
                    "duration_pts": round(c_dur, 1),
                    "blast_radius_pts": round(c_blast, 1),
                    "traffic_at_risk_pts": round(c_traffic, 1),
                    "sibling_uplift_pts": round(c_sib, 1),
                },
                "evidence_pack": {
                    "rule_version": cfg.get("rule_version", "1.0"),
                    "active_rules": {
                        "min_down_intervals": n_min,
                        "down_when_avail_sec_at_most": cfg["down_when_avail_sec_at_most"],
                        "missing_row_breaks_run": cfg["missing_row_breaks_run"],
                        "merge_overlapping_on_site": cfg["merge_overlapping_on_site"],
                        "maintenance_tz_offset_min": cfg["maintenance_tz_offset_min"],
                    },
                    "baseline_shortfall": {
                        "observed_gb": round(observed_bytes / gb, 3),
                        "baseline_expected_gb": lost_gb,
                        "est_traffic_lost_gb": lost_gb,
                        "estimation_method": "same_time_other_day_pm_slots",
                        "confidence_label": "low_confidence_48h_single_prior_day",
                    },
                    "sibling_context": {
                        "sibling_cells": sib_cells,
                        "siblings_traffic_ratio": sib_ratio,
                        "siblings_prb_avg_pct": sib_prb_avg,
                        "note": "Correlated sibling uplift/load on the same tower; not proven traffic diversion.",
                    },
                    "telemetry_quality": {
                        "cell_quality_scores": {c: quality_by_cell[c]["quality_score"] for c in affected_cells if c in quality_by_cell},
                        "restarts_near_window": restarts_near,
                        "missing_adjacent_intervals": missing_adj,
                        "late_intervals_in_window": late_in_win,
                    },
                    "call_kpi_context": {
                        "usual_call_attempts": round(usual_att, 1),
                        "observed_call_attempts": obs_att,
                        "observed_drop_calls": obs_drops,
                    },
                    "limitations": limitations,
                },
            }
            incidents.append(inc_obj)
    incidents.sort(key=lambda x: (x["start_iv"], x["site_id"]))
    for i, inc in enumerate(incidents, 1):
        inc["id"] = f"INC-{i:03d}"

    # maintenance windows: which incident (if any) used each one
    mw = []
    for w in maint:
        used = [i["id"] for i in incidents if i["ticket"] == w["ticket"]]
        near = [i["id"] for i in incidents if i["site_id"] == w["site_id"] and not i["planned"]]
        mw.append({"ticket": w["ticket"], "site_id": w["site_id"], "activity": w["activity"],
                   "start_ist": w["start_ist"], "end_ist": w["end_ist"],
                   "start_utc": iso(w["start_utc"]), "end_utc": iso(w["end_utc"]),
                   "incidents": used, "unplanned_on_site": near,
                   "outcome": "work done (planned outage seen)" if used else "no outage seen"})
    blip_list = [{"cell_id": c, "site_id": cells_meta[c]["site_id"],
                  "start_utc": iso(iv_to_utc(cfg, s)), "intervals": e - s + 1, "start_iv": s}
                 for c, s, e in sorted(blips, key=lambda r: r[1])]
    return incidents, mw, blip_list


def slots_per_day(cfg):
    return 1440 // cfg["interval_min"]


def baseline_at(cfg, series, iv, key):
    """Mean of the same time of day on the other day(s), +-smooth slots.
    Only intervals where the cell was present and up count."""
    spd = slots_per_day(cfg)
    n = cfg["num_intervals"]
    sm = cfg["sleeping"]["smooth_slots"]
    vals = []
    for d in range(0, n // spd + 1):
        if d == iv // spd:
            continue
        for k in range(-sm, sm + 1):
            j = d * spd + (iv % spd) + k
            if 0 <= j < n and series["avail"][j] > 0:
                vals.append(series[key][j])
    return sum(vals) / len(vals) if vals else None


def baseline_volume(cfg, series, s, e):
    tot = 0.0
    for iv in range(s, e + 1):
        b = baseline_at(cfg, series, iv, "vol")
        tot += b or 0.0
    return tot


def find_sleeping(cfg, cells_meta, cell_series, prb_scale, quality_by_cell=None):
    """A cell is asleep when, for a sustained stretch, it reports itself
    available (avail_sec > 0) yet carries no traffic and has no connected
    users, at a time of day when the same cell is normally busy (judged
    against the other day(s) at the same time). A cell that is quiet at the
    same time every day fails the 'normally busy' test, so it is never flagged."""
    sc = cfg["sleeping"]
    n = cfg["num_intervals"]
    step = cfg["interval_min"]
    gb = cfg["bytes_per_gb"]
    spd = slots_per_day(cfg)
    quality_by_cell = quality_by_cell or {}
    by_site = defaultdict(list)
    for cid, m in cells_meta.items():
        by_site[m["site_id"]].append(cid)

    found = []
    for cid, s in cell_series.items():
        best = None
        cur = None
        for iv in range(n):
            a = s["avail"][iv]
            if a < 0:                      # missing row: neutral, neither breaks nor counts
                continue
            bv = baseline_at(cfg, s, iv, "vol")
            br = baseline_at(cfg, s, iv, "rrc")
            silent = a > cfg["down_when_avail_sec_at_most"] and \
                s["vol"][iv] <= sc["today_max_volume_bytes"] and s["rrc"][iv] <= sc["today_max_rrc"]
            busy = bv is not None and bv >= sc["baseline_min_volume_bytes"] and \
                br is not None and br >= sc["baseline_min_rrc"]
            if silent and busy:
                if cur is None:
                    cur = {"s": iv, "e": iv, "n": 0, "bvol": 0.0, "brrc": 0.0}
                cur["e"] = iv
                cur["n"] += 1
                cur["bvol"] += bv
                cur["brrc"] += br
            else:
                if cur and (best is None or cur["n"] > best["n"]):
                    best = cur
                cur = None
        if cur and (best is None or cur["n"] > best["n"]):
            best = cur
        if best and best["n"] >= 3:
            found.append((cid, best))

    suspects, near = [], []
    for cid, b in sorted(found, key=lambda x: -x[1]["n"]):
        m = cells_meta[cid]
        s = cell_series[cid]
        st, en = b["s"], b["e"]
        win = [iv for iv in range(st, en + 1) if s["avail"][iv] >= 0]
        scale = prb_scale.get(m["vendor"], {}).get("scale", 1.0)
        prb_today = [s["prb"][iv] * scale for iv in win if not math.isnan(s["prb"][iv])]
        sib = [c for c in by_site[m["site_id"]] if c != cid]
        sib_today = sum(cell_series[c]["vol"][iv] for c in sib if c in cell_series for iv in win)
        sib_base = sum(baseline_at(cfg, cell_series[c], iv, "vol") or 0
                       for c in sib if c in cell_series for iv in win)
        att_total = sum(max(0, s["attempts"][iv]) for iv in win) if s.get("attempts") else 0
        drops_total = sum(max(0, s["drops"][iv]) for iv in win) if s.get("drops") else 0
        usual_att = [baseline_at(cfg, s, iv, "attempts") or 0.0 for iv in win] if s.get("attempts") else []
        day = st // spd
        d0, d1 = day * spd, min(n, (day + 1) * spd)
        rec = {
            "cell_id": cid, "site_id": m["site_id"], "cluster": m["cluster"],
            "vendor": m["vendor"], "band_mhz": m["band_mhz"],
            "start_iv": st, "end_iv": en,
            "start_utc": iso(iv_to_utc(cfg, st)), "end_utc": iso(iv_to_utc(cfg, en + 1)),
            "start_ist": ist(iv_to_utc(cfg, st)), "end_ist": ist(iv_to_utc(cfg, en + 1)),
            "silent_intervals": b["n"], "silent_minutes": b["n"] * step,
            "avg_avail_sec": round(sum(s["avail"][iv] for iv in win) / len(win), 1),
            "traffic_gb": round(sum(s["vol"][iv] for iv in win) / gb, 3),
            "rrc_total": sum(max(0, s["rrc"][iv]) for iv in win),
            "usual_traffic_gb": round(b["bvol"] / gb, 2),
            "usual_rrc_avg": round(b["brrc"] / b["n"], 1),
            "call_attempts_total": att_total,
            "drop_calls_total": drops_total,
            "usual_call_attempts_avg": round(sum(usual_att) / len(usual_att), 1) if usual_att else None,
            "prb_avg_pct": round(sum(prb_today) / len(prb_today), 2) if prb_today else None,
            "cell_quality_score": quality_by_cell[cid]["quality_score"] if cid in quality_by_cell else None,
            "siblings": sib,
            "siblings_traffic_ratio": round(sib_today / sib_base, 2) if sib_base else None,
            "estimation_method": "same_time_other_day_pm_slots",
            "confidence_label": "single_prior_day_baseline_48h",
            "limitations": [
                "48-hour dataset provides a single comparison day; multi-week seasonal baseline is recommended for production.",
                "Sibling ratio indicates correlated same-site volume, not proven user handover.",
            ],
            "day_start_iv": d0,
            "series_today_mb": [round(s["vol"][i] / 1e6, 1) if s["avail"][i] >= 0 else None
                                for i in range(d0, d1)],
            "series_usual_mb": [round((baseline_at(cfg, s, i, "vol") or 0) / 1e6, 1)
                                for i in range(d0, d1)],
        }
        rec["confidence"] = "high" if b["n"] >= 2 * sc["min_run_intervals"] else "medium"
        (suspects if b["n"] >= sc["min_run_intervals"] else near).append(rec)
    for r in near:
        r.pop("series_today_mb")
        r.pop("series_usual_mb")
    return suspects, near[:15]


def build_impact_summary(cfg, incidents, sleeping, quality_report):
    unplanned = [i for i in incidents if not i["planned"]]
    planned = [i for i in incidents if i["planned"]]
    un_lost = round(sum(i["est_traffic_lost_gb"] for i in unplanned), 2)
    pl_lost = round(sum(i["est_traffic_lost_gb"] for i in planned), 2)
    sl_lost = round(sum(max(0.0, s["usual_traffic_gb"] - s["traffic_gb"]) for s in sleeping), 2)
    top_inc = sorted(unplanned, key=lambda x: (-x["priority_score"], -x["est_traffic_lost_gb"]))[:5]
    top_slp = sorted(sleeping, key=lambda x: -x["usual_traffic_gb"])[:5]
    sev_counts = {lvl: sum(1 for i in unplanned if i["severity"] == lvl) for lvl in ("P1", "P2", "P3", "P4")}
    return {
        "rule_version": cfg.get("rule_version", "1.0"),
        "estimation_method": "same_time_other_day_pm_slots",
        "confidence_label": "low_confidence_48h_single_prior_day",
        "disclaimer": "Estimated baseline traffic shortfall proxy, not measured lost traffic, revenue, or subscriber impact.",
        "unplanned_est_traffic_lost_gb": un_lost,
        "planned_est_traffic_lost_gb": pl_lost,
        "sleeping_est_traffic_lost_gb": sl_lost,
        "total_unplanned_shortfall_gb": round(un_lost + sl_lost, 2),
        "severity_breakdown": sev_counts,
        "telemetry_trust": quality_report["summary"],
        "top_priority_incidents": [
            {"id": i["id"], "site_id": i["site_id"], "severity": i["severity"], "priority_score": i["priority_score"],
             "fingerprint": i["fingerprint"], "duration_min": i["duration_min"], "est_traffic_lost_gb": i["est_traffic_lost_gb"]}
            for i in top_inc
        ],
        "top_sleeping_impact": [
            {"cell_id": s["cell_id"], "site_id": s["site_id"], "silent_minutes": s["silent_minutes"],
             "usual_traffic_gb": s["usual_traffic_gb"], "usual_rrc_avg": s["usual_rrc_avg"]}
            for s in top_slp
        ],
    }


def build_incident_patterns_and_lifecycle(cfg, cells_meta, incidents, blips, mw, sleeping, missing):
    """Deterministic pattern grouping (fingerprints, vendor/cluster concentrations,
    repeat-offender sites) and Prometheus-style alert lifecycle / noise suppression."""
    by_fp = defaultdict(int)
    by_vendor = {}
    by_cluster = {}
    by_site = {}

    for m in cells_meta.values():
        by_vendor.setdefault(m["vendor"], {"unplanned": 0, "planned": 0, "minutes_down": 0})
        by_cluster.setdefault(m["cluster"], {"unplanned": 0, "planned": 0, "sleeping": 0})
        by_site.setdefault(m["site_id"], {
            "site_id": m["site_id"], "cluster": m["cluster"], "vendor": m["vendor"],
            "unplanned_incidents": 0, "planned_incidents": 0, "blips": 0, "sleeping_cells": 0,
            "total_events": 0,
        })

    for inc in incidents:
        by_fp[inc.get("fingerprint", "unknown")] += 1
        v = by_vendor.setdefault(inc["vendor"], {"unplanned": 0, "planned": 0, "minutes_down": 0})
        c = by_cluster.setdefault(inc["cluster"], {"unplanned": 0, "planned": 0, "sleeping": 0})
        s = by_site[inc["site_id"]]
        if inc["planned"]:
            v["planned"] += 1
            c["planned"] += 1
            s["planned_incidents"] += 1
        else:
            v["unplanned"] += 1
            v["minutes_down"] += inc["duration_min"]
            c["unplanned"] += 1
            s["unplanned_incidents"] += 1
            s["total_events"] += 1

    for b in blips:
        s = by_site.get(b["site_id"])
        if s:
            s["blips"] += 1
            s["total_events"] += 1

    for sl in sleeping:
        by_cluster[sl["cluster"]]["sleeping"] += 1
        s = by_site.get(sl["site_id"])
        if s:
            s["sleeping_cells"] += 1
            s["total_events"] += 1

    repeat_sites = sorted(
        [s for s in by_site.values() if s["total_events"] >= 2],
        key=lambda x: (-x["unplanned_incidents"], -x["total_events"], x["site_id"]),
    )[:15]

    unplanned_cnt = sum(1 for i in incidents if not i["planned"])
    planned_cnt = len(incidents) - unplanned_cnt
    unused_mw = sum(1 for m in mw if not m["incidents"])

    return {
        "patterns": {
            "by_fingerprint": dict(sorted(by_fp.items())),
            "by_vendor": dict(sorted(by_vendor.items())),
            "by_cluster": dict(sorted(by_cluster.items())),
            "repeat_offender_sites": repeat_sites,
            "note": "Deterministic signature grouping over the 48h window; multi-week history is required for ML clustering (DBSCAN).",
        },
        "alert_lifecycle": {
            "min_down_intervals": cfg["min_down_intervals"],
            "firing_unplanned": unplanned_cnt,
            "firing_sleeping": len(sleeping),
            "suppressed_blips": len(blips),
            "suppressed_planned_maintenance": planned_cnt,
            "unused_maintenance_windows": unused_mw,
            "missing_separated_from_outages": missing,
            "noise_reduction_note": (
                f"{len(blips)} transient 1-{max(1, cfg['min_down_intervals'] - 1)}-interval down run(s) suppressed below "
                f"min_down_intervals={cfg['min_down_intervals']}; {planned_cnt} outage(s) classified as planned inside IST windows; "
                f"{missing} missing interval(s) separated from outages (R4)."
            ),
        },
    }


def build_site_topology(doc, site_id):
    """Co-located cell & cluster peer topology derived from canonical results."""
    site_cells = [c for c in doc.get("cells", []) if c["site_id"] == site_id]
    if not site_cells:
        return None
    cluster = site_cells[0]["cluster"]
    vendor = site_cells[0]["vendor"]
    q_map = {c["cell_id"]: c for c in (doc.get("quality", {}).get("cell_profiles", {}).get("cells") or [])}
    sleep_set = {s["cell_id"]: s for s in doc.get("sleeping", [])}
    site_inc = [i for i in doc.get("incidents", []) if i["site_id"] == site_id]
    site_mw = [m for m in doc.get("maintenance", []) if m["site_id"] == site_id]
    site_blips = [b for b in doc.get("blips", []) if b["site_id"] == site_id]

    peers_by_site = {}
    for c in doc.get("cells", []):
        if c["cluster"] == cluster and c["site_id"] != site_id:
            peers_by_site.setdefault(c["site_id"], {"site_id": c["site_id"], "vendor": c["vendor"], "cells": 0, "unplanned_incidents": 0, "planned_incidents": 0, "sleeping_cells": 0})
            peers_by_site[c["site_id"]]["cells"] += 1
    for i in doc.get("incidents", []):
        if i["cluster"] == cluster and i["site_id"] in peers_by_site:
            peers_by_site[i["site_id"]]["planned_incidents" if i["planned"] else "unplanned_incidents"] += 1
    for s in doc.get("sleeping", []):
        if s["cluster"] == cluster and s["site_id"] in peers_by_site:
            peers_by_site[s["site_id"]]["sleeping_cells"] += 1

    return {
        "site_id": site_id,
        "cluster": cluster,
        "vendor": vendor,
        "cells": [
            {
                "cell_id": c["cell_id"],
                "band_mhz": c["band_mhz"],
                "status": c["status"],
                "decommissioned_at": c["decommissioned_at"],
                "quality_score": q_map[c["cell_id"]]["quality_score"] if c["cell_id"] in q_map else None,
                "sleeping": c["cell_id"] in sleep_set,
                "incidents": [i["id"] for i in site_inc if c["cell_id"] in i["cells"]],
            }
            for c in sorted(site_cells, key=lambda x: x["cell_id"])
        ],
        "incidents": [
            {
                "id": i["id"], "severity": i.get("severity"), "fingerprint": i.get("fingerprint"),
                "planned": i["planned"], "start_ist": i["start_ist"], "end_ist": i["end_ist"],
                "duration_min": i["duration_min"], "cells": i["cells"],
                "sibling_context": (i.get("evidence_pack") or {}).get("sibling_context"),
            }
            for i in site_inc
        ],
        "maintenance": site_mw,
        "blips": site_blips,
        "cluster_peers": sorted(peers_by_site.values(), key=lambda x: (-x["unplanned_incidents"], -x["sleeping_cells"], x["site_id"])),
        "limitations": [
            "Radio neighbour adjacency lists and geographic coordinates are absent from cells.csv; topology reflects tower co-location (site_id) and cluster grouping only.",
        ],
    }


def build_status_matrix(cfg, cells_meta, cell_series, incidents, sleeping):
    n = cfg["num_intervals"]
    rows = {}
    for cid, m in cells_meta.items():
        st = bytearray(cell_series[cid]["status"]) if cid in cell_series else bytearray(b"." * n)
        if m["decommissioned_at"]:
            dv = int((datetime.fromisoformat(m["decommissioned_at"].replace("Z", "+00:00"))
                      - cfg["_start"]).total_seconds() // (cfg["interval_min"] * 60))
            for iv in range(max(0, dv), n):
                if st[iv] == ord("."):
                    st[iv] = ord("X")
        for iv in range(n):
            if st[iv] == ord("D"):
                st[iv] = ord("d")              # lone down blip (not an incident)
        rows[cid] = st
    for inc in incidents:
        code = ord("M") if inc["planned"] else ord("I")
        for r in inc["runs"]:
            for iv in range(r["start_iv"], r["end_iv"] + 1):
                rows[r["cell_id"]][iv] = code
    for s in sleeping:
        row = rows[s["cell_id"]]
        for iv in range(s["start_iv"], s["end_iv"] + 1):
            if row[iv] in (ord("U"), ord("p")):
                row[iv] = ord("S")
    return {cid: r.decode() for cid, r in rows.items()}
