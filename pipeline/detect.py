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


def find_incidents(cfg, runs, cells_meta, maint, cell_series):
    n_min = cfg["min_down_intervals"]
    step = cfg["interval_min"]
    long_runs = [r for r in runs if r[2] - r[1] + 1 >= n_min]
    blips = [r for r in runs if r[2] - r[1] + 1 < n_min]

    by_site = defaultdict(list)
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
            for cid, s, e in g["runs"]:
                lost += baseline_volume(cfg, cell_series[cid], s, e)
            incidents.append({
                "site_id": site,
                "cluster": meta["cluster"],
                "vendor": meta["vendor"],
                "start_iv": g["s"], "end_iv": g["e"],
                "start_utc": iso(start), "end_utc": iso(end),
                "start_ist": ist(start), "end_ist": ist(end),
                "duration_min": (g["e"] - g["s"] + 1) * step,
                "cells": sorted({r[0] for r in g["runs"]}),
                "runs": [{"cell_id": c, "start_utc": iso(iv_to_utc(cfg, s)),
                          "end_utc": iso(iv_to_utc(cfg, e + 1)), "intervals": e - s + 1,
                          "start_iv": s, "end_iv": e}
                         for c, s, e in sorted(g["runs"], key=lambda r: (r[1], r[0]))],
                "whole_site": len({r[0] for r in g["runs"]}) >= 3,
                "night": night_of(cfg, start) or night_of(cfg, end - timedelta(minutes=step)),
                "planned": planned_by is not None,
                "ticket": planned_by["ticket"] if planned_by else None,
                "activity": planned_by["activity"] if planned_by else None,
                "est_traffic_lost_gb": round(lost / cfg["bytes_per_gb"], 2),
            })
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


def find_sleeping(cfg, cells_meta, cell_series, prb_scale):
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
            "prb_avg_pct": round(sum(prb_today) / len(prb_today), 2) if prb_today else None,
            "siblings": sib,
            "siblings_traffic_ratio": round(sib_today / sib_base, 2) if sib_base else None,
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
