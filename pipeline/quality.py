"""Per-cell Telemetry Quality Profiles & Multi-KPI robust MAD screening.

Implements the USP telemetry trust-to-impact layer:
  - Descriptive 0-100 quality score with transparent component penalties
  - Per-cell completeness, duplicate conflicts, KiB-scaled duplicates, resets, late rebuilds
  - Robust median / MAD screening across call drop rate (drop_calls / call_attempts)
"""
import math
import statistics
from datetime import datetime


DEFAULT_QUALITY_WEIGHTS = {
    "missing_penalty_max": 50.0,
    "conflict_penalty_each": 1.0,
    "conflict_penalty_max": 10.0,
    "restart_penalty_each": 3.0,
    "restart_penalty_max": 15.0,
    "empty_prb_penalty_max": 10.0,
    "late_replaced_penalty_each": 1.0,
    "late_replaced_penalty_max": 5.0,
}


def quality_weights(cfg):
    w = dict(DEFAULT_QUALITY_WEIGHTS)
    w.update(cfg.get("quality_weights") or {})
    return w


def expected_intervals_for_cell(cfg, meta):
    n = cfg["num_intervals"]
    if not meta.get("decommissioned_at"):
        return n
    dv = int((datetime.fromisoformat(meta["decommissioned_at"].replace("Z", "+00:00"))
              - cfg["_start"]).total_seconds() // (cfg["interval_min"] * 60))
    return max(0, min(n, dv))


def build_cell_quality_profiles(cfg, cells_meta, cell_series, scales):
    w = quality_weights(cfg)
    n = cfg["num_intervals"]
    profiles = []

    for cid, meta in cells_meta.items():
        s = cell_series.get(cid)
        expected = expected_intervals_for_cell(cfg, meta)
        if s is None:
            clean = 0
            restarts = 0
            integ = {}
            drops_tot = 0
            att_tot = 0
        else:
            avail = s["avail"]
            clean = sum(1 for iv in range(n) if avail[iv] >= 0)
            restarts = len(s["restarts"])
            integ = s.get("integrity") or {}
            drops_tot = sum(x for x in s.get("drops", ()) if x > 0)
            att_tot = sum(x for x in s.get("attempts", ()) if x > 0)

        missing = max(0, expected - clean)
        coverage = round(clean / expected, 4) if expected > 0 else 1.0
        dups = int(integ.get("duplicates", 0))
        conflicts = int(integ.get("dup_value_conflicts", 0))
        kib = int(integ.get("dup_kib_scaled", 0))
        empty_prb = int(integ.get("empty_prb", 0))
        late_filled = int(integ.get("late_filled", 0))
        late_replaced = int(integ.get("late_replaced", 0))
        late_ignored = int(integ.get("late_ignored", 0))

        miss_pen = round(min(w["missing_penalty_max"], (missing / expected) * 100.0) if expected > 0 else 0.0, 2)
        conf_pen = round(min(w["conflict_penalty_max"], conflicts * w["conflict_penalty_each"]), 2)
        rst_pen = round(min(w["restart_penalty_max"], restarts * w["restart_penalty_each"]), 2)
        prb_pen = round(min(w["empty_prb_penalty_max"], (empty_prb / clean) * 100.0) if clean > 0 else 0.0, 2)
        late_pen = round(min(w["late_replaced_penalty_max"], late_replaced * w["late_replaced_penalty_each"]), 2)

        score = round(max(0.0, min(100.0, 100.0 - (miss_pen + conf_pen + rst_pen + prb_pen + late_pen))), 2)

        flags = []
        if meta.get("decommissioned_at"):
            flags.append("decommissioned")
        if expected > 0 and coverage < 0.98:
            flags.append("low_coverage")
        if kib > 0:
            flags.append("kib_duplicate_seen")
        if conflicts > 0:
            flags.append("value_conflict_seen")
        if restarts > 0:
            flags.append("counter_reset")
        if empty_prb > 0:
            flags.append("empty_prb_seen")
        if late_filled + late_replaced > 0:
            flags.append("late_rebuilt")
        if scales.get(meta["vendor"], {}).get("scale", 1.0) != 1.0:
            flags.append("fraction_prb_vendor")

        limitations = []
        if missing > 0:
            limitations.append(f"{missing} missing interval(s) treated as unknown telemetry, not outages (R4).")
        if restarts > 0:
            limitations.append(f"{restarts} counter reset(s); hidden traffic inside an unobserved gap cannot be recovered.")
        if kib > 0:
            limitations.append(f"{kib} duplicate(s) carried KiB-scaled values rejected via R1.")
        if not limitations:
            limitations.append("Complete telemetry with no unresolved counter or duplicate anomalies.")

        profiles.append({
            "cell_id": cid,
            "site_id": meta["site_id"],
            "cluster": meta["cluster"],
            "vendor": meta["vendor"],
            "expected_intervals": expected,
            "clean_readings": clean,
            "missing_intervals": missing,
            "coverage_ratio": coverage,
            "duplicates": dups,
            "dup_value_conflicts": conflicts,
            "dup_kib_scaled": kib,
            "restarts": restarts,
            "empty_prb_count": empty_prb,
            "late_filled": late_filled,
            "late_replaced": late_replaced,
            "late_ignored": late_ignored,
            "call_attempts_total": att_tot,
            "drop_calls_total": drops_tot,
            "drop_rate_pct": round((drops_tot / att_tot) * 100.0, 3) if att_tot > 0 else None,
            "quality_score": score,
            "components": {
                "missing_penalty": miss_pen,
                "conflict_penalty": conf_pen,
                "restart_penalty": rst_pen,
                "empty_prb_penalty": prb_pen,
                "late_replaced_penalty": late_pen,
            },
            "flags": flags,
            "limitations": limitations,
        })

    profiles.sort(key=lambda x: (x["quality_score"], x["cell_id"]))
    scores = [p["quality_score"] for p in profiles]
    summary = {
        "total_cells": len(profiles),
        "mean_score": round(sum(scores) / len(scores), 2) if scores else 0.0,
        "min_score": min(scores) if scores else 0.0,
        "cells_below_95": sum(1 for p in profiles if p["quality_score"] < 95.0),
        "cells_with_kib_duplicates": sum(1 for p in profiles if p["dup_kib_scaled"] > 0),
        "cells_with_restarts": sum(1 for p in profiles if p["restarts"] > 0),
        "cells_late_rebuilt": sum(1 for p in profiles if (p["late_filled"] + p["late_replaced"]) > 0),
        "cells_low_coverage": sum(1 for p in profiles if "low_coverage" in p["flags"]),
        "note": "Descriptive telemetry integrity score (0-100); not a predictive probability of failure.",
    }
    return {"weights": w, "summary": summary, "cells": profiles}


def build_multi_kpi_screening(cfg, cells_meta, cell_series):
    """Robust median / MAD Z-score screening across cell call-drop rates."""
    eligible = []
    for cid, meta in cells_meta.items():
        s = cell_series.get(cid)
        if not s:
            continue
        att = sum(x for x in s.get("attempts", ()) if x > 0)
        drp = sum(x for x in s.get("drops", ()) if x > 0)
        if att >= 100:
            eligible.append((cid, meta, drp, att, (drp / att) * 100.0))

    if not eligible:
        return {
            "metric": "call_drop_rate_pct",
            "cells_evaluated": 0,
            "median_pct": None,
            "mad_pct": None,
            "z_threshold": 3.5,
            "flagged_cells": [],
            "note": "No cells met the minimum call_attempts >= 100 screening threshold.",
        }

    rates = [x[4] for x in eligible]
    med = statistics.median(rates)
    mad = statistics.median([abs(r - med) for r in rates])
    flagged = []
    for cid, meta, drp, att, rate in eligible:
        z = (0.6745 * (rate - med) / mad) if mad > 0 else 0.0
        if z >= 3.5:
            flagged.append({
                "cell_id": cid,
                "site_id": meta["site_id"],
                "vendor": meta["vendor"],
                "drop_rate_pct": round(rate, 3),
                "drop_calls": drp,
                "call_attempts": att,
                "mad_z": round(z, 2),
            })
    flagged.sort(key=lambda x: -x["mad_z"])
    return {
        "metric": "call_drop_rate_pct",
        "cells_evaluated": len(eligible),
        "median_pct": round(med, 3),
        "mad_pct": round(mad, 3),
        "z_threshold": 3.5,
        "flagged_cells": flagged,
        "note": (
            f"Evaluated {len(eligible)} active cells (call_attempts >= 100). "
            f"Median drop rate {med:.3f}% (MAD {mad:.3f}%). "
            + (f"{len(flagged)} cell(s) exceeded robust MAD Z >= 3.5."
               if flagged else "No cells exceeded robust MAD Z >= 3.5; call-drop behaviour is uniform across active cells.")
        ),
    }
