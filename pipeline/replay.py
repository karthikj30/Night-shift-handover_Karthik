"""Controlled replay and synthetic fault-injection verification harness.

Implements PDF Section 18.1 #6 / 19.3 / 21.1:
  - Deterministic arrival-order & event-time replay
  - Injected duplicates (including KiB-scaled), late rows, resets, gaps, overlaps,
    partial maintenance windows, sleeping cells, and 0..1 fraction PRB
  - Computes traffic reconciliation error and event-level precision/recall/F1
"""
import argparse
import json
import os
import shutil
import tempfile
from datetime import datetime, timedelta, timezone

from . import run as pipeline_run
from .common import ROOT
from .detect import HANDOVER_REF


def _ts(iv, start_iso="2026-12-07T00:00:00Z"):
    t0 = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
    return (t0 + timedelta(minutes=5 * iv)).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _f1(pred_set, true_set):
    tp = len(pred_set & true_set)
    fp = len(pred_set - true_set)
    fn = len(true_set - pred_set)
    prec = tp / (tp + fp) if (tp + fp) else (1.0 if not fn else 0.0)
    rec = tp / (tp + fn) if (tp + fn) else (1.0 if not fp else 0.0)
    f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else (1.0 if (not fp and not fn) else 0.0)
    return round(prec, 4), round(rec, 4), round(f1, 4)


def _run_case(name, rows, cells_rows, maint_rows, num_intervals=48, workers=2, late_rows=None, cfg_over=None):
    d = tempfile.mkdtemp(prefix=f"ns_replay_{name}_")
    try:
        kpi_path = os.path.join(d, "kpi.csv")
        with open(kpi_path, "w") as f:
            f.write("ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n")
            f.write("\n".join(rows) + "\n")
        extra = []
        if late_rows:
            lp = os.path.join(d, "late.csv")
            with open(lp, "w") as f:
                f.write("ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n")
                f.write("\n".join(late_rows) + "\n")
            extra += ["--late", lp]
        cells_path = os.path.join(d, "cells.csv")
        with open(cells_path, "w") as f:
            f.write("cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n")
            f.write("\n".join(cells_rows) + "\n")
        maint_path = os.path.join(d, "maint.csv")
        with open(maint_path, "w") as f:
            f.write("ticket,site_id,activity,start_ist,end_ist\n")
            if maint_rows:
                f.write("\n".join(maint_rows) + "\n")
        with open(os.path.join(ROOT, "config.json")) as f:
            cfg = json.load(f)
        cfg["num_intervals"] = num_intervals
        if cfg_over:
            cfg.update(cfg_over)
        cfg_path = os.path.join(d, "config.json")
        with open(cfg_path, "w") as f:
            json.dump(cfg, f)
        return pipeline_run.main([
            "--input", kpi_path, "--cells", cells_path, "--maintenance", maint_path,
            "--config", cfg_path, "--out", d, "--workers", str(workers), "--batch", "4", "--quiet"
        ] + extra)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def _row(seq, iv, cid, dl, prb="25.0", rrc=10, drops=0, att=20, avail=300):
    return f"{seq},{_ts(iv)},{cid},{dl},{prb},{rrc},{drops},{att},{avail}"


def run_replay_suite(workers=2, scenarios=None):
    base_cells = [
        "AA1000-1,AA1000,CL-01,ALPHA,1800,active,",
        "AA1000-2,AA1000,CL-01,ALPHA,1800,active,",
        "AA1000-3,AA1000,CL-01,ALPHA,2300,active,",
        "CC2000-1,CC2000,CL-01,CHARLIE,700,active,",
        "CC2000-2,CC2000,CL-01,CHARLIE,1800,active,",
    ]
    all_scenarios = []

    # 1. Duplicate + KiB conflict resolution (R1)
    r1_rows = [
        _row(10, 0, "AA1000-1", 1_000_000_000),
        _row(99, 1, "AA1000-1", 5_096_000_000),
        _row(20, 1, "AA1000-1", 4_976_562),       # KiB-scaled older copy arriving later
        _row(30, 2, "AA1000-1", 7_096_000_000),
    ]
    d1 = _run_case("duplicate_kib_conflict", r1_rows, base_cells, [], workers=workers)
    exp_gb_1 = round(6_096_000_000 / 1e9, 2)
    act_gb_1 = d1["answers"]["A2_total_traffic_gb"]
    all_scenarios.append({
        "scenario_id": "duplicate_kib_conflict",
        "title": "R1 KiB-scaled duplicate arrives after higher ingest_seq",
        "expected": {"clean_readings": 3, "traffic_gb": exp_gb_1, "dup_kib_scaled": 1, "restarts": 0},
        "actual": {
            "clean_readings": d1["answers"]["A1_clean_readings"],
            "traffic_gb": act_gb_1,
            "dup_kib_scaled": d1["quality"]["stats"]["dup_kib_scaled"],
            "restarts": d1["quality"]["stats"]["restarts"],
        },
        "traffic_reconciliation_error_gb": round(abs(act_gb_1 - exp_gb_1), 4),
        "passed": (d1["answers"]["A1_clean_readings"] == 3 and act_gb_1 == exp_gb_1
                   and d1["quality"]["stats"]["dup_kib_scaled"] == 1 and d1["quality"]["stats"]["restarts"] == 0),
    })

    # 2. Late beyond watermark vs correction feed (R2 + Change Request)
    r2_rows = [
        _row(10, 0, "AA1000-1", 1_000_000_000),
        _row(11, 1, "AA1000-1", 2_000_000_000),
        _row(15, 5, "AA1000-1", 500_000_000),
    ] + [_row(100 + iv, iv, "AA1000-2", iv * 1000) for iv in range(6, 40)]
    r2_late = [
        _row(900, 2, "AA1000-1", 2_100_000_000, avail=300),
        _row(901, 3, "AA1000-1", 2_100_000_000, avail=0),
        _row(902, 4, "AA1000-1", 2_100_000_000, avail=0),
    ]
    d2 = _run_case("late_correction_feed", r2_rows, base_cells, [], workers=workers, late_rows=r2_late)
    inc_pred_2 = {(i["site_id"], i["start_iv"], i["end_iv"]) for i in d2["incidents"] if not i["planned"]}
    inc_true_2 = {("AA1000", 3, 4)}
    p2, rc2, f1_2 = _f1(inc_pred_2, inc_true_2)
    exp_gb_2 = round((1_000_000_000 + 100_000_000 + 500_000_000 + 39_000 - 6_000) / 1e9, 2)
    act_gb_2 = d2["answers"]["A2_total_traffic_gb"]
    all_scenarios.append({
        "scenario_id": "late_correction_feed",
        "title": "Late collector correction feed reveals hidden site outage",
        "expected": {"unplanned_incidents": 1, "late_filled": 3, "traffic_gb": exp_gb_2},
        "actual": {
            "unplanned_incidents": d2["answers"]["A3_unplanned_incidents"],
            "late_filled": d2["change_request"]["late_filled"],
            "traffic_gb": act_gb_2,
        },
        "incident_metrics": {"precision": p2, "recall": rc2, "f1": f1_2},
        "traffic_reconciliation_error_gb": round(abs(act_gb_2 - exp_gb_2), 4),
        "passed": (f1_2 == 1.0 and d2["change_request"]["late_filled"] == 3 and act_gb_2 == exp_gb_2),
    })

    # 3. Counter reset + gap + 1-interval blip (R3, R4, R5)
    r3_rows = [
        _row(1, 0, "AA1000-1", 10_000_000_000, avail=300),
        _row(2, 1, "AA1000-1", 13_000_000_000, avail=300),
        _row(3, 2, "AA1000-1", 2_000_000_000, avail=0),    # 1-interval down blip + restart
        _row(4, 4, "AA1000-1", 2_500_000_000, avail=0),    # missing iv 3 splits down run
    ]
    d3 = _run_case("counter_reset_and_gap", r3_rows, base_cells, [], workers=workers)
    all_scenarios.append({
        "scenario_id": "counter_reset_and_gap",
        "title": "R3/R4/R5 counter restart across gap with non-incident single-interval blips",
        "expected": {"traffic_gb": 5.5, "unplanned_incidents": 0, "down_blips": 2, "restarts": 1},
        "actual": {
            "traffic_gb": d3["answers"]["A2_total_traffic_gb"],
            "unplanned_incidents": d3["answers"]["A3_unplanned_incidents"],
            "down_blips": d3["summary"]["down_blips"],
            "restarts": d3["quality"]["stats"]["restarts"],
        },
        "traffic_reconciliation_error_gb": round(abs(d3["answers"]["A2_total_traffic_gb"] - 5.5), 4),
        "passed": (d3["answers"]["A2_total_traffic_gb"] == 5.5 and d3["answers"]["A3_unplanned_incidents"] == 0
                   and d3["summary"]["down_blips"] == 2 and d3["quality"]["stats"]["restarts"] == 1),
    })

    # 4. Overlapping site runs + partial vs full IST maintenance window (R5, R6)
    r4_rows = []
    seq = 1
    for iv in range(16):
        r4_rows.append(_row(seq, iv, "AA1000-1", iv * 1000, avail=0 if 2 <= iv <= 5 else 300)); seq += 1
        r4_rows.append(_row(seq, iv, "AA1000-2", iv * 1000, avail=0 if 4 <= iv <= 7 else 300)); seq += 1
        r4_rows.append(_row(seq, iv, "CC2000-1", iv * 1000, avail=0 if 10 <= iv <= 13 else 300)); seq += 1
    maint4 = [
        "CHG-100,AA1000,Planned work,2026-12-07 05:30,2026-12-07 06:20",  # 00:00-00:50 UTC covers iv 2..7
        "CHG-200,CC2000,Partial overrun,2026-12-07 05:30,2026-12-07 06:35",  # 00:00-01:05 UTC; iv 13 ends 01:10 -> unplanned
    ]
    d4 = _run_case("site_overlap_partial_maint", r4_rows, base_cells, maint4, workers=workers)
    un_pred_4 = {(i["site_id"], i["start_iv"], i["end_iv"]) for i in d4["incidents"] if not i["planned"]}
    pl_pred_4 = {(i["site_id"], i["start_iv"], i["end_iv"]) for i in d4["incidents"] if i["planned"]}
    p4, rc4, f1_4 = _f1(un_pred_4, {("CC2000", 10, 13)})
    all_scenarios.append({
        "scenario_id": "site_overlap_partial_maint",
        "title": "R5 site-level transitive overlap + R6 strict IST maintenance boundary",
        "expected": {"planned_incidents": 1, "unplanned_incidents": 1, "merged_span": [2, 7]},
        "actual": {
            "planned_incidents": len(pl_pred_4),
            "unplanned_incidents": len(un_pred_4),
            "merged_span": [list(pl_pred_4)[0][1], list(pl_pred_4)[0][2]] if pl_pred_4 else None,
        },
        "incident_metrics": {"precision": p4, "recall": rc4, "f1": f1_4},
        "traffic_reconciliation_error_gb": 0.0,
        "passed": (f1_4 == 1.0 and pl_pred_4 == {("AA1000", 2, 7)}),
    })

    # 5. Sleeping cell on Day 2 vs always-quiet control cell (48 hours = 576 intervals)
    r5_rows = []
    seq = 1
    dl_sleep = 0
    dl_sib = 0
    for iv in range(576):
        slot = iv % 288
        day = iv // 288
        # Busy daytime window slots 120..140 (10:00-11:40 UTC)
        busy_slot = 120 <= slot <= 140
        # AA1000-1 sleeps on day 1 slots 122..131 (10 intervals)
        if day == 1 and 122 <= slot <= 131:
            r5_rows.append(_row(seq, iv, "AA1000-1", dl_sleep, prb="0.5", rrc=0, drops=0, att=0, avail=300)); seq += 1
        else:
            if busy_slot:
                dl_sleep += 100_000_000
                r5_rows.append(_row(seq, iv, "AA1000-1", dl_sleep, prb="45.0", rrc=25, drops=0, att=40, avail=300)); seq += 1
            else:
                dl_sleep += 1_000_000
                r5_rows.append(_row(seq, iv, "AA1000-1", dl_sleep, prb="5.0", rrc=1, drops=0, att=2, avail=300)); seq += 1
        # AA1000-2: healthy sibling
        dl_sib += 100_000_000 if busy_slot else 1_000_000
        r5_rows.append(_row(seq, iv, "AA1000-2", dl_sib, prb="45.0" if busy_slot else "5.0", rrc=25 if busy_slot else 1, avail=300)); seq += 1
        # AA1000-3: always quiet on BOTH days -> must NOT be flagged
        r5_rows.append(_row(seq, iv, "AA1000-3", 500_000, prb="1.0", rrc=0, drops=0, att=0, avail=300)); seq += 1
    d5 = _run_case("sleeping_cell_vs_quiet_cell", r5_rows, base_cells[:3], [], num_intervals=576, workers=workers)
    slp_pred = {s["cell_id"] for s in d5["sleeping"]}
    sp, sr, sf1 = _f1(slp_pred, {"AA1000-1"})
    all_scenarios.append({
        "scenario_id": "sleeping_cell_vs_quiet_cell",
        "title": "Sleeping cell detected on Day 2 while always-quiet control cell is ignored",
        "expected": {"sleeping_cells": ["AA1000-1"]},
        "actual": {"sleeping_cells": sorted(slp_pred)},
        "sleeping_metrics": {"precision": sp, "recall": sr, "f1": sf1},
        "traffic_reconciliation_error_gb": 0.0,
        "passed": (sf1 == 1.0 and slp_pred == {"AA1000-1"}),
    })

    # 6. CHARLIE 0..1 fraction PRB auto-scaling + empty PRB omission (R7)
    r6_rows = [
        _row(1, 0, "AA1000-1", 1000, prb="40.0"),
        _row(2, 0, "AA1000-2", 1000, prb=""),
        _row(3, 0, "CC2000-1", 1000, prb="0.6"),
    ]
    d6 = _run_case("charlie_fraction_prb", r6_rows, base_cells, [], workers=workers)
    all_scenarios.append({
        "scenario_id": "charlie_fraction_prb",
        "title": "R7 0-1 fraction PRB vendor rescaled x100 and empty PRB skipped",
        "expected": {"mean_prb_pct": 50.0},
        "actual": {"mean_prb_pct": d6["answers"]["A4_mean_prb_pct"]},
        "traffic_reconciliation_error_gb": 0.0,
        "passed": d6["answers"]["A4_mean_prb_pct"] == 50.0,
    })

    if scenarios:
        want = set(scenarios)
        all_scenarios = [s for s in all_scenarios if s["scenario_id"] in want]

    passed_count = sum(1 for s in all_scenarios if s["passed"])
    return {
        "handover_ref": HANDOVER_REF,
        "workers": workers,
        "scenarios_total": len(all_scenarios),
        "scenarios_passed": passed_count,
        "all_passed": passed_count == len(all_scenarios),
        "scenarios": all_scenarios,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    report = run_replay_suite(workers=args.workers)
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(f"handover_ref {report['handover_ref']} | replay verification: {report['scenarios_passed']}/{report['scenarios_total']} passed")
        for s in report["scenarios"]:
            mark = "PASS" if s["passed"] else "FAIL"
            print(f"  [{mark}] {s['scenario_id']}: {s['title']}")
    if not report["all_passed"]:
        raise SystemExit(1)
    return report


if __name__ == "__main__":
    main()
