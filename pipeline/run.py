"""Night-shift pipeline: stream kpi_5min.csv through N worker processes.

    python -m pipeline.run --workers 4

The reader never holds the file. It reads one line at a time (as if the
collector were still sending them), looks only at the timestamp and the
cell id, and forwards the raw line to the worker that owns the cell's site.
With every batch it sends a watermark: the newest interval seen minus the
2 hour lateness promise (R2). Workers finalise intervals behind the
watermark, so memory stays bounded at ~2 hours of rows.
"""
import argparse
import json
import multiprocessing as mp
import os
import sys
import time
import zlib
from datetime import datetime, timezone

from .common import ROOT, IntervalIndex, iso, iv_to_utc, load_cells, load_config, load_maintenance, site_of
from .detect import (HANDOVER_REF, night_of, build_impact_summary, build_incident_patterns_and_lifecycle,
                     build_status_matrix, find_incidents, find_sleeping, merge_worker_results, prb_scales)
from .quality import build_cell_quality_profiles, build_multi_kpi_screening
from .worker import worker_main


def stream(path, cfg, cells, workers, batch_size, rate, progress_path=None, late_paths=()):
    vendors = {c: m["vendor"] for c, m in cells.items()}
    to_iv = IntervalIndex(cfg)
    late_iv = cfg["late_tolerance_min"] // cfg["interval_min"]

    with open(path, newline="") as f:
        header = f.readline().rstrip("\r\n").split(",")
        cols = {name: i for i, name in enumerate(header)}
        need = ["ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util", "rrc_conn", "avail_sec"]
        missing = [c for c in need if c not in cols]
        if missing:
            raise SystemExit(f"input is missing columns: {missing}")
        c_ts, c_cell = cols["ts"], cols["cell_id"]
        split_at = max(c_ts, c_cell) + 1

        inqs = [mp.Queue(maxsize=64) for _ in range(workers)]
        outq = mp.Queue()
        procs = [mp.Process(target=worker_main, args=(w, cfg, cols, vendors, inqs[w], outq), daemon=True)
                 for w in range(workers)]
        for p in procs:
            p.start()

        route = {}
        batches = [[] for _ in range(workers)]
        max_iv = -1
        rows = 0
        too_late = 0
        t0 = time.perf_counter()
        last_prog = t0
        for line in f:
            if not line.strip():
                continue
            p = line.split(",", split_at)
            ts, cid = p[c_ts], p[c_cell]
            site = cid[: cid.rfind("-")]
            w = route.get(site)
            if w is None:
                w = route[site] = zlib.crc32(site.encode()) % workers
            rows += 1
            if len(ts) == 20:
                try:
                    iv = to_iv(ts)
                except ValueError:
                    iv = None
                if iv is not None:
                    if iv < max_iv - late_iv:   # R2: later than promised -> drop, exact per row
                        too_late += 1
                        continue
                    if iv > max_iv:
                        max_iv = iv
            b = batches[w]
            b.append(line)
            if len(b) >= batch_size:
                inqs[w].put((max_iv - late_iv, b))
                batches[w] = []
            if rate and rows % 100 == 0:
                target = t0 + rows / rate
                now = time.perf_counter()
                if target > now:
                    time.sleep(target - now)
            if progress_path and rows % 5000 == 0:
                now = time.perf_counter()
                if now - last_prog > 0.5:
                    last_prog = now
                    _progress(progress_path, rows, now - t0, max_iv, cfg, False)
        for w in range(workers):
            if batches[w]:
                inqs[w].put((max_iv - late_iv, batches[w]))
        # Change request 1: the offline collector's held rows. They are more than 2 h late, so
        # they cannot ride the normal feed (R2 would drop them); they go to the same workers as a
        # correction feed, still one line at a time, and R1 decides against what is already kept.
        late_rows = 0
        for lp in late_paths:
            with open(lp, newline="") as lf:
                lhead = lf.readline().rstrip("\r\n").split(",")
                if [c for c in need if c not in lhead]:
                    raise SystemExit(f"{lp} is missing columns: {[c for c in need if c not in lhead]}")
                order = None if lhead == header else [lhead.index(c) if c in lhead else None for c in header]
                lc_cell = lhead.index("cell_id")
                lb = [[] for _ in range(workers)]
                for line in lf:
                    if not line.strip():
                        continue
                    p = line.rstrip("\r\n").split(",")
                    cid = p[lc_cell]
                    site = cid[: cid.rfind("-")]
                    w = route.get(site)
                    if w is None:
                        w = route[site] = zlib.crc32(site.encode()) % workers
                    if order is not None:
                        line = ",".join("" if i is None else p[i] for i in order) + "\n"
                    lb[w].append(line)
                    late_rows += 1
                    if len(lb[w]) >= batch_size:
                        inqs[w].put(("late", lb[w]))
                        lb[w] = []
                for w in range(workers):
                    if lb[w]:
                        inqs[w].put(("late", lb[w]))
        rows += late_rows
        for w in range(workers):
            inqs[w].put(None)
        results = [outq.get() for _ in range(workers)]
        for p in procs:
            p.join()
        elapsed = time.perf_counter() - t0
    if progress_path:
        _progress(progress_path, rows, elapsed, max_iv, cfg, True)
    results[0]["stats"]["too_late"] += too_late
    return results, rows, elapsed


def _progress(path, rows, secs, max_iv, cfg, done):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"handover_ref": HANDOVER_REF, "rows": rows, "seconds": round(secs, 2),
                   "rows_per_sec": round(rows / secs) if secs else None,
                   "feed_time_utc": iso(iv_to_utc(cfg, max(0, max_iv))), "done": done}, f)
    os.replace(tmp, path)


def run(args):
    cfg = load_config(args.config)
    cells = load_cells(args.cells)
    maint = load_maintenance(args.maintenance, cfg)
    out_dir = args.out
    os.makedirs(out_dir, exist_ok=True)

    for kv in args.set or []:
        key, _, val = kv.partition("=")
        try:
            val = json.loads(val)
        except ValueError:
            pass
        tgt = cfg
        *path, last = key.split(".")
        for k in path:
            tgt = tgt[k]
        if last not in tgt:
            raise SystemExit(f"--set {key}: no such config key")
        tgt[last] = val
    late_paths = args.late or []
    results, rows, elapsed = stream(args.input, cfg, cells, args.workers, args.batch, args.rate,
                                    os.path.join(out_dir, "progress.json"), late_paths)
    stats, runs, series, vol_iv, prb_sum_iv, prb_cnt_iv, prb_tot = merge_worker_results(results)
    t1 = time.perf_counter()

    scales = prb_scales(cfg, prb_tot)
    gb = cfg["bytes_per_gb"]
    total_bytes = sum(sum(a) for a in vol_iv.values())
    prb_sum = sum(prb_tot[v][0] * scales[v]["scale"] for v in prb_tot)
    prb_cnt = sum(prb_tot[v][1] for v in prb_tot)
    prb_mean_raw = sum(prb_tot[v][0] for v in prb_tot) / prb_cnt if prb_cnt else None

    quality_cells = build_cell_quality_profiles(cfg, cells, series, scales)
    quality_by_cell = {c["cell_id"]: c for c in quality_cells["cells"]}
    multi_kpi = build_multi_kpi_screening(cfg, cells, series)
    incidents, mw, blips = find_incidents(cfg, runs, cells, maint, series, scales, quality_by_cell)
    sleeping, near = find_sleeping(cfg, cells, series, scales, quality_by_cell)
    matrix = build_status_matrix(cfg, cells, series, incidents, sleeping)
    impact = build_impact_summary(cfg, incidents, sleeping, quality_cells)
    t2 = time.perf_counter()

    n = cfg["num_intervals"]
    expected = 0
    for cid, m in cells.items():
        if m["decommissioned_at"]:
            dv = int((datetime.fromisoformat(m["decommissioned_at"].replace("Z", "+00:00")) - cfg["_start"])
                     .total_seconds() // (cfg["interval_min"] * 60))
            expected += max(0, min(n, dv))
        else:
            expected += n
    missing = expected - stats["clean"]
    lifecycle_patterns = build_incident_patterns_and_lifecycle(cfg, cells, incidents, blips, mw, sleeping, missing)

    unplanned = [i for i in incidents if not i["planned"]]
    cover = {}                                  # night label -> intervals of it inside the feed
    for iv in range(n):
        lbl = night_of(cfg, iv_to_utc(cfg, iv))
        if lbl:
            cover[lbl] = cover.get(lbl, 0) + 1
    night_len = ((cfg.get("night_end_hour_local", 6) - cfg.get("night_start_hour_local", 18)) % 24) * 60 // cfg["interval_min"]
    nights = [k for k, v in cover.items() if v * 2 >= night_len]   # ignore slivers of a night
    cell_order = sorted(cells, key=lambda c: (cells[c]["cluster"], cells[c]["site_id"], c))
    vendors = sorted(vol_iv)
    findings = [
        {"severity": "dictionary",
         "title": "PRB is not 0-100 for every vendor",
         "detail": "R7 says prb_util is a percentage from 0 to 100. " + "; ".join(
             f"{v}: max {s['max_raw']:.4g}, read as {s['reported_as']}" for v, s in sorted(scales.items()))
         + ". The data wins: those readings are multiplied by 100 before averaging. "
           f"Unscaled mean would be {prb_mean_raw:.2f}%, scaled mean is {prb_sum / prb_cnt:.2f}%."},
        {"severity": "data",
         "title": "Duplicate rows can carry a counter in the wrong unit",
         "detail": f"{stats['duplicates']} duplicate readings. In {stats['dup_value_conflicts']} of them the copies "
                   f"disagree on dl_bytes_total, and in {stats['dup_kib_scaled']} the losing copy is ~1/1024 of the winner "
                   "(KiB instead of bytes). R1 (highest ingest_seq wins) always keeps the byte value here, "
                   "so traffic is not affected, but taking the first copy instead would create fake counter restarts."},
        {"severity": "data",
         "title": "Late rows in the main feed stay within the 2 hour promise",
         "detail": f"{stats['too_late']} rows arrived after their interval was closed (more than "
                   f"{cfg['late_tolerance_min']} min behind the newest row). The pipeline holds at most "
                   f"{stats['max_open_intervals']} open intervals / {stats['max_buffered_rows']} rows in memory."},
        {"severity": "data",
         "title": "Missing readings",
         "detail": f"{missing} expected readings never arrived (grey on the map). They are not counted as down (R4); "
                   "traffic across the gap is still counted because the counter keeps running."},
        {"severity": "data",
         "title": "Counter restarts",
         "detail": f"{stats['restarts']} readings were lower than the previous one; each counted as the reading itself (R3). "
                   "Most follow an outage, a few happen with no outage (software restarts)."},
        {"severity": "data",
         "title": "Maintenance times are IST",
         "detail": "Windows are given in IST (UTC+5:30) while the feed is UTC. Every planned outage in the feed "
                   "sits inside its window only after the 5:30 shift, which confirms the column name."},
        {"severity": "data",
         "title": "Decommissioned cells go silent",
         "detail": "The 5 decommissioned cells send nothing after their decommission time; that silence is shown as "
                   "'decommissioned' rather than missing and never raised as an outage."},
    ]

    if stats["late_rows"]:
        findings.insert(0, {"severity": "change", "title": "Change request: late collector rows accepted",
                            "detail": f"{stats['late_rows']} rows held by an offline collector arrived after their intervals were closed. "
                                      f"They bypass R2 and are merged with R1: {stats['late_filled']} filled gaps, "
                                      f"{stats['late_replaced']} replaced a kept reading, {stats['late_ignored']} lost to a higher "
                                      f"ingest_seq. {stats['late_cells']} cell(s) were rebuilt from their corrected readings."})
    doc = {
        "handover_ref": HANDOVER_REF,
        "generated_at": iso(datetime.now(timezone.utc)),
        "window": {"start_utc": iso(iv_to_utc(cfg, 0)), "end_utc": iso(iv_to_utc(cfg, n)),
                   "intervals": n, "interval_min": cfg["interval_min"]},
        "answers": {
            "A1_clean_readings": stats["clean"],
            "A2_total_traffic_gb": round(total_bytes / gb, 2),
            "A3_unplanned_incidents": len(unplanned),
            "A4_mean_prb_pct": round(prb_sum / prb_cnt, 2),
            "A5_sleeping_cells": ",".join(sorted(s["cell_id"] for s in sleeping)),
        },
        "summary": {
            "incidents_total": len(incidents), "incidents_planned": len(incidents) - len(unplanned),
            "incidents_unplanned": len(unplanned), "down_blips": len(blips),
            "cells": len(cells), "sites": len({m["site_id"] for m in cells.values()}),
            "traffic_by_vendor_gb": {v: round(sum(vol_iv[v]) / gb, 2) for v in vendors},
            "prb_mean_by_vendor_pct": {v: round(prb_tot[v][0] * scales[v]["scale"] / prb_tot[v][1], 2)
                                       for v in vendors if prb_tot[v][1]},
            "prb_mean_unscaled_pct": round(prb_mean_raw, 2) if prb_mean_raw is not None else None,
            "missing_readings": missing,
            "nights": nights,
            "last_night": nights[-1] if nights else None,
        },
        "perf": {"workers": args.workers, "rows": rows, "ingest_seconds": round(elapsed, 3),
                 "rows_per_sec": round(rows / elapsed), "detect_seconds": round(t2 - t1, 3),
                 "batch_size": args.batch},
        "quality": {"stats": stats, "prb_scales": scales, "findings": findings,
                    "cell_profiles": quality_cells, "multi_kpi": multi_kpi},
        "impact": impact,
        "incident_patterns": lifecycle_patterns["patterns"],
        "alert_lifecycle": lifecycle_patterns["alert_lifecycle"],
        "config": {k: v for k, v in cfg.items() if not k.startswith("_")},
        "change_request": {"late_files": [os.path.basename(p) for p in late_paths],
                           "overrides": args.set or [],
                           "late_rows": stats["late_rows"], "late_filled": stats["late_filled"],
                           "late_replaced": stats["late_replaced"], "late_ignored": stats["late_ignored"],
                           "late_cells": stats["late_cells"], "late_into_open_intervals": stats["late_open"]} if (late_paths or args.set) else None,
        "incidents": incidents,
        "maintenance": mw,
        "blips": blips,
        "sleeping": sleeping,
        "sleeping_near_misses": near,
        "cells": [cells[c] for c in cell_order],
        "timeline": {"cells": cell_order, "rows": [matrix[c] for c in cell_order]},
        "traffic_gb_per_interval": {v: [round(x / gb, 4) for x in vol_iv[v]] for v in vendors},
        "prb_pct_per_interval": {v: [round(prb_sum_iv[v][i] * scales[v]["scale"] / prb_cnt_iv[v][i], 2)
                                     if prb_cnt_iv[v][i] else None for i in range(n)] for v in vendors},
    }
    with open(os.path.join(out_dir, "results.json"), "w") as f:
        json.dump(doc, f, separators=(",", ":"))
    cell_doc = {"handover_ref": HANDOVER_REF, "cells": {
        c: {"vol_mb": [round(x / 1e6, 2) for x in s["vol"]], "rrc": s["rrc"], "avail": s["avail"],
            "prb": [None if x != x else round(x * scales[cells[c]["vendor"]]["scale"], 2) for x in s["prb"]],
            "drops": s.get("drops", []), "attempts": s.get("attempts", []),
            "restarts": s["restarts"], "quality": quality_by_cell.get(c)} for c, s in series.items()}}
    with open(os.path.join(out_dir, "cell_series.json"), "w") as f:
        json.dump(cell_doc, f, separators=(",", ":"))
    return doc


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    d = os.path.join(ROOT, "data")
    ap.add_argument("--input", default=os.path.join(d, "kpi_5min.csv"))
    ap.add_argument("--cells", default=os.path.join(d, "cells.csv"))
    ap.add_argument("--maintenance", default=os.path.join(d, "maintenance.csv"))
    ap.add_argument("--config", default=os.path.join(ROOT, "config.json"))
    ap.add_argument("--out", default=os.path.join(ROOT, "out"))
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--batch", type=int, default=2000, help="lines per message to a worker")
    ap.add_argument("--rate", type=float, default=0, help="throttle to N rows/s to replay as a live feed")
    ap.add_argument("--late", action="append", metavar="CSV",
                    help="correction feed of rows held by an offline collector (bypasses R2, R1 still applies); repeatable")
    ap.add_argument("--set", action="append", metavar="KEY=VALUE",
                    help="override a config.json value for this run, e.g. min_down_intervals=3 or sleeping.min_run_intervals=8")
    ap.add_argument("--change-request", action="store_true",
                    help="apply the change request: --late data/kpi_late.csv --set min_down_intervals=3 --out out/change")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args(argv)
    if args.change_request:
        args.late = (args.late or []) + [os.path.join(d, "kpi_late.csv")]
        args.set = (args.set or []) + ["min_down_intervals=3"]
        if args.out == os.path.join(ROOT, "out"):
            args.out = os.path.join(ROOT, "out", "change")
    if args.workers < 1:
        ap.error("--workers must be >= 1")
    doc = run(args)
    if not args.quiet:
        p = doc["perf"]
        print(f"handover_ref {doc['handover_ref']}")
        print(f"{p['rows']} rows in {p['ingest_seconds']}s with {p['workers']} workers "
              f"= {p['rows_per_sec']} rows/s (detection {p['detect_seconds']}s)")
        for k, v in doc["answers"].items():
            print(f"  {k}: {v}")
        print(f"results -> {os.path.join(args.out, 'results.json')}")
    return doc


if __name__ == "__main__":
    main()
