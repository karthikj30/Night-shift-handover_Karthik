"""Independent cross-check: recompute the answers the slow, obvious way with pandas
(whole file in memory - exactly what the pipeline must NOT do) and compare
with the pipeline's output.

    pip install pandas
    python tools/verify_pandas.py                    # A1-A4  vs out/results.json
    python tools/verify_pandas.py --change-request   # A6/A7  vs out/change/results.json
                                                     # (kpi_late.csv added, 3 down intervals)"""
import json
import os
import sys

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
D = os.path.join(ROOT, "data")
CR = "--change-request" in sys.argv
MIN_RUN = 3 if CR else 2
df = pd.read_csv(os.path.join(D, "kpi_5min.csv"))
if CR:   # the collector's held rows: more than 2 h late, accepted by the change request; R1 still applies
    df = pd.concat([df, pd.read_csv(os.path.join(D, "kpi_late.csv"))], ignore_index=True)
cells = pd.read_csv(os.path.join(D, "cells.csv"))
mw = pd.read_csv(os.path.join(D, "maintenance.csv"))

cl = df.sort_values("ingest_seq").drop_duplicates(["cell_id", "ts"], keep="last")          # R1
cl = cl.merge(cells[["cell_id", "site_id", "vendor"]], on="cell_id")
cl["t"] = pd.to_datetime(cl.ts)
cl = cl.sort_values(["cell_id", "t"])
prev = cl.groupby("cell_id").dl_bytes_total.shift()
cl["vol"] = (cl.dl_bytes_total - prev).where(cl.dl_bytes_total >= prev, cl.dl_bytes_total).where(prev.notna(), 0)  # R3
frac = cl.groupby("vendor").prb_util.transform("max") <= 1.0
prb = cl.prb_util.where(~frac, cl.prb_util * 100)                                          # R7

# R4/R5/R6
cl["iv"] = ((cl.t - pd.Timestamp("2026-12-07T00:00:00Z")).dt.total_seconds() // 300).astype(int)
runs = []
for cid, g in cl[cl.avail_sec == 0].groupby("cell_id"):
    ivs = sorted(g.iv)
    s = p = ivs[0]
    for v in ivs[1:] + [None]:
        if v == p + 1:
            p = v
            continue
        if p - s + 1 >= MIN_RUN:
            runs.append((cid.rsplit("-", 1)[0], s, p))
        if v is not None:
            s = p = v
mw["s"] = pd.to_datetime(mw.start_ist).dt.tz_localize("Asia/Kolkata").dt.tz_convert("UTC")
mw["e"] = pd.to_datetime(mw.end_ist).dt.tz_localize("Asia/Kolkata").dt.tz_convert("UTC")
inc = []
for site, s, e in sorted(runs):
    if inc and inc[-1][0] == site and s <= inc[-1][2]:
        inc[-1][2] = max(inc[-1][2], e)
    else:
        inc.append([site, s, e])
t0 = pd.Timestamp("2026-12-07T00:00:00Z")
unplanned = 0
for site, s, e in inc:
    st, en = t0 + pd.Timedelta(minutes=5 * s), t0 + pd.Timedelta(minutes=5 * (e + 1))
    w = mw[(mw.site_id == site) & (mw.s <= st) & (mw.e >= en)]
    unplanned += w.empty

mine = {"A1_clean_readings": len(cl), "A2_total_traffic_gb": round(cl.vol.sum() / 1e9, 2),
        "A3_unplanned_incidents": int(unplanned), "A4_mean_prb_pct": round(prb.mean(), 2)}
if CR:
    mine = {"A6_total_traffic_gb": mine["A2_total_traffic_gb"], "A7_unplanned_incidents": mine["A3_unplanned_incidents"],
            "A1_clean_readings": mine["A1_clean_readings"], "A4_mean_prb_pct": mine["A4_mean_prb_pct"]}
with open(os.path.join(ROOT, "out", "change" if CR else "", "results.json")) as f:
    theirs = json.load(f)["answers"]
if CR:
    theirs = dict(theirs, A6_total_traffic_gb=theirs["A2_total_traffic_gb"], A7_unplanned_incidents=theirs["A3_unplanned_incidents"])
ok = True
for k, v in mine.items():
    same = theirs[k] == v
    ok &= same
    print(f"{k:26} pandas={v!s:>12}  pipeline={theirs[k]!s:>12}  {'OK' if same else 'MISMATCH'}")
sys.exit(0 if ok else 1)
