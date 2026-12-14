"""Worker process: owns every cell of the sites routed to it.

Each worker receives batches of raw CSV lines plus a watermark from the
reader. It keeps only the *open* intervals (the last ~2 hours, see R2) in
memory. When the watermark passes an interval, no more rows can arrive for
it, so the worker finalises it:

  R1  keep the reading with the highest ingest_seq
  R3  volume = counter delta (restart -> the reading itself, first -> 0)
  R4  down only when avail_sec <= threshold (0); a missing row is not down
  R5  build runs of consecutive down intervals per cell
  R7  PRB sums per vendor (empty values skipped); scaling decided at the end

What it keeps after finalising is a compact per-cell timeline (status byte,
volume, rrc, avail, prb per interval, plus the winning ingest_seq and counter
reading) - never the raw rows.

Change request 1 (late collector): rows that arrive after their interval was
closed can be sent as a *correction feed* ("late" messages). They bypass R2,
are merged with R1 against the reading already kept (highest ingest_seq still
wins), and every cell they touch is rebuilt from its kept readings at the end:
R3 deltas, R4 status, R5 runs and the R7 sums all follow the corrected series.
"""
import math
from array import array

from .common import IntervalIndex, site_of

UP, PARTIAL, DOWN, MISSING = ord("U"), ord("p"), ord("D"), ord(".")


class CellState:
    __slots__ = ("vendor", "last_counter", "last_iv", "run_start", "run_end",
                 "status", "vol", "rrc", "avail", "prb", "restarts", "seq", "dl")

    def __init__(self, vendor, n):
        self.vendor = vendor
        self.last_counter = None
        self.last_iv = -1
        self.run_start = None
        self.run_end = None
        self.status = bytearray(b"." * n)
        self.vol = array("d", bytes(8 * n))
        self.rrc = array("i", [-1]) * n
        self.avail = array("i", [-1]) * n
        self.prb = array("d", [math.nan]) * n
        self.restarts = []
        self.seq = array("q", [-1]) * n     # winning ingest_seq per interval (-1 = no reading)
        self.dl = array("q", [0]) * n       # winning counter reading per interval


def worker_main(wid, cfg, cols, vendors, inq, outq):
    n = cfg["num_intervals"]
    full_avail = cfg["interval_min"] * 60
    down_at = cfg["down_when_avail_sec_at_most"]
    breaks = cfg["missing_row_breaks_run"]
    to_iv = IntervalIndex(cfg)

    c_seq, c_ts, c_cell = cols["ingest_seq"], cols["ts"], cols["cell_id"]
    c_dl, c_prb, c_rrc = cols["dl_bytes_total"], cols["prb_util"], cols["rrc_conn"]
    c_avail = cols["avail_sec"]

    open_ = {}            # iv -> {cell_id: row}
    closed_upto = 0       # every iv < closed_upto is final
    cells = {}
    runs = []             # (cell_id, start_iv, end_iv)
    st = dict(rows_in=0, too_late=0, out_of_range=0, unknown_cell=0, bad_rows=0,
              duplicates=0, dup_value_conflicts=0, dup_kib_scaled=0,
              clean=0, restarts=0, max_open_intervals=0, max_buffered_rows=0,
              late_rows=0, late_filled=0, late_replaced=0, late_ignored=0, late_open=0, late_cells=0)
    pending = {}          # cid -> {iv: row}   correction-feed rows for closed intervals
    # network aggregates, per vendor
    vend_names = sorted(set(vendors.values()))
    vol_iv = {v: array("d", bytes(8 * n)) for v in vend_names}
    prb_sum_iv = {v: array("d", bytes(8 * n)) for v in vend_names}
    prb_cnt_iv = {v: array("i", bytes(4 * n)) for v in vend_names}
    prb_tot = {v: [0.0, 0, 0.0] for v in vend_names}    # sum, count, max
    buffered = 0

    def cell_state(cid):
        cs = cells.get(cid)
        if cs is None:
            cs = cells[cid] = CellState(vendors[cid], n)
        return cs

    def close_run(cid, cs):
        if cs.run_start is not None:
            runs.append((cid, cs.run_start, cs.run_end))
            cs.run_start = cs.run_end = None

    def apply_row(cid, cs, iv, row):
        """R3/R4/R5/R7 for one clean reading, in time order for its cell."""
        seq, dl, prb, rrc, avail = row
        st["clean"] += 1
        cs.seq[iv] = seq
        cs.dl[iv] = dl
        # R3 traffic from a running counter
        last = cs.last_counter
        if last is None:
            vol = 0
        elif dl < last:
            vol = dl
            st["restarts"] += 1
            cs.restarts.append(iv)
        else:
            vol = dl - last
        cs.last_counter = dl
        cs.vol[iv] = vol
        vol_iv[cs.vendor][iv] += vol
        cs.rrc[iv] = rrc
        cs.avail[iv] = avail
        # R7 PRB, empty values left out
        if prb is not None and prb == prb:
            cs.prb[iv] = prb
            prb_sum_iv[cs.vendor][iv] += prb
            prb_cnt_iv[cs.vendor][iv] += 1
            t = prb_tot[cs.vendor]
            t[0] += prb
            t[1] += 1
            if prb > t[2]:
                t[2] = prb
        # R4/R5 down runs
        if avail <= down_at:
            cs.status[iv] = DOWN
            if cs.run_start is not None and (
                    iv == cs.run_end + 1 or (not breaks and cs.last_iv == cs.run_end)):
                cs.run_end = iv
            else:
                close_run(cid, cs)
                cs.run_start = cs.run_end = iv
        else:
            cs.status[iv] = UP if avail >= full_avail else PARTIAL
            close_run(cid, cs)
        cs.last_iv = iv

    def finalize(iv):
        nonlocal buffered
        bucket = open_.pop(iv, None)
        if not bucket:
            return
        buffered -= len(bucket)
        for cid, row in bucket.items():
            apply_row(cid, cell_state(cid), iv, row)
        # a missing row breaks a run (configurable): close runs of cells silent at iv
        if breaks:
            for cid, cs in cells.items():
                if cs.run_start is not None and cs.last_iv < iv:
                    close_run(cid, cs)

    def parse(line):
        p = line.rstrip("\r\n").split(",")
        try:
            cid = p[c_cell]
            iv = to_iv(p[c_ts])
            seq = int(p[c_seq])
            dl = int(p[c_dl])
            ps = p[c_prb]
            prb = float(ps) if ps else None
            rrc = int(p[c_rrc]) if p[c_rrc] else 0
            avail = int(p[c_avail])
        except (ValueError, IndexError):
            st["bad_rows"] += 1
            return None
        if cid not in vendors:
            st["unknown_cell"] += 1
            return None
        if iv < 0 or iv >= n:
            st["out_of_range"] += 1
            return None
        return cid, iv, (seq, dl, prb, rrc, avail)

    def merge_open(cid, iv, row):
        nonlocal buffered
        bucket = open_.get(iv)
        if bucket is None:
            bucket = open_[iv] = {}
        prev = bucket.get(cid)
        if prev is None:
            bucket[cid] = row
            buffered += 1
            return
        st["duplicates"] += 1                  # R1: highest ingest_seq wins
        win, lose = (row, prev) if row[0] > prev[0] else (prev, row)
        bucket[cid] = win
        if win[1] != lose[1]:
            st["dup_value_conflicts"] += 1
            if lose[1] and 1000 <= win[1] / lose[1] <= 1030:
                st["dup_kib_scaled"] += 1

    def rebuild(cid):
        """Apply held correction rows to a closed cell and recompute its whole series."""
        cs = cell_state(cid)
        v = cs.vendor
        # take the cell's old contribution out of every aggregate
        for iv in range(n):
            vol_iv[v][iv] -= cs.vol[iv]
            x = cs.prb[iv]
            if x == x:
                prb_sum_iv[v][iv] -= x
                prb_cnt_iv[v][iv] -= 1
                prb_tot[v][0] -= x
                prb_tot[v][1] -= 1
        st["clean"] -= sum(1 for q in cs.seq if q >= 0)
        st["restarts"] -= len(cs.restarts)
        # kept readings, then the correction rows on top (R1 against what is kept)
        rows = {iv: (cs.seq[iv], cs.dl[iv], cs.prb[iv], cs.rrc[iv], cs.avail[iv])
                for iv in range(n) if cs.seq[iv] >= 0}
        for iv, row in pending[cid].items():
            prev = rows.get(iv)
            if prev is None:
                rows[iv] = row
                st["late_filled"] += 1
            elif row[0] > prev[0]:
                rows[iv] = row
                st["late_replaced"] += 1
                st["duplicates"] += 1
            else:
                st["late_ignored"] += 1
                st["duplicates"] += 1
        # reset and replay the cell in time order
        fresh = CellState(v, n)
        cells[cid] = cs = fresh
        for iv in range(n):
            row = rows.get(iv)
            if row is None:
                if breaks and cs.run_start is not None:
                    close_run(cid, cs)
                continue
            apply_row(cid, cs, iv, row)
        close_run(cid, cs)

    while True:
        msg = inq.get()
        if msg is None:
            break
        close_iv, lines = msg
        if close_iv == "late":                  # correction feed (change request): R2 does not apply
            for line in lines:
                r = parse(line)
                if r is None:
                    continue
                cid, iv, row = r
                st["late_rows"] += 1
                if iv >= closed_upto:            # interval still open: an ordinary R1 merge
                    st["late_open"] += 1
                    prev = open_.get(iv, {}).get(cid)
                    if prev is None:
                        st["late_filled"] += 1
                    elif row[0] > prev[0]:
                        st["late_replaced"] += 1
                    else:
                        st["late_ignored"] += 1
                    merge_open(cid, iv, row)
                    continue
                held = pending.setdefault(cid, {})
                prev = held.get(iv)
                if prev is not None:
                    st["duplicates"] += 1
                if prev is None or row[0] > prev[0]:
                    held[iv] = row
            continue
        for line in lines:
            st["rows_in"] += 1
            r = parse(line)
            if r is None:
                continue
            cid, iv, row = r
            if iv < closed_upto:          # R2: later than the 2 hour promise
                st["too_late"] += 1
                continue
            merge_open(cid, iv, row)
        if buffered > st["max_buffered_rows"]:
            st["max_buffered_rows"] = buffered
        if len(open_) > st["max_open_intervals"]:
            st["max_open_intervals"] = len(open_)
        if close_iv > closed_upto:
            for iv in range(closed_upto, min(close_iv, n)):
                finalize(iv)
            closed_upto = close_iv

    for iv in range(closed_upto, n):
        finalize(iv)
    for cid, cs in cells.items():
        close_run(cid, cs)
    if pending:
        runs[:] = [r for r in runs if r[0] not in pending]
        for cid in pending:
            rebuild(cid)
        st["late_cells"] = len(pending)
        for v in vend_names:                  # a replaced reading may have been the max
            prb_tot[v][2] = max((x for cs in cells.values() if cs.vendor == v for x in cs.prb if x == x), default=0.0)

    outq.put({
        "worker": wid,
        "stats": st,
        "runs": runs,
        "cells": {cid: {
            "status": bytes(cs.status),
            "vol": cs.vol.tolist(),
            "rrc": cs.rrc.tolist(),
            "avail": cs.avail.tolist(),
            "prb": cs.prb.tolist(),
            "restarts": cs.restarts,
        } for cid, cs in cells.items()},
        "vol_iv": {v: a.tolist() for v, a in vol_iv.items()},
        "prb_sum_iv": {v: a.tolist() for v, a in prb_sum_iv.items()},
        "prb_cnt_iv": {v: a.tolist() for v, a in prb_cnt_iv.items()},
        "prb_tot": prb_tot,
    })
