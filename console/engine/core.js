/* Night Shift engine core - the browser twin of pipeline/worker.py + pipeline/detect.py.
   Same rules, same output document, so the console can render a run made by the
   Python pipeline, a live replay in the browser, or a dataset the user uploads.
   Used by engine/worker.js (Web Worker), engine/runner.js (main thread) and by
   tools/check_browser_engine.js (Node) to prove both engines agree. */
(function (root) {
  'use strict';
  const C_UP = 85, C_PARTIAL = 112, C_DOWN = 68, C_MISSING = 46; // 'U' 'p' 'D' '.'
  const HANDOVER_REF = 'NOC-8239';
  const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

  /* ---------------- small helpers ---------------- */
  const p2 = (n) => String(n).padStart(2, '0');
  function isoUtc(ms) { const d = new Date(ms); return `${d.getUTCFullYear()}-${p2(d.getUTCMonth() + 1)}-${p2(d.getUTCDate())}T${p2(d.getUTCHours())}:${p2(d.getUTCMinutes())}:${p2(d.getUTCSeconds())}Z`; }
  function istStr(ms) { const d = new Date(ms + 330 * 60000); return `${d.getUTCFullYear()}-${p2(d.getUTCMonth() + 1)}-${p2(d.getUTCDate())} ${p2(d.getUTCHours())}:${p2(d.getUTCMinutes())}`; }
  const r2 = (x) => Math.round(x * 100) / 100;
  const rN = (x, k) => { const f = 10 ** k; return Math.round(x * f) / f; };
  function parseUtc(s) { return Date.parse(s.endsWith('Z') || s.includes('+') ? s : s + 'Z'); }

  function parseCsv(text) {
    const lines = text.replace(/\r/g, '').split('\n').filter((l) => l.trim());
    const head = lines.shift().split(',').map((h) => h.trim());
    return lines.map((l) => { const p = l.split(','); const o = {}; head.forEach((h, i) => (o[h] = (p[i] ?? '').trim())); return o; });
  }

  function loadCells(text) {
    const cells = {};
    for (const r of parseCsv(text)) {
      cells[r.cell_id] = { cell_id: r.cell_id, site_id: r.site_id || siteOf(r.cell_id), cluster: r.cluster || '-', vendor: r.vendor || 'UNKNOWN',
        band_mhz: parseInt(r.band_mhz, 10) || 0, status: r.status || 'active', decommissioned_at: r.decommissioned_at || null };
    }
    return cells;
  }
  const siteOf = (cid) => cid.slice(0, cid.lastIndexOf('-'));

  function loadMaintenance(text, cfg) {
    if (!text) return [];
    const off = cfg.maintenance_tz_offset_min * 60000;
    const pb = (cfg.maintenance_pad_before_min || 0) * 60000, pa = (cfg.maintenance_pad_after_min || 0) * 60000;
    const local = (s) => { const [d, t] = s.trim().split(' '); const [y, m, dd] = d.split('-').map(Number); const [h, mi] = t.split(':').map(Number); return Date.UTC(y, m - 1, dd, h, mi) - off; };
    return parseCsv(text).map((r) => ({ ticket: r.ticket, site_id: r.site_id, activity: r.activity, start_ist: r.start_ist, end_ist: r.end_ist,
      start_ms: local(r.start_ist) - pb, end_ms: local(r.end_ist) + pa }));
  }

  /* ---------------- worker side: one partition of sites ---------------- */
  // finalized reading = 8 numbers: cellIdx, iv, statusCode, vol, rrc, avail, prb(NaN=empty), restart(0/1)
  class Partition {
    constructor(cfg, cols, cellIndex) {
      this.n = cfg.num_intervals; this.startMs = parseUtc(cfg.start_utc); this.stepMs = cfg.interval_min * 60000;
      this.full = cfg.interval_min * 60; this.downAt = cfg.down_when_avail_sec_at_most;
      this.cols = cols; this.cellIndex = cellIndex;
      this.open = new Map(); this.closedUpto = 0; this.last = new Map(); this.out = []; this.buffered = 0; this.ivCache = new Map();
      this.kept = new Map();      // cid -> kept clean readings per interval (for the correction feed)
      this.pending = new Map();   // cid -> Map(iv -> row): late rows for closed intervals
      this.stats = { rows_in: 0, too_late: 0, out_of_range: 0, unknown_cell: 0, bad_rows: 0, duplicates: 0, dup_value_conflicts: 0,
        dup_kib_scaled: 0, clean: 0, restarts: 0, max_open_intervals: 0, max_buffered_rows: 0,
        late_rows: 0, late_filled: 0, late_replaced: 0, late_ignored: 0, late_open: 0, late_cells: 0 };
    }
    iv(ts) { let v = this.ivCache.get(ts); if (v === undefined) { const t = parseUtc(ts); v = Number.isNaN(t) ? NaN : Math.floor((t - this.startMs) / this.stepMs); this.ivCache.set(ts, v); } return v; }
    parse(raw) {
      const c = this.cols, st = this.stats;
      const p = raw.replace(/\r$/, '').split(',');
      const cid = p[c.cell_id], iv = this.iv(p[c.ts] || '');
      const seq = Number(p[c.ingest_seq]), dl = Number(p[c.dl_bytes_total]), ps = p[c.prb_util];
      const prb = ps === '' || ps === undefined ? null : Number(ps);
      const rrc = p[c.rrc_conn] ? Number(p[c.rrc_conn]) : 0, avail = Number(p[c.avail_sec]);
      if (cid === undefined || Number.isNaN(iv) || !Number.isFinite(seq) || !Number.isFinite(dl) || !Number.isFinite(avail) || (prb !== null && Number.isNaN(prb)) || Number.isNaN(rrc)) { st.bad_rows++; return null; }
      if (!(cid in this.cellIndex)) { st.unknown_cell++; return null; }
      if (iv < 0 || iv >= this.n) { st.out_of_range++; return null; }
      return [cid, iv, [seq, dl, prb, rrc, avail]];
    }
    mergeOpen(cid, iv, row) {
      const st = this.stats;
      let b = this.open.get(iv); if (!b) { b = new Map(); this.open.set(iv, b); }
      const prev = b.get(cid);
      if (!prev) { b.set(cid, row); this.buffered++; return; }
      st.duplicates++; // R1: highest ingest_seq wins
      const [win, lose] = row[0] > prev[0] ? [row, prev] : [prev, row];
      b.set(cid, win);
      if (win[1] !== lose[1]) { st.dup_value_conflicts++; if (lose[1] && win[1] / lose[1] >= 1000 && win[1] / lose[1] <= 1030) st.dup_kib_scaled++; }
    }
    ingest(lines, closeIv) {
      const st = this.stats;
      for (const raw of lines) {
        st.rows_in++;
        const r = this.parse(raw); if (!r) continue;
        if (r[1] < this.closedUpto) { st.too_late++; continue; } // R2
        this.mergeOpen(r[0], r[1], r[2]);
      }
      if (this.buffered > st.max_buffered_rows) st.max_buffered_rows = this.buffered;
      if (this.open.size > st.max_open_intervals) st.max_open_intervals = this.open.size;
      if (closeIv > this.closedUpto) { for (let iv = this.closedUpto; iv < Math.min(closeIv, this.n); iv++) this.finalize(iv); this.closedUpto = Math.min(closeIv, this.n); }
    }
    /* Change request 1: rows the offline collector held back. They bypass R2; R1 still decides. */
    ingestLate(lines) {
      const st = this.stats;
      for (const raw of lines) {
        const r = this.parse(raw); if (!r) continue;
        const [cid, iv, row] = r; st.late_rows++;
        if (iv >= this.closedUpto) {            // still open: an ordinary R1 merge
          st.late_open++;
          const prev = this.open.get(iv)?.get(cid);
          if (!prev) st.late_filled++; else if (row[0] > prev[0]) st.late_replaced++; else st.late_ignored++;
          this.mergeOpen(cid, iv, row); continue;
        }
        let h = this.pending.get(cid); if (!h) { h = new Map(); this.pending.set(cid, h); }
        const prev = h.get(iv); if (prev) st.duplicates++;
        if (!prev || row[0] > prev[0]) h.set(iv, row);
      }
    }
    keep(cid) {
      let k = this.kept.get(cid);
      if (!k) { const n = this.n; k = { seq: new Float64Array(n).fill(-1), row: new Array(n) }; this.kept.set(cid, k); }
      return k;
    }
    finalize(iv) {
      const b = this.open.get(iv); if (!b) return; this.open.delete(iv); this.buffered -= b.size;
      for (const [cid, row] of b) {
        const k = this.keep(cid); k.seq[iv] = row[0]; k.row[iv] = row;
        const [, dl, prb, rrc, avail] = row; const last = this.last.get(cid);
        let vol, restart = 0;
        if (last === undefined) vol = 0; else if (dl < last) { vol = dl; restart = 1; this.stats.restarts++; } else vol = dl - last; // R3
        this.last.set(cid, dl); this.stats.clean++;
        const code = avail <= this.downAt ? C_DOWN : (avail >= this.full ? C_UP : C_PARTIAL); // R4
        this.out.push(this.cellIndex[cid], iv, code, vol, rrc, avail, prb === null ? NaN : prb, restart);
      }
    }
    /* Merge held late rows into a cell's kept readings (R1) and re-emit the whole cell in time order. */
    rebuild(cid) {
      const st = this.stats, k = this.keep(cid), n = this.n;
      let old = 0; for (let iv = 0; iv < n; iv++) if (k.seq[iv] >= 0) old++;
      let oldRestarts = 0, prevDl;
      for (let iv = 0; iv < n; iv++) if (k.seq[iv] >= 0) { const dl = k.row[iv][1]; if (prevDl !== undefined && dl < prevDl) oldRestarts++; prevDl = dl; }
      for (const [iv, row] of this.pending.get(cid)) {
        if (k.seq[iv] < 0) { st.late_filled++; } else if (row[0] > k.seq[iv]) { st.late_replaced++; st.duplicates++; } else { st.late_ignored++; st.duplicates++; continue; }
        k.seq[iv] = row[0]; k.row[iv] = row;
      }
      st.clean -= old; st.restarts -= oldRestarts;
      let last;
      for (let iv = 0; iv < n; iv++) {
        if (k.seq[iv] < 0) continue;
        const [, dl, prb, rrc, avail] = k.row[iv];
        let vol, restart = 0;
        if (last === undefined) vol = 0; else if (dl < last) { vol = dl; restart = 1; st.restarts++; } else vol = dl - last;
        last = dl; st.clean++;
        const code = avail <= this.downAt ? C_DOWN : (avail >= this.full ? C_UP : C_PARTIAL);
        this.out.push(this.cellIndex[cid], iv, code, vol, rrc, avail, prb === null || Number.isNaN(prb) ? NaN : prb, restart);
      }
      this.last.set(cid, last);
    }
    finish() {
      for (let iv = this.closedUpto; iv < this.n; iv++) this.finalize(iv);
      this.closedUpto = this.n;
      for (const cid of this.pending.keys()) this.rebuild(cid);
      this.stats.late_cells = this.pending.size;
    }
    drain() { const a = Float64Array.from(this.out); this.out = []; return a; }
  }

  /* ---------------- main side: merged store of finalized readings ---------------- */
  class Store {
    constructor(cfg, cellList) {
      this.cfg = cfg; this.n = cfg.num_intervals; this.cells = cellList; const C = cellList.length, n = this.n;
      this.index = {}; cellList.forEach((c, i) => (this.index[c.cell_id] = i));
      this.status = new Uint8Array(C * n).fill(C_MISSING); this.vol = new Float64Array(C * n); this.rrc = new Int32Array(C * n).fill(-1);
      this.avail = new Int32Array(C * n).fill(-1); this.prb = new Float64Array(C * n).fill(NaN); this.restart = new Uint8Array(C * n);
      this.edge = 0;
    }
    apply(a) {
      const n = this.n;
      for (let k = 0; k < a.length; k += 8) {
        const o = a[k] * n + a[k + 1];
        this.status[o] = a[k + 2]; this.vol[o] = a[k + 3]; this.rrc[o] = a[k + 4]; this.avail[o] = a[k + 5]; this.prb[o] = a[k + 6]; this.restart[o] = a[k + 7];
      }
    }
    series(i) {
      const n = this.n, o = i * n;
      return { status: this.status.subarray(o, o + n), vol: this.vol.subarray(o, o + n), rrc: this.rrc.subarray(o, o + n), avail: this.avail.subarray(o, o + n), prb: this.prb.subarray(o, o + n), restart: this.restart.subarray(o, o + n) };
    }
  }

  /* ---------------- detection (port of pipeline/detect.py) ---------------- */
  function nightOf(cfg, ms) {
    const loc = new Date(ms + cfg.maintenance_tz_offset_min * 60000);
    const a = cfg.night_start_hour_local ?? 18, b = cfg.night_end_hour_local ?? 6, h = loc.getUTCHours();
    let d0;
    if (h >= a) d0 = Date.UTC(loc.getUTCFullYear(), loc.getUTCMonth(), loc.getUTCDate());
    else if (h < b) d0 = Date.UTC(loc.getUTCFullYear(), loc.getUTCMonth(), loc.getUTCDate()) - 86400000;
    else return null;
    const x = new Date(d0), y = new Date(d0 + 86400000);
    return `${p2(x.getUTCDate())}-${p2(y.getUTCDate())} ${MON[y.getUTCMonth()]}`;
  }

  function baselineAt(cfg, s, iv, key, n) {
    const spd = Math.floor(1440 / cfg.interval_min), sm = cfg.sleeping.smooth_slots;
    let sum = 0, cnt = 0; const day = Math.floor(iv / spd), slot = iv % spd;
    for (let d = 0; d <= Math.floor(n / spd); d++) {
      if (d === day) continue;
      for (let k = -sm; k <= sm; k++) { const j = d * spd + slot + k; if (j >= 0 && j < n && s.avail[j] > 0) { sum += s[key][j]; cnt++; } }
    }
    return cnt ? sum / cnt : null;
  }

  function prbScales(cfg, tot) {
    const out = {};
    for (const [v, [s, c, m]] of Object.entries(tot)) {
      const frac = (cfg.prb_fraction_vendors || []).includes(v) || ((cfg.prb_auto_detect_fraction ?? true) && c > 0 && m <= 1.0);
      out[v] = { scale: frac ? 100 : 1, max_raw: m, readings: c, mean_raw: c ? s / c : null, reported_as: frac ? 'fraction 0..1' : 'percent 0..100' };
    }
    return out;
  }

  /* Build the full results document from the store. edge = intervals final so far
     (n when the run is complete); live runs mark incidents touching the edge as ongoing. */
  function detect(cfg, store, maint, ctx) {
    const t0 = (typeof performance !== 'undefined' ? performance : Date).now();
    const n = store.n, cells = store.cells, step = cfg.interval_min, stepMs = step * 60000, startMs = parseUtc(cfg.start_utc);
    const edge = ctx.edge ?? n, live = edge < n, gb = cfg.bytes_per_gb;
    const ivMs = (iv) => startMs + iv * stepMs;
    const ser = cells.map((_, i) => store.series(i));
    const meta = {}; cells.forEach((c) => (meta[c.cell_id] = c));

    // totals
    const vendors = [...new Set(cells.map((c) => c.vendor))].sort();
    const volIv = {}, prbSumIv = {}, prbCntIv = {}, prbTot = {};
    vendors.forEach((v) => { volIv[v] = new Float64Array(n); prbSumIv[v] = new Float64Array(n); prbCntIv[v] = new Int32Array(n); prbTot[v] = [0, 0, 0]; });
    let clean = 0;
    cells.forEach((c, i) => {
      const s = ser[i], v = c.vendor, t = prbTot[v];
      for (let iv = 0; iv < n; iv++) {
        if (s.status[iv] === C_MISSING) continue;
        clean++; volIv[v][iv] += s.vol[iv];
        const p = s.prb[iv];
        if (!Number.isNaN(p)) { prbSumIv[v][iv] += p; prbCntIv[v][iv]++; t[0] += p; t[1]++; if (p > t[2]) t[2] = p; }
      }
    });
    const scales = prbScales(cfg, prbTot);

    // R5 runs
    const breaks = cfg.missing_row_breaks_run, runs = [];
    cells.forEach((c, i) => {
      const st = ser[i].status; let rs = null, re = null, lastIv = -1;
      for (let iv = 0; iv < edge; iv++) {
        const code = st[iv];
        if (code === C_MISSING) { if (breaks && rs !== null) { runs.push([c.cell_id, rs, re]); rs = null; } continue; }
        if (code === C_DOWN) {
          if (rs !== null && (iv === re + 1 || (!breaks && lastIv === re))) re = iv;
          else { if (rs !== null) runs.push([c.cell_id, rs, re]); rs = re = iv; }
        } else if (rs !== null) { runs.push([c.cell_id, rs, re]); rs = null; }
        lastIv = iv;
      }
      if (rs !== null) runs.push([c.cell_id, rs, re]);
    });

    const nMin = cfg.min_down_intervals;
    const longRuns = runs.filter((r) => r[2] - r[1] + 1 >= nMin), blipRuns = runs.filter((r) => r[2] - r[1] + 1 < nMin);
    const bySite = {};
    longRuns.forEach(([cid, s, e]) => (bySite[meta[cid].site_id] = bySite[meta[cid].site_id] || []).push([s, e, cid]));
    const windows = {}; maint.forEach((w) => (windows[w.site_id] = windows[w.site_id] || []).push(w));
    const baseVol = (cid, s, e) => { const sr = ser[store.index[cid]]; let t = 0; for (let iv = s; iv <= e; iv++) t += baselineAt(cfg, sr, iv, 'vol', n) || 0; return t; };

    let incidents = [];
    for (const [site, rs] of Object.entries(bySite)) {
      rs.sort((a, b) => a[0] - b[0] || a[1] - b[1] || (a[2] < b[2] ? -1 : a[2] > b[2] ? 1 : 0));
      const groups = [];
      for (const [s, e, cid] of rs) {
        const g = groups[groups.length - 1];
        if (g && cfg.merge_overlapping_on_site && s <= g.e) { g.e = Math.max(g.e, e); g.runs.push([cid, s, e]); }
        else groups.push({ s, e, runs: [[cid, s, e]] });
      }
      for (const g of groups) {
        const start = ivMs(g.s), end = ivMs(g.e + 1);
        const pb = (windows[site] || []).find((w) => w.start_ms <= start && end <= w.end_ms) || null;
        const m0 = meta[g.runs[0][0]];
        let lost = 0; g.runs.forEach(([cid, s, e]) => (lost += baseVol(cid, s, e)));
        const cellSet = [...new Set(g.runs.map((r) => r[0]))].sort();
        incidents.push({
          site_id: site, cluster: m0.cluster, vendor: m0.vendor, start_iv: g.s, end_iv: g.e,
          start_utc: isoUtc(start), end_utc: isoUtc(end), start_ist: istStr(start), end_ist: istStr(end),
          duration_min: (g.e - g.s + 1) * step, cells: cellSet,
          runs: g.runs.slice().sort((a, b) => a[1] - b[1] || (a[0] < b[0] ? -1 : 1)).map(([c, s, e]) => ({ cell_id: c, start_utc: isoUtc(ivMs(s)), end_utc: isoUtc(ivMs(e + 1)), intervals: e - s + 1, start_iv: s, end_iv: e })),
          whole_site: cellSet.length >= 3, night: nightOf(cfg, start) || nightOf(cfg, end - stepMs),
          planned: !!pb, ticket: pb ? pb.ticket : null, activity: pb ? pb.activity : null,
          est_traffic_lost_gb: r2(lost / gb), ongoing: live && g.e >= edge - 1,
        });
      }
    }
    incidents.sort((a, b) => a.start_iv - b.start_iv || (a.site_id < b.site_id ? -1 : 1));
    incidents.forEach((x, i) => (x.id = 'INC-' + String(i + 1).padStart(3, '0')));
    const mw = maint.map((w) => {
      const used = incidents.filter((i) => i.ticket === w.ticket).map((i) => i.id);
      return { ticket: w.ticket, site_id: w.site_id, activity: w.activity, start_ist: w.start_ist, end_ist: w.end_ist, start_utc: isoUtc(w.start_ms), end_utc: isoUtc(w.end_ms),
        incidents: used, unplanned_on_site: incidents.filter((i) => i.site_id === w.site_id && !i.planned).map((i) => i.id),
        outcome: used.length ? 'work done (planned outage seen)' : (live && w.end_ms > ivMs(edge) ? 'window not finished yet' : 'no outage seen') };
    });
    const blips = blipRuns.slice().sort((a, b) => a[1] - b[1]).map(([c, s, e]) => ({ cell_id: c, site_id: meta[c].site_id, start_utc: isoUtc(ivMs(s)), intervals: e - s + 1, start_iv: s }));

    // sleeping cells
    const sc = cfg.sleeping, spd = Math.floor(1440 / step), found = [];
    const bySiteCells = {}; cells.forEach((c) => (bySiteCells[c.site_id] = bySiteCells[c.site_id] || []).push(c.cell_id));
    cells.forEach((c, i) => {
      const s = ser[i]; let best = null, cur = null;
      for (let iv = 0; iv < n; iv++) {
        const a = s.avail[iv]; if (a < 0) continue;
        const bv = baselineAt(cfg, s, iv, 'vol', n), br = baselineAt(cfg, s, iv, 'rrc', n);
        const silent = a > cfg.down_when_avail_sec_at_most && s.vol[iv] <= sc.today_max_volume_bytes && s.rrc[iv] <= sc.today_max_rrc;
        const busy = bv !== null && bv >= sc.baseline_min_volume_bytes && br !== null && br >= sc.baseline_min_rrc;
        if (silent && busy) { if (!cur) cur = { s: iv, e: iv, n: 0, bvol: 0, brrc: 0 }; cur.e = iv; cur.n++; cur.bvol += bv; cur.brrc += br; }
        else { if (cur && (!best || cur.n > best.n)) best = cur; cur = null; }
      }
      if (cur && (!best || cur.n > best.n)) best = cur;
      if (best && best.n >= 3) found.push([c.cell_id, best]);
    });
    found.sort((a, b) => b[1].n - a[1].n);
    const sleeping = [], near = [];
    for (const [cid, b] of found) {
      const m = meta[cid], s = ser[store.index[cid]], win = [];
      for (let iv = b.s; iv <= b.e; iv++) if (s.avail[iv] >= 0) win.push(iv);
      const scale = (scales[m.vendor] || {}).scale || 1;
      const prbToday = win.map((iv) => s.prb[iv]).filter((x) => !Number.isNaN(x)).map((x) => x * scale);
      const sib = bySiteCells[m.site_id].filter((x) => x !== cid);
      let sibT = 0, sibB = 0;
      sib.forEach((x) => { const ss = ser[store.index[x]]; win.forEach((iv) => { sibT += ss.vol[iv]; sibB += baselineAt(cfg, ss, iv, 'vol', n) || 0; }); });
      const day = Math.floor(b.s / spd), d0 = day * spd, d1 = Math.min(n, (day + 1) * spd);
      const rec = {
        cell_id: cid, site_id: m.site_id, cluster: m.cluster, vendor: m.vendor, band_mhz: m.band_mhz, start_iv: b.s, end_iv: b.e,
        start_utc: isoUtc(ivMs(b.s)), end_utc: isoUtc(ivMs(b.e + 1)), start_ist: istStr(ivMs(b.s)), end_ist: istStr(ivMs(b.e + 1)),
        silent_intervals: b.n, silent_minutes: b.n * step, avg_avail_sec: rN(win.reduce((a, iv) => a + s.avail[iv], 0) / win.length, 1),
        traffic_gb: rN(win.reduce((a, iv) => a + s.vol[iv], 0) / gb, 3), rrc_total: win.reduce((a, iv) => a + Math.max(0, s.rrc[iv]), 0),
        usual_traffic_gb: r2(b.bvol / gb), usual_rrc_avg: rN(b.brrc / b.n, 1),
        prb_avg_pct: prbToday.length ? r2(prbToday.reduce((a, x) => a + x, 0) / prbToday.length) : null,
        siblings: sib, siblings_traffic_ratio: sibB ? r2(sibT / sibB) : null, day_start_iv: d0,
        confidence: b.n >= 2 * sc.min_run_intervals ? 'high' : 'medium', ongoing: live && b.e >= edge - 1,
      };
      if (b.n >= sc.min_run_intervals) {
        rec.series_today_mb = []; rec.series_usual_mb = [];
        for (let i = d0; i < d1; i++) { rec.series_today_mb.push(s.avail[i] >= 0 ? rN(s.vol[i] / 1e6, 1) : null); rec.series_usual_mb.push(rN((baselineAt(cfg, s, i, 'vol', n) || 0) / 1e6, 1)); }
        sleeping.push(rec);
      } else near.push(rec);
    }

    // status matrix
    const rows = cells.map((c, i) => {
      const st = Array.from(ser[i].status, (x) => String.fromCharCode(x));
      if (c.decommissioned_at) { const dv = Math.floor((parseUtc(c.decommissioned_at) - startMs) / stepMs); for (let iv = Math.max(0, dv); iv < n; iv++) if (st[iv] === '.') st[iv] = 'X'; }
      for (let iv = 0; iv < n; iv++) { if (st[iv] === 'D') st[iv] = 'd'; if (iv >= edge && st[iv] === '.') st[iv] = ' '; }
      return st;
    });
    incidents.forEach((inc) => inc.runs.forEach((r) => { const row = rows[store.index[r.cell_id]]; for (let iv = r.start_iv; iv <= r.end_iv; iv++) row[iv] = inc.planned ? 'M' : 'I'; }));
    sleeping.forEach((s) => { const row = rows[store.index[s.cell_id]]; for (let iv = s.start_iv; iv <= s.end_iv; iv++) if (row[iv] === 'U' || row[iv] === 'p') row[iv] = 'S'; });

    // expected / missing, nights
    let expected = 0;
    cells.forEach((c) => { const lim = c.decommissioned_at ? Math.max(0, Math.min(edge, Math.floor((parseUtc(c.decommissioned_at) - startMs) / stepMs))) : edge; expected += lim; });
    const missing = expected - clean;
    const cover = {}; for (let iv = 0; iv < n; iv++) { const l = nightOf(cfg, ivMs(iv)); if (l) cover[l] = (cover[l] || 0) + 1; }
    const nightLen = (((cfg.night_end_hour_local ?? 6) - (cfg.night_start_hour_local ?? 18)) % 24 + 24) % 24 * 60 / step;
    const nights = Object.keys(cover).filter((k) => cover[k] * 2 >= nightLen);

    const st = ctx.stats;
    const totalBytes = vendors.reduce((a, v) => a + volIv[v].reduce((x, y) => x + y, 0), 0);
    const prbCnt = vendors.reduce((a, v) => a + prbTot[v][1], 0);
    const prbSum = vendors.reduce((a, v) => a + prbTot[v][0] * scales[v].scale, 0);
    const prbRaw = prbCnt ? vendors.reduce((a, v) => a + prbTot[v][0], 0) / prbCnt : null;
    const unplanned = incidents.filter((i) => !i.planned);
    const fracV = Object.entries(scales).filter(([, s]) => s.scale !== 1).map(([v]) => v);
    const findings = [
      { severity: 'dictionary', title: 'PRB is not 0-100 for every vendor',
        detail: 'R7 says prb_util is a percentage from 0 to 100. ' + Object.entries(scales).sort().map(([v, s]) => `${v}: max ${+s.max_raw.toPrecision(4)}, read as ${s.reported_as}`).join('; ') +
          `. The data wins: ${fracV.length ? fracV.join(', ') + ' readings are multiplied by 100 before averaging' : 'no vendor needed rescaling'}. Unscaled mean would be ${prbRaw === null ? '-' : prbRaw.toFixed(2)}%, scaled mean is ${prbCnt ? (prbSum / prbCnt).toFixed(2) : '-'}%.` },
      { severity: 'data', title: 'Duplicate rows can carry a counter in the wrong unit',
        detail: `${st.duplicates} duplicate readings. In ${st.dup_value_conflicts} of them the copies disagree on dl_bytes_total, and in ${st.dup_kib_scaled} the losing copy is ~1/1024 of the winner (KiB instead of bytes). R1 (highest ingest_seq wins) keeps the byte value.` },
      { severity: 'data', title: 'Late rows in the main feed stay within the 2 hour promise',
        detail: `${st.too_late} rows arrived more than ${cfg.late_tolerance_min} min behind the newest row and were dropped (R2). Peak ${st.max_open_intervals} open intervals / ${st.max_buffered_rows} rows held in memory.` },
      { severity: 'data', title: 'Missing readings', detail: `${missing} expected readings never arrived (grey on the map). They are not counted as down (R4).` },
      { severity: 'data', title: 'Counter restarts', detail: `${st.restarts} readings were lower than the previous one; each counted as the reading itself (R3).` },
      { severity: 'data', title: 'Maintenance times are local (IST)', detail: `Windows are read as UTC+${Math.floor(cfg.maintenance_tz_offset_min / 60)}:${p2(cfg.maintenance_tz_offset_min % 60)} and converted to UTC before matching outages.` },
    ];
    if (st.late_rows) findings.unshift({ severity: 'change', title: 'Change request: late collector rows accepted',
      detail: `${st.late_rows} rows held by an offline collector arrived after their intervals were closed. They bypass R2 and are merged with R1: ${st.late_filled} filled gaps, ${st.late_replaced} replaced a kept reading, ${st.late_ignored} lost to a higher ingest_seq. ${st.late_cells} cell(s) were rebuilt from their corrected readings.` });
    if (ctx.notes) ctx.notes.forEach((t) => findings.push({ severity: 'data', title: t[0], detail: t[1] }));

    const elapsed = ctx.elapsed || 0;
    const doc = {
      handover_ref: HANDOVER_REF, generated_at: isoUtc(Date.now()), engine: 'browser', live, edge,
      window: { start_utc: isoUtc(startMs), end_utc: isoUtc(ivMs(n)), intervals: n, interval_min: step },
      answers: { A1_clean_readings: clean, A2_total_traffic_gb: r2(totalBytes / gb), A3_unplanned_incidents: unplanned.length,
        A4_mean_prb_pct: prbCnt ? r2(prbSum / prbCnt) : 0, A5_sleeping_cells: sleeping.map((s) => s.cell_id).sort().join(',') },
      summary: { incidents_total: incidents.length, incidents_planned: incidents.length - unplanned.length, incidents_unplanned: unplanned.length,
        down_blips: blips.length, cells: cells.length, sites: new Set(cells.map((c) => c.site_id)).size,
        traffic_by_vendor_gb: Object.fromEntries(vendors.map((v) => [v, r2(volIv[v].reduce((a, b) => a + b, 0) / gb)])),
        prb_mean_by_vendor_pct: Object.fromEntries(vendors.filter((v) => prbTot[v][1]).map((v) => [v, r2(prbTot[v][0] * scales[v].scale / prbTot[v][1])])),
        prb_mean_unscaled_pct: prbRaw === null ? null : r2(prbRaw), missing_readings: missing, nights, last_night: nights.length ? nights[nights.length - 1] : null },
      perf: { workers: ctx.workers, rows: ctx.rows, ingest_seconds: rN(elapsed, 3), rows_per_sec: elapsed ? Math.round(ctx.rows / elapsed) : 0,
        detect_seconds: 0, batch_size: ctx.batch, engine: 'browser (Web Workers)' },
      quality: { stats: st, prb_scales: scales, findings },
      change_request: ctx.changeRequest ? { ...ctx.changeRequest, late_rows: st.late_rows, late_filled: st.late_filled, late_replaced: st.late_replaced,
        late_ignored: st.late_ignored, late_cells: st.late_cells, late_into_open_intervals: st.late_open } : null,
      config: cfg, incidents, maintenance: mw, blips, sleeping, sleeping_near_misses: near.slice(0, 15).map((r) => { const x = { ...r }; return x; }),
      cells, timeline: { cells: cells.map((c) => c.cell_id), rows: rows.map((r) => r.join('')) },
      traffic_gb_per_interval: Object.fromEntries(vendors.map((v) => [v, Array.from(volIv[v], (x) => rN(x / gb, 4))])),
      prb_pct_per_interval: Object.fromEntries(vendors.map((v) => [v, Array.from(prbSumIv[v], (x, i) => (prbCntIv[v][i] ? r2(x * scales[v].scale / prbCntIv[v][i]) : null))])),
    };
    doc.perf.detect_seconds = rN(((typeof performance !== 'undefined' ? performance : Date).now() - t0) / 1000, 3);
    return doc;
  }

  function cellDetail(doc, store, cid) {
    const i = store.index[cid]; if (i === undefined) return null;
    const s = store.series(i), m = store.cells[i], scale = ((doc.quality.prb_scales[m.vendor] || {}).scale) || 1;
    const restarts = []; s.restart.forEach((x, iv) => x && restarts.push(iv));
    return { handover_ref: HANDOVER_REF, cell: m, status: doc.timeline.rows[i],
      series: { vol_mb: Array.from(s.vol, (x) => rN(x / 1e6, 2)), rrc: Array.from(s.rrc), avail: Array.from(s.avail), prb: Array.from(s.prb, (x) => (Number.isNaN(x) ? null : r2(x * scale))), restarts },
      incidents: doc.incidents.filter((x) => x.cells.includes(cid)), sleeping: doc.sleeping.filter((x) => x.cell_id === cid) };
  }

  /* port of pipeline/handover.py */
  function handoverMarkdown(doc) {
    const a = doc.answers, s = doc.summary, w = doc.window, L = [];
    const un = doc.incidents.filter((i) => !i.planned), pl = doc.incidents.filter((i) => i.planned);
    L.push(`# Night shift handover - ${doc.handover_ref}`, '', `Feed window ${w.start_utc} to ${w.end_utc} (UTC). Times below are IST.` + (doc.live ? ' LIVE - provisional.' : ''), '', '## Headline',
      `- ${a.A3_unplanned_incidents} unplanned incidents, ${pl.length} planned outages inside approved windows, ${s.down_blips} single-interval blips (not incidents).`,
      `- Network carried ${a.A2_total_traffic_gb.toLocaleString('en-US')} GB; mean PRB ${a.A4_mean_prb_pct}%.`,
      `- Sleeping cells (up but carrying nothing when normally busy): ${a.A5_sleeping_cells || 'none'}.`,
      `- ${a.A1_clean_readings.toLocaleString('en-US')} clean readings; ${s.missing_readings} expected readings never arrived.`, '');
    if ((s.nights || []).length) {
      L.push('## By night (18:00-06:00 IST)');
      s.nights.slice().reverse().forEach((nm) => {
        const inn = doc.incidents.filter((i) => i.night === nm), u = inn.filter((i) => !i.planned);
        L.push(`- **${nm}${nm === s.last_night ? ' - last night' : ''}**: ${u.length} unplanned (${u.map((i) => i.id + ' ' + i.site_id).join(', ') || 'none'}); ${inn.length - u.length} planned.`);
      });
      L.push('');
    }
    L.push('## Unplanned incidents (all 48 h)');
    if (!un.length) L.push('None.');
    un.slice().sort((x, y) => y.duration_min - x.duration_min || x.start_iv - y.start_iv).forEach((i) => L.push(`- **${i.id} ${i.site_id}** (${i.vendor}, ${i.cluster}) ${i.start_ist} to ${i.end_ist.slice(11)} - ${i.duration_min} min, ${i.whole_site ? 'whole site' : i.cells.join(', ')}. Est. ${i.est_traffic_lost_gb} GB not carried.`));
    L.push('', '## Planned work');
    doc.maintenance.forEach((m) => L.push(`- ${m.ticket} ${m.site_id} ${m.activity} (${m.start_ist} to ${m.end_ist.slice(11)}): ${m.outcome}${m.incidents.length ? ' -> ' + m.incidents.join(', ') : ''}`));
    L.push('', '## Sleeping cells - please raise with field team');
    doc.sleeping.forEach((c) => L.push(`- **${c.cell_id}** (${c.vendor} ${c.band_mhz} MHz) silent ${c.start_ist} to ${c.end_ist.slice(11)} (${c.silent_minutes} min). Reports avail ${c.avg_avail_sec}s/300 but 0 users and ${c.traffic_gb} GB; same time yesterday ~${c.usual_rrc_avg} users and ${c.usual_traffic_gb} GB. Sibling cells carried ${c.siblings_traffic_ratio}x their usual traffic.`));
    L.push('', '## Data notes');
    doc.quality.findings.forEach((f) => L.push(`- ${f.title}: ${f.detail}`));
    return L.join('\n') + '\n';
  }

  /* stable site -> worker routing (FNV-1a) */
  function route(site, k) { let h = 2166136261; for (let i = 0; i < site.length; i++) { h ^= site.charCodeAt(i); h = Math.imul(h, 16777619); } return (h >>> 0) % k; }

  root.NSCore = { Partition, Store, detect, cellDetail, handoverMarkdown, loadCells, loadMaintenance, parseCsv, parseUtc, isoUtc, route, siteOf, nightOf, HANDOVER_REF };
  if (typeof module !== 'undefined') module.exports = root.NSCore;
})(typeof self !== 'undefined' ? self : globalThis);
