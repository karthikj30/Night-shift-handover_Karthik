/* Proves the browser engine (console/engine/core.js) gives the same answers as the
   Python pipeline. Streams data/kpi_5min.csv line by line through K partitions with
   the same watermark logic as engine/runner.js, then compares with out/results.json.
     python3 -m pipeline.run && node tools/check_browser_engine.js
   With --change-request it also feeds data/kpi_late.csv as a correction feed with
   min_down_intervals = 3 and compares with out/change/results.json:
     python3 -m pipeline.run --change-request && node tools/check_browser_engine.js --change-request */
'use strict';
const fs = require('fs'), path = require('path'), readline = require('readline');
const core = require('../console/engine/core.js');
const ROOT = path.join(__dirname, '..');
(async () => {
  const CR = process.argv.includes('--change-request');
  const cfg = JSON.parse(fs.readFileSync(path.join(ROOT, 'config.json'), 'utf8'));
  if (CR) cfg.min_down_intervals = 3;
  const cellsMap = core.loadCells(fs.readFileSync(path.join(ROOT, 'data/cells.csv'), 'utf8'));
  const maint = core.loadMaintenance(fs.readFileSync(path.join(ROOT, 'data/maintenance.csv'), 'utf8'), cfg);
  const cells = Object.values(cellsMap).sort((a, b) => (a.cluster + a.site_id + a.cell_id < b.cluster + b.site_id + b.cell_id ? -1 : 1));
  const store = new core.Store(cfg, cells);
  const K = 4, lateIv = cfg.late_tolerance_min / cfg.interval_min, startMs = core.parseUtc(cfg.start_utc), stepMs = cfg.interval_min * 60000;
  let parts, cols, maxIv = -1, rows = 0, tooLate = 0; const batches = Array.from({ length: K }, () => []);
  const flush = (w) => { parts[w].ingest(batches[w], maxIv - lateIv); batches[w] = []; store.apply(parts[w].drain()); };
  const t0 = Date.now();
  const rl = readline.createInterface({ input: fs.createReadStream(path.join(ROOT, 'data/kpi_5min.csv')), crlfDelay: Infinity });
  for await (const line of rl) {
    if (!cols) { cols = {}; line.split(',').forEach((h, i) => (cols[h.trim()] = i)); parts = Array.from({ length: K }, () => new core.Partition(cfg, cols, store.index)); continue; }
    if (!line.trim()) continue;
    const p = line.split(','), ts = p[cols.ts], cid = p[cols.cell_id]; rows++;
    const iv = Math.floor((core.parseUtc(ts) - startMs) / stepMs);
    if (iv < maxIv - lateIv) { tooLate++; continue; }
    if (iv > maxIv) maxIv = iv;
    const w = core.route(core.siteOf(cid), K); batches[w].push(line);
    if (batches[w].length >= 2000) flush(w);
  }
  for (let w = 0; w < K; w++) flush(w);
  if (CR) {   // the collector's held rows, after the main feed, as a correction feed
    const lb = Array.from({ length: K }, () => []); let lc = null;
    const lr = readline.createInterface({ input: fs.createReadStream(path.join(ROOT, 'data/kpi_late.csv')), crlfDelay: Infinity });
    for await (const line of lr) {
      if (!lc) { lc = line; if (lc !== Object.keys(cols).join(',')) throw new Error('late file header differs'); continue; }
      if (!line.trim()) continue;
      rows++; lb[core.route(core.siteOf(line.split(',')[cols.cell_id]), K)].push(line);
    }
    for (let w = 0; w < K; w++) { parts[w].ingestLate(lb[w]); store.apply(parts[w].drain()); }
  }
  for (let w = 0; w < K; w++) { parts[w].finish(); store.apply(parts[w].drain()); store.applyIntegrity(parts[w].exportIntegrity()); }
  const stats = {}; parts.forEach((pp) => Object.entries(pp.stats).forEach(([k, v]) => (stats[k] = k.startsWith('max_') ? Math.max(stats[k] || 0, v) : (stats[k] || 0) + v)));
  stats.too_late += tooLate;
  const doc = core.detect(cfg, store, maint, { stats, rows, workers: K, batch: 2000, elapsed: (Date.now() - t0) / 1000 });
  const ref = JSON.parse(fs.readFileSync(path.join(ROOT, CR ? 'out/change/results.json' : 'out/results.json'), 'utf8'));
  let ok = true;
  const cmp = (name, a, b) => { const same = JSON.stringify(a) === JSON.stringify(b); ok = ok && same; console.log(`${same ? 'OK      ' : 'MISMATCH'} ${name}${same ? '' : `\n   browser=${JSON.stringify(a)}\n   python =${JSON.stringify(b)}`}`); };
  for (const k of Object.keys(ref.answers)) cmp(k, doc.answers[k], ref.answers[k]);
  cmp('incidents (id, site, planned, span, severity, fingerprint)', doc.incidents.map((i) => [i.id, i.site_id, i.planned, i.start_iv, i.end_iv, i.cells, i.severity, i.fingerprint]), ref.incidents.map((i) => [i.id, i.site_id, i.planned, i.start_iv, i.end_iv, i.cells, i.severity, i.fingerprint]));
  cmp('impact summary', { ...doc.impact, telemetry_trust: undefined }, { ...ref.impact, telemetry_trust: undefined });
  cmp('incident patterns & lifecycle', { p: doc.incident_patterns, l: doc.alert_lifecycle }, { p: ref.incident_patterns, l: ref.alert_lifecycle });
  cmp('sleeping evidence', doc.sleeping.map((s) => [s.cell_id, s.start_iv, s.end_iv, s.usual_traffic_gb, s.siblings_traffic_ratio]), ref.sleeping.map((s) => [s.cell_id, s.start_iv, s.end_iv, s.usual_traffic_gb, s.siblings_traffic_ratio]));
  cmp('status matrix', doc.timeline.rows, ref.timeline.rows);
  cmp('stats', Object.fromEntries(Object.keys(ref.quality.stats).filter((k) => !k.startsWith('max_')).map((k) => [k, doc.quality.stats[k]])), Object.fromEntries(Object.keys(ref.quality.stats).filter((k) => !k.startsWith('max_')).map((k) => [k, ref.quality.stats[k]])));
  cmp('summary', { ...doc.summary }, { ...ref.summary });
  console.log(`node, ${K} partitions in-process: ${rows} rows in ${((Date.now() - t0) / 1000).toFixed(2)} s`);
  process.exit(ok ? 0 : 1);
})();
