/* Main-thread orchestrator for the in-browser pipeline.
   Reads a byte stream line by line (fetch body or an uploaded File), drops rows
   later than R2 allows, routes each raw line to a Web Worker by site, sends a
   watermark with every batch, and merges the finalized readings the workers send
   back. Every ~tick it runs detection on what is final so far, so the console can
   redraw while the feed is still arriving. Bounded memory: at most `maxInFlight`
   batches per worker are outstanding, so the reader waits for slow workers. */
(function () {
  'use strict';
  const C = window.NSCore;
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

  async function* lines(stream, onBytes) {
    const reader = stream.getReader(), dec = new TextDecoder();
    let buf = '';
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      onBytes(value.byteLength);
      buf += dec.decode(value, { stream: true });
      let i, start = 0;
      const out = [];
      while ((i = buf.indexOf('\n', start)) >= 0) { out.push(buf.slice(start, i)); start = i + 1; }
      buf = buf.slice(start);
      yield out;
    }
    buf += dec.decode();
    if (buf.trim()) yield [buf];
  }

  /* Read only the ts and cell_id columns to learn the time window of an uploaded file. */
  async function prescan(stream, onBytes) {
    let cols = null, min = null, max = null; const cellsSeen = new Set(); let rows = 0;
    for await (const chunk of lines(stream, onBytes)) {
      for (const line of chunk) {
        if (!cols) { cols = {}; line.replace(/\r$/, '').split(',').forEach((h, i) => (cols[h.trim()] = i)); continue; }
        if (!line.trim()) continue;
        const p = line.split(','); const ts = p[cols.ts]; rows++;
        if (ts && (min === null || ts < min)) min = ts;
        if (ts && (max === null || ts > max)) max = ts;
        if (p[cols.cell_id]) cellsSeen.add(p[cols.cell_id]);
      }
    }
    return { cols, min, max, cellsSeen, rows };
  }

  class Run {
    constructor(opt) {
      this.o = Object.assign({ workers: Math.min(4, navigator.hardwareConcurrency || 4), batch: 2000, ivPerSec: 0, tickMs: 300, maxInFlight: 6 }, opt);
      this.paused = false; this.stopped = false; this.progress = {};
    }
    pause(v) { this.paused = v; }
    stop() { this.stopped = true; }

    async start() {
      const o = this.o, cfg = o.cfg, K = Math.max(1, o.workers), n = cfg.num_intervals;
      const store = (this.store = new C.Store(cfg, o.cells));
      const lateIv = cfg.late_tolerance_min / cfg.interval_min, startMs = C.parseUtc(cfg.start_utc), stepMs = cfg.interval_min * 60000;
      const ivCache = new Map();
      const toIv = (ts) => { let v = ivCache.get(ts); if (v === undefined) { const t = C.parseUtc(ts); v = Number.isNaN(t) ? null : Math.floor((t - startMs) / stepMs); ivCache.set(ts, v); } return v; };
      const workers = [], inFlight = new Array(K).fill(0), closed = new Array(K).fill(0), buffered = new Array(K).fill(0), wstats = new Array(K).fill(null);
      let waiters = [];
      const wake = () => { const w = waiters; waiters = []; w.forEach((f) => f()); };
      let doneCount = 0, cols = null, maxIv = -1, rows = 0, tooLate = 0, bytes = 0;
      const batches = Array.from({ length: K }, () => []);
      const t0 = performance.now();
      let lastTick = 0, firstIv = null, paceStart = null, pausedFor = 0;

      const onMsg = (w) => (e) => {
        const m = e.data; store.apply(m.delta); store.applyIntegrity(m.integrity); closed[w] = m.closedUpto; buffered[w] = m.buffered; wstats[w] = m.stats;
        if (m.type === 'ack') inFlight[w]--; else doneCount++;
        wake();
      };
      const send = async (w, closeIv) => {
        while (inFlight[w] >= o.maxInFlight && !this.stopped) await new Promise((r) => waiters.push(r));
        inFlight[w]++; workers[w].postMessage({ type: 'batch', lines: batches[w], closeIv }); batches[w] = [];
      };
      const flushAll = async () => { for (let w = 0; w < K; w++) if (batches[w].length) await send(w, maxIv - lateIv); };
      const stats = () => {
        const s = {}; wstats.filter(Boolean).forEach((x) => Object.entries(x).forEach(([k, v]) => (s[k] = k.startsWith('max_') ? Math.max(s[k] || 0, v) : (s[k] || 0) + v)));
        ['rows_in', 'too_late', 'out_of_range', 'unknown_cell', 'bad_rows', 'duplicates', 'dup_value_conflicts', 'dup_kib_scaled', 'clean', 'restarts', 'max_open_intervals', 'max_buffered_rows',
          'late_rows', 'late_filled', 'late_replaced', 'late_ignored', 'late_open', 'late_cells'].forEach((k) => (s[k] = s[k] || 0));
        s.too_late += tooLate; return s;
      };
      const tick = (final) => {
        const now = performance.now(), elapsed = (now - t0 - pausedFor) / 1000;
        store.edge = final ? n : Math.max(0, Math.min(...closed));
        this.progress = { rows, bytes, totalBytes: o.totalBytes || null, feedIv: maxIv, edge: store.edge, n, elapsed,
          rowsPerSec: elapsed ? Math.round(rows / elapsed) : 0, buffered: buffered.reduce((a, b) => a + b, 0), workers: K, final: !!final, paused: this.paused };
        const doc = C.detect(cfg, store, o.maint, { stats: stats(), rows, workers: K, batch: o.batch, elapsed, edge: store.edge, notes: o.notes, changeRequest: o.changeRequest });
        this.doc = doc; lastTick = now;
        o.onTick && o.onTick(doc, this.progress);
      };

      try {
        for await (const chunk of lines(o.stream, (b) => (bytes += b))) {
          for (const line of chunk) {
            if (this.stopped) break;
            if (!cols) {
              cols = {}; line.replace(/\r$/, '').split(',').forEach((h, i) => (cols[h.trim()] = i));
              const need = ['ingest_seq', 'ts', 'cell_id', 'dl_bytes_total', 'prb_util', 'rrc_conn', 'avail_sec'].filter((c) => !(c in cols));
              if (need.length) throw new Error('feed is missing columns: ' + need.join(', '));
              for (let w = 0; w < K; w++) {
                const wk = new Worker(o.workerUrl || 'engine/worker.js'); wk.onmessage = onMsg(w);
                wk.onerror = (e) => { this.error = e.message; this.stopped = true; wake(); };
                wk.postMessage({ type: 'init', cfg, cols, cellIndex: store.index }); workers.push(wk);
              }
              continue;
            }
            if (!line.trim()) continue;
            const p = line.split(',', Math.max(cols.ts, cols.cell_id) + 1), ts = p[cols.ts], cid = p[cols.cell_id] || '';
            rows++;
            const iv = ts ? toIv(ts.trim()) : null;
            if (iv !== null) {
              if (iv < maxIv - lateIv) { tooLate++; continue; }   // R2, exact per row
              if (o.ivPerSec > 0) {                                  // live pacing: feed clock advances ivPerSec intervals per second
                if (firstIv === null) { firstIv = iv; paceStart = performance.now(); }
                for (;;) {
                  if (this.stopped) break;
                  if (this.paused) { await flushAll(); const ps = performance.now(); while (this.paused && !this.stopped) { if (performance.now() - lastTick > o.tickMs) tick(false); await sleep(80); } pausedFor += performance.now() - ps; paceStart += performance.now() - ps; continue; }
                  const allowed = firstIv + ((performance.now() - paceStart) / 1000) * o.ivPerSec;
                  if (iv <= allowed + 1) break;
                  await flushAll(); if (performance.now() - lastTick > o.tickMs) tick(false); await sleep(30);
                }
              }
              if (iv > maxIv) maxIv = iv;
            }
            const w = C.route(C.siteOf(cid), K);
            batches[w].push(line);
            if (batches[w].length >= o.batch) await send(w, maxIv - lateIv);
          }
          if (this.stopped) break;
          if (o.ivPerSec === 0 && this.paused) { const ps = performance.now(); while (this.paused && !this.stopped) await sleep(80); pausedFor += performance.now() - ps; }
          if (performance.now() - lastTick > o.tickMs) { await flushAll(); tick(false); await sleep(0); }
        }
        if (this.stopped) { workers.forEach((w) => w.terminate()); if (this.error) throw new Error(this.error); return this.doc; }
        await flushAll();
        // Change request 1: rows an offline collector held back, sent after the feed as a correction
        // feed. They bypass R2 (they are > 2 h late); the workers merge them with R1 and rebuild the cells.
        for (const lf of o.late || []) {
          let lcols = null, order = null;
          const lb = Array.from({ length: K }, () => []);
          const sendLate = async (w) => {
            while (inFlight[w] >= o.maxInFlight && !this.stopped) await new Promise((r) => waiters.push(r));
            inFlight[w]++; workers[w].postMessage({ type: 'late', lines: lb[w] }); lb[w] = [];
          };
          for await (const chunk of lines(lf.stream, (b) => (bytes += b))) {
            for (const line of chunk) {
              if (!lcols) {
                const h = line.replace(/\r$/, '').split(',').map((x) => x.trim());
                lcols = {}; h.forEach((x, i) => (lcols[x] = i));
                const need = ['ingest_seq', 'ts', 'cell_id', 'dl_bytes_total', 'prb_util', 'rrc_conn', 'avail_sec'].filter((c) => !(c in lcols));
                if (need.length) throw new Error(`${lf.name || 'late file'} is missing columns: ${need.join(', ')}`);
                const mainOrder = Object.keys(cols).sort((x, y) => cols[x] - cols[y]);
                if (mainOrder.join() !== h.join()) order = mainOrder.map((c) => (c in lcols ? lcols[c] : -1));
                continue;
              }
              if (!line.trim()) continue;
              const p = line.replace(/\r$/, '').split(',');
              const out = order ? order.map((i) => (i < 0 ? '' : p[i])).join(',') : line;
              const w = C.route(C.siteOf(p[lcols.cell_id] || ''), K);
              rows++; lb[w].push(out);
              if (lb[w].length >= o.batch) await sendLate(w);
            }
          }
          for (let w = 0; w < K; w++) if (lb[w].length) await sendLate(w);
        }
        workers.forEach((wk) => wk.postMessage({ type: 'end' }));
        while (doneCount < K) await new Promise((r) => waiters.push(r));
        workers.forEach((w) => w.terminate());
        tick(true);
        return this.doc;
      } catch (err) { workers.forEach((w) => w.terminate()); throw err; }
    }
  }

  window.NSRunner = { Run, prescan };
})();
