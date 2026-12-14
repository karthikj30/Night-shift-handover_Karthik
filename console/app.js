/* Night Shift Handover console. Plain JS, no build step.
   Reads everything from the JSON API served by server.py. */
'use strict';

const $ = (s, el = document) => el.querySelector(s);
const css = (v) => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

const VENDOR = { ALPHA: css('--alpha'), BRAVO: css('--bravo'), CHARLIE: css('--charlie') };
const STATUS = {
  U: { label: 'Up', color: '#1d5530', ico: '●' },
  p: { label: 'Up, partly unavailable', color: '#4f8a39', ico: '◐' },
  '.': { label: 'Missing row (not an outage)', color: '#4d4d4d', ico: '?' },
  X: { label: 'Decommissioned', color: '#111111', ico: '×' },
  d: { label: 'Down 1 interval (not an incident)', color: css('--serious'), ico: '▲' },
  I: { label: 'Down: unplanned incident', color: css('--critical'), ico: '■' },
  M: { label: 'Down: planned, inside window', color: css('--warning'), ico: '◆' },
  S: { label: 'Sleeping: up but no traffic', color: css('--sleep'), ico: '☾' },
};
const PROBLEM = new Set(['I', 'M', 'd', 'S']);

const S = { d: null, tz: 'ist', incFilter: 'unplanned', incSearch: '', night: 'any', onlyProblems: true, iv: 0, playing: null, res: 12, rawPrb: false, selInc: null };

/* ---------- time ---------- */
const start = () => Date.parse(S.d.window.start_utc);
const ivMs = () => S.d.window.interval_min * 60000;
const ivDate = (iv) => new Date(start() + iv * ivMs());
function fmt(date, withDate = true) {
  const d = new Date(date.getTime() + (S.tz === 'ist' ? 330 * 60000 : 0));
  const p = (n) => String(n).padStart(2, '0');
  const t = `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}`;
  return withDate ? `${p(d.getUTCDate())} Dec ${t}` : t;
}
const fmtIso = (s, wd = true) => fmt(new Date(s), wd);
const tzName = () => (S.tz === 'ist' ? 'IST' : 'UTC');

/* ---------- data ---------- */
async function api(path, opts) {
  const r = await fetch(path, opts);
  const j = await r.json();
  if (!r.ok) throw new Error(j.error || r.statusText);
  return j;
}

async function load() {
  S.d = await api('/api/results');
  S.rows = {};
  S.d.timeline.cells.forEach((c, i) => (S.rows[c] = S.d.timeline.rows[i]));
  S.meta = {};
  S.d.cells.forEach((c) => (S.meta[c.cell_id] = c));
  S.sites = {};
  S.d.cells.forEach((c) => (S.sites[c.site_id] = S.sites[c.site_id] || []).push(c.cell_id));
  S.mwBySite = {};
  S.d.maintenance.forEach((m) => (S.mwBySite[m.site_id] = S.mwBySite[m.site_id] || []).push(m));
  if (!S.iv) S.iv = S.d.incidents.find((i) => !i.planned)?.start_iv ?? 0;
  renderAll();
  const health = await api('/api/health').catch(() => ({}));
  if (health.mode === 'static') { const b = $('#rerun'); b.disabled = true; b.textContent = 'Read-only deploy'; b.title = 'This copy is pre-computed. Run `python3 server.py` locally to re-run the pipeline.'; }
  const note = await api('/api/handover');
  S.note = note.text;
  $('#note').textContent = note.text;
}

function renderAll() {
  const d = S.d;
  $('#ref').textContent = d.handover_ref;
  $('#sub').textContent = `${d.summary.cells} cells · ${d.summary.sites} sites · ${fmtIso(d.window.start_utc)} → ${fmtIso(d.window.end_utc)} ${tzName()} · generated ${fmtIso(d.generated_at)}`;
  renderAnswers();
  renderNights();
  renderIncidents();
  renderMaintenance();
  renderLegend();
  buildTiles();
  drawHeat();
  setIv(S.iv);
  renderTraffic();
  renderSleeping();
  renderQuality();
}

/* ---------- answers ---------- */
function renderAnswers() {
  const a = S.d.answers, s = S.d.summary;
  const tiles = [
    ['A1', 'Clean readings', a.A1_clean_readings.toLocaleString('en-US'), `${s.missing_readings} expected rows never arrived`],
    ['A2', 'Total traffic', `${a.A2_total_traffic_gb.toLocaleString('en-US', { minimumFractionDigits: 2 })} GB`, Object.entries(s.traffic_by_vendor_gb).map(([v, g]) => `${v} ${Math.round(g).toLocaleString('en-US')}`).join(' · ')],
    ['A3', 'Unplanned incidents', a.A3_unplanned_incidents, `+ ${s.incidents_planned} planned · ${s.down_blips} one-interval blips`],
    ['A4', 'Mean PRB', `${a.A4_mean_prb_pct.toFixed(2)} %`, `${s.prb_mean_unscaled_pct}% if CHARLIE were not rescaled`],
    ['A5', 'Sleeping cells', a.A5_sleeping_cells.split(',').filter(Boolean).length, a.A5_sleeping_cells.split(',').join(', ')],
  ];
  $('#answers').innerHTML = tiles.map(([k, t, v, d]) => `
    <div class="tile"><div class="k"><span>${esc(t)}</span><b>${k}</b></div>
    <div class="v">${esc(v)}</div><div class="d">${esc(d)}</div></div>`).join('');
}

/* ---------- incidents ---------- */
function typeBadge(i) {
  return i.planned
    ? `<span class="badge"><span class="dot" style="background:${STATUS.M.color}"></span>Planned · ${esc(i.ticket)}</span>`
    : `<span class="badge"><span class="dot" style="background:${STATUS.I.color}"></span>Unplanned</span>`;
}
const vend = (v) => `<span class="vend"><i style="background:${VENDOR[v]}"></i>${esc(v)}</span>`;

function renderIncidents() {
  let list = S.d.incidents;
  if (S.incFilter === 'planned') list = list.filter((i) => i.planned);
  if (S.incFilter === 'unplanned') list = list.filter((i) => !i.planned);
  const q = S.incSearch.trim().toLowerCase();
  if (S.night !== 'any') list = list.filter((i) => i.night === S.night);
  if (q) list = list.filter((i) => [i.id, i.site_id, i.vendor, i.cluster, ...i.cells].join(' ').toLowerCase().includes(q));
  const head = `<tr><th>ID</th><th>Site</th><th>Cells down</th><th>Vendor</th><th>Cluster</th><th>Start ${tzName()}</th><th>End</th><th class="num">Minutes</th><th>Type</th><th class="num">Est. GB not carried</th></tr>`;
  const rows = list.map((i) => `<tr class="click" data-inc="${i.id}">
      <td class="mono">${i.id}</td><td class="mono">${esc(i.site_id)}</td>
      <td class="mono">${i.whole_site ? 'all 3' : (i.cells.length > 1 ? 'cells ' : 'cell ') + i.cells.map((c) => c.split('-')[1]).join(', ')}</td>
      <td>${vend(i.vendor)}</td><td>${esc(i.cluster)}</td>
      <td class="mono">${fmtIso(i.start_utc)}</td><td class="mono">${fmtIso(i.end_utc, false)}</td>
      <td class="num">${i.duration_min}</td><td>${typeBadge(i)}</td><td class="num">${i.est_traffic_lost_gb.toFixed(2)}</td></tr>`).join('');
  $('#incTable').innerHTML = head + (rows || `<tr><td colspan="10" class="empty">No incidents match.</td></tr>`);
  $('#incTable').querySelectorAll('tr[data-inc]').forEach((tr) => tr.addEventListener('click', () => openIncident(tr.dataset.inc)));
  const b = S.d.blips;
  $('#blipSummary').textContent = `${b.length} single-interval blips (avail_sec = 0 for one interval only — not incidents)`;
  $('#blips').innerHTML = b.map((x) => `<span data-cell="${x.cell_id}" title="${x.start_utc}">${x.cell_id} · ${fmtIso(x.start_utc)}</span>`).join('');
  $('#blips').querySelectorAll('span').forEach((s) => s.addEventListener('click', () => openCell(s.dataset.cell)));
}

function renderNights() {
  const s = S.d.summary, nights = s.nights || [];
  const sel = $('#nightSel');
  sel.innerHTML = `<option value="any">Any time (48 h)</option>` + nights.slice().reverse().map((n) =>
    `<option value="${n}" ${S.night === n ? 'selected' : ''}>Night ${n}${n === s.last_night ? ' · last night' : ''}</option>`).join('');
  sel.value = S.night;
  $('#nights').innerHTML = nights.slice().reverse().map((n) => {
    const inn = S.d.incidents.filter((i) => i.night === n), un = inn.filter((i) => !i.planned);
    return `<div class="night ${S.night === n ? 'on' : ''}" data-night="${n}">
      <div class="t">${n === s.last_night ? 'Last night' : 'Night before'} · ${n} · 18:00–06:00 IST</div>
      <div class="n">${un.length} unplanned<small>${inn.length - un.length} planned · ${un.reduce((a, i) => a + i.duration_min, 0)} min down in total</small></div>
      <div class="s">${un.map((i) => i.site_id).join(' · ') || 'quiet night'}</div></div>`;
  }).join('');
  $('#nights').querySelectorAll('.night').forEach((el) => el.addEventListener('click', () => { S.night = S.night === el.dataset.night ? 'any' : el.dataset.night; renderNights(); renderIncidents(); }));
}

function renderMaintenance() {
  const head = `<tr><th>Ticket</th><th>Site</th><th>Activity</th><th>Window ${tzName()}</th><th>Outcome</th></tr>`;
  $('#mwTable').innerHTML = head + S.d.maintenance.map((m) => `<tr class="click" data-site="${m.site_id}">
    <td class="mono">${m.ticket}</td><td class="mono">${m.site_id}</td><td>${esc(m.activity)}</td>
    <td class="mono">${fmtIso(m.start_utc)} → ${fmtIso(m.end_utc, false)}</td>
    <td>${m.incidents.length ? `<span class="badge"><span class="dot" style="background:${STATUS.M.color}"></span>outage seen · ${m.incidents.join(', ')}</span>` : '<span class="badge">no outage seen</span>'}</td></tr>`).join('');
  $('#mwTable').querySelectorAll('tr[data-site]').forEach((tr) => tr.addEventListener('click', () => {
    const inc = S.d.incidents.find((i) => i.site_id === tr.dataset.site);
    if (inc) openIncident(inc.id); else openCell(S.sites[tr.dataset.site][0]);
  }));
}

/* ---------- heat map ---------- */
function renderLegend() {
  $('#legend').innerHTML = Object.entries(STATUS).map(([, s]) => `<span><i style="background:${s.color};${s.color === '#111111' ? 'outline:1px solid #444' : ''}"></i>${s.label}</span>`).join('') +
    `<span><i style="background:none;outline:1px dashed ${css('--warning')}"></i>Approved maintenance window</span>`;
}

function heatRows() {
  const cells = S.d.timeline.cells;
  if (!S.onlyProblems) return cells;
  const sitesWithProblems = new Set(cells.filter((c) => [...S.rows[c]].some((ch) => PROBLEM.has(ch))).map((c) => S.meta[c].site_id));
  Object.keys(S.mwBySite).forEach((s) => sitesWithProblems.add(s));
  return cells.filter((c) => sitesWithProblems.has(S.meta[c].site_id));
}

const HEAT = { left: 86, bottom: 22, gap: 8 };
function drawHeat() {
  const cv = $('#heat');
  const rows = heatRows();
  const rowH = S.onlyProblems ? 9 : 2;
  const n = S.d.window.intervals;
  const W = cv.parentElement.clientWidth;
  // layout: cluster blocks separated by a gap
  const layout = []; let y = 0, prevCl = null;
  rows.forEach((c) => {
    const cl = S.meta[c].cluster;
    if (cl !== prevCl) { if (prevCl !== null) y += HEAT.gap; layout.push({ cluster: cl, y, rows: [] }); prevCl = cl; }
    layout[layout.length - 1].rows.push({ c, y });
    y += rowH;
  });
  const H = y + HEAT.bottom;
  const dpr = window.devicePixelRatio || 1;
  cv.width = W * dpr; cv.height = H * dpr; cv.style.height = H + 'px';
  const g = cv.getContext('2d');
  g.setTransform(dpr, 0, 0, dpr, 0, 0);
  g.clearRect(0, 0, W, H);
  const plotW = W - HEAT.left - 4;
  const cw = plotW / n;
  // paint each row from an offscreen 1px-per-interval image
  const off = document.createElement('canvas'); off.width = n; off.height = rows.length;
  const og = off.getContext('2d'); const img = og.createImageData(n, rows.length);
  const rgb = {}; for (const [k, s] of Object.entries(STATUS)) rgb[k] = hex(s.color);
  rows.forEach((c, r) => { const s = S.rows[c]; for (let i = 0; i < n; i++) { const [R, G, B] = rgb[s[i]] || [255, 0, 255]; const o = (r * n + i) * 4; img.data[o] = R; img.data[o + 1] = G; img.data[o + 2] = B; img.data[o + 3] = 255; } });
  og.putImageData(img, 0, 0);
  g.imageSmoothingEnabled = false;
  let r0 = 0;
  layout.forEach((blk) => {
    const k = blk.rows.length;
    g.drawImage(off, 0, r0, n, k, HEAT.left, blk.y, plotW, k * rowH - (rowH > 4 ? 0 : 0));
    if (rowH > 4) { g.fillStyle = css('--surface'); blk.rows.forEach((_, j) => g.fillRect(HEAT.left, blk.y + (j + 1) * rowH - 1, plotW, 1)); }
    g.fillStyle = css('--ink-2'); g.font = '11px system-ui'; g.textBaseline = 'middle';
    if (rowH > 4) blk.rows.forEach((rw) => { g.fillStyle = PROBLEM_ROW(rw.c) ? css('--ink') : css('--ink-2'); g.font = '10px ui-monospace, monospace'; g.fillText(rw.c, 4, rw.y + rowH / 2); });
    else { g.fillText(blk.cluster, 4, blk.y + k * rowH / 2); }
    r0 += k;
  });
  // maintenance windows
  g.setLineDash([3, 2]); g.strokeStyle = css('--warning'); g.lineWidth = 1;
  layout.forEach((blk) => {
    const bySite = {};
    blk.rows.forEach((rw) => { const s = S.meta[rw.c].site_id; (bySite[s] = bySite[s] || []).push(rw.y); });
    Object.entries(bySite).forEach(([site, ys]) => (S.mwBySite[site] || []).forEach((m) => {
      const a = (Date.parse(m.start_utc) - start()) / ivMs(), b = (Date.parse(m.end_utc) - start()) / ivMs();
      const x0 = HEAT.left + a * cw, x1 = HEAT.left + b * cw;
      g.strokeRect(x0 + .5, Math.min(...ys) - .5, x1 - x0, Math.max(...ys) - Math.min(...ys) + rowH);
    }));
  });
  g.setLineDash([]);
  // selected incident
  if (S.selInc) {
    const inc = S.d.incidents.find((i) => i.id === S.selInc);
    const ys = layout.flatMap((b) => b.rows).filter((rw) => S.meta[rw.c].site_id === inc?.site_id).map((rw) => rw.y);
    if (ys.length) { g.strokeStyle = '#fff'; g.lineWidth = 1.5; g.strokeRect(HEAT.left + inc.start_iv * cw - 3, Math.min(...ys) - 3, (inc.end_iv - inc.start_iv + 1) * cw + 6, Math.max(...ys) - Math.min(...ys) + rowH + 6); }
  }
  // time axis (every 3 hours on the chosen clock)
  g.fillStyle = css('--ink-2'); g.font = '11px system-ui'; g.textBaseline = 'top'; g.strokeStyle = css('--axis'); g.lineWidth = 1;
  const off0 = S.tz === 'ist' ? 330 / S.d.window.interval_min : 0;
  for (let i = 0; i <= n; i++) {
    if (((i + off0) % 36) !== 0) continue;
    const x = HEAT.left + i * cw;
    g.beginPath(); g.moveTo(x + .5, y); g.lineTo(x + .5, y + 4); g.stroke();
    const lbl = fmt(ivDate(i), ((i + off0) % 288) === 0);
    g.fillText(lbl, Math.min(x - 14, W - 70), y + 6);
  }
  S.heat = { layout, rowH, cw, H: y, rows };
  drawCursor();
}
const PROBLEM_ROW = (c) => [...S.rows[c]].some((ch) => PROBLEM.has(ch));
function hex(h) { const v = parseInt(h.slice(1), 16); return [(v >> 16) & 255, (v >> 8) & 255, v & 255]; }

function drawCursor() {
  const cv = $('#heat'); const g = cv.getContext('2d'); const h = S.heat; if (!h) return;
  // redraw cursor on an overlay canvas to keep the base cheap
  let ov = $('#heatCursor');
  if (!ov) { ov = document.createElement('canvas'); ov.id = 'heatCursor'; ov.style.cssText = 'position:absolute;left:0;top:0;pointer-events:none;width:100%'; cv.parentElement.appendChild(ov); }
  const dpr = window.devicePixelRatio || 1;
  ov.width = cv.width; ov.height = cv.height; ov.style.height = cv.style.height;
  const o = ov.getContext('2d'); o.setTransform(dpr, 0, 0, dpr, 0, 0);
  const x = HEAT.left + (S.iv + .5) * h.cw;
  o.strokeStyle = 'rgba(255,255,255,.85)'; o.lineWidth = 1; o.beginPath(); o.moveTo(x, 0); o.lineTo(x, h.H); o.stroke();
}

function heatHit(ev) {
  const h = S.heat; const r = $('#heat').getBoundingClientRect();
  const x = ev.clientX - r.left, y = ev.clientY - r.top;
  const iv = Math.floor((x - HEAT.left) / h.cw);
  if (iv < 0 || iv >= S.d.window.intervals) return null;
  for (const b of h.layout) for (const rw of b.rows) if (y >= rw.y && y < rw.y + h.rowH) return { c: rw.c, iv };
  return null;
}

function cellStatusTip(c, iv) {
  const m = S.meta[c]; const st = STATUS[S.rows[c][iv]];
  const inc = S.d.incidents.find((i) => i.cells.includes(c) && iv >= i.start_iv && iv <= i.end_iv);
  return `<b>${c}</b> · ${m.vendor} · ${m.band_mhz} MHz · ${m.cluster}<br>${fmt(ivDate(iv))}–${fmt(ivDate(iv + 1), false)} ${tzName()}<br>
    <span class="row"><i style="background:${st.color}"></i>${st.ico} ${st.label}</span>${inc ? `<br>${inc.id} ${inc.planned ? '(planned, ' + inc.ticket + ')' : '(unplanned)'}` : ''}<br><span style="color:var(--ink-2)">click for cell detail</span>`;
}

/* ---------- time scrubber + site tiles ---------- */
function buildTiles() {
  const byCl = {};
  S.d.cells.forEach((c) => { (byCl[c.cluster] = byCl[c.cluster] || {}); (byCl[c.cluster][c.site_id] = byCl[c.cluster][c.site_id] || []).push(c.cell_id); });
  $('#tiles').innerHTML = Object.keys(byCl).sort().map((cl) => `<div class="cluster"><h4>${cl}</h4><div class="sites">${Object.keys(byCl[cl]).sort().map((s) =>
    `<div class="site" data-site="${s}">${byCl[cl][s].sort().map((c) => `<i data-c="${c}"></i>`).join('')}</div>`).join('')}</div></div>`).join('');
  S.tileEls = [...$('#tiles').querySelectorAll('i[data-c]')];
  S.siteEls = [...$('#tiles').querySelectorAll('.site')];
  $('#tiles').querySelectorAll('.site').forEach((el) => {
    el.addEventListener('mousemove', (e) => showTip(e, S.sites[el.dataset.site].map((c) => cellStatusTip(c, S.iv).split('<br><span style')[0]).join('<hr style="border:0;border-top:1px solid #333">')));
    el.addEventListener('mouseleave', hideTip);
    el.addEventListener('click', () => { const inc = S.d.incidents.find((i) => i.site_id === el.dataset.site && S.iv >= i.start_iv - 6 && S.iv <= i.end_iv + 6); inc ? openIncident(inc.id) : openCell(S.sites[el.dataset.site][0]); });
  });
}

function setIv(iv) {
  const n = S.d.window.intervals;
  S.iv = Math.max(0, Math.min(n - 1, iv));
  $('#slider').value = S.iv;
  const counts = {}; let tot = 0;
  S.tileEls.forEach((el) => { const ch = S.rows[el.dataset.c][S.iv]; counts[ch] = (counts[ch] || 0) + 1; el.style.background = STATUS[ch].color; });
  const t = ivDate(S.iv).getTime();
  S.siteEls.forEach((el) => el.classList.toggle('mw', (S.mwBySite[el.dataset.site] || []).some((m) => Date.parse(m.start_utc) <= t && t < Date.parse(m.end_utc))));
  for (const v in S.d.traffic_gb_per_interval) tot += S.d.traffic_gb_per_interval[v][S.iv];
  $('#scrubTime').textContent = `${fmt(ivDate(S.iv))} – ${fmt(ivDate(S.iv + 1), false)} ${tzName()}  ·  interval ${S.iv + 1}/${n}`;
  const active = S.d.incidents.filter((i) => S.iv >= i.start_iv && S.iv <= i.end_iv);
  $('#snapStats').innerHTML = Object.entries(STATUS).filter(([k]) => counts[k]).map(([k, s]) =>
    `<div><span><span style="color:${s.color}" class="status-ico">${s.ico}</span> ${s.label}</span><span>${counts[k]}</span></div>`).join('') +
    `<div><span>Network traffic this interval</span><span>${tot.toFixed(1)} GB</span></div>` +
    `<div><span>Active incidents</span><span>${active.map((i) => i.id).join(', ') || '—'}</span></div>`;
  drawCursor();
}

function togglePlay() {
  if (S.playing) { clearInterval(S.playing); S.playing = null; $('#play').textContent = '▶ Play'; return; }
  $('#play').textContent = '❚❚ Pause';
  S.playing = setInterval(() => { if (S.iv >= S.d.window.intervals - 1) S.iv = -1; setIv(S.iv + 1); }, 70);
}

/* ---------- charts ---------- */
function agg(arr, k, mode) {
  if (k === 1) return arr.slice();
  const out = [];
  for (let i = 0; i < arr.length; i += k) {
    const part = arr.slice(i, i + k).filter((x) => x !== null && x !== undefined);
    out.push(part.length ? (mode === 'mean' ? part.reduce((a, b) => a + b, 0) / part.length : part.reduce((a, b) => a + b, 0)) : null);
  }
  return out;
}

/* Generic SVG line chart with crosshair tooltip. One y axis only. */
function lineChart(el, o) {
  const W = el.clientWidth || 800, H = o.height || 220, m = { l: 52, r: 14, t: 10, b: 24 };
  const n = o.series[0].values.length;
  const all = o.series.flatMap((s) => s.values).filter((v) => v !== null);
  const ymax = niceMax(Math.max(o.ymin ?? 0, ...all) * 1.05);
  const X = (i) => m.l + (i + .5) * (W - m.l - m.r) / n;
  const Y = (v) => H - m.b - (v / ymax) * (H - m.t - m.b);
  const ticks = 4;
  let s = `<svg viewBox="0 0 ${W} ${H}" height="${H}" role="img" aria-label="${esc(o.label || '')}">`;
  (o.bands || []).forEach((b) => { s += `<rect x="${X(b.s) - (W - m.l - m.r) / n / 2}" y="${m.t}" width="${Math.max(2, (b.e - b.s + 1) * (W - m.l - m.r) / n)}" height="${H - m.t - m.b}" fill="${b.color}" opacity="${b.opacity ?? .18}"/>`; });
  for (let i = 0; i <= ticks; i++) { const v = ymax * i / ticks; const y = Y(v); s += `<line class="${i ? 'gl' : 'ax'}" x1="${m.l}" x2="${W - m.r}" y1="${y}" y2="${y}"/><text x="${m.l - 6}" y="${y + 4}" text-anchor="end">${o.yFmt(v)}</text>`; }
  (o.xTicks || []).forEach(([i, lbl]) => { s += `<text x="${X(i)}" y="${H - 6}" text-anchor="middle">${lbl}</text>`; });
  o.series.forEach((sr) => {
    let d = ''; let pen = false;
    sr.values.forEach((v, i) => { if (v === null) { pen = false; return; } d += `${pen ? 'L' : 'M'}${X(i).toFixed(1)},${Y(v).toFixed(1)}`; pen = true; });
    s += `<path d="${d}" fill="none" stroke="${sr.color}" stroke-width="${sr.width || 2}" ${sr.dash ? 'stroke-dasharray="4 3"' : ''} stroke-linejoin="round" stroke-linecap="round"/>`;
  });
  (o.marks || []).forEach((mk) => { s += `<line x1="${X(mk.i)}" x2="${X(mk.i)}" y1="${H - m.b}" y2="${H - m.b + 5}" stroke="${mk.color}" stroke-width="2"/>`; });
  s += `<line class="cross" id="x" x1="0" x2="0" y1="${m.t}" y2="${H - m.b}" visibility="hidden"/>`;
  o.series.forEach((sr, k) => { s += `<circle data-k="${k}" r="4" fill="${sr.color}" stroke="${css('--surface')}" stroke-width="2" visibility="hidden"/>`; });
  s += `<rect x="${m.l}" y="0" width="${W - m.l - m.r}" height="${H}" fill="transparent"/></svg>`;
  el.innerHTML = s;
  const svg = el.querySelector('svg'), hit = svg.lastElementChild, cross = svg.querySelector('#x'), dots = svg.querySelectorAll('circle');
  hit.addEventListener('mousemove', (e) => {
    const r = svg.getBoundingClientRect(); const px = (e.clientX - r.left) * W / r.width;
    const i = Math.max(0, Math.min(n - 1, Math.floor((px - m.l) / ((W - m.l - m.r) / n))));
    cross.setAttribute('x1', X(i)); cross.setAttribute('x2', X(i)); cross.setAttribute('visibility', 'visible');
    dots.forEach((dt, k) => { const v = o.series[k].values[i]; if (v === null) { dt.setAttribute('visibility', 'hidden'); return; } dt.setAttribute('cx', X(i)); dt.setAttribute('cy', Y(v)); dt.setAttribute('visibility', 'visible'); });
    showTip(e, `<div>${o.xTip(i)}</div>` + o.series.map((sr) => `<div class="row"><i style="background:${sr.color}"></i>${esc(sr.name)} <b style="margin-left:auto">${sr.values[i] === null ? '—' : o.yFmt(sr.values[i], true)}</b></div>`).join('') + (o.extraTip ? o.extraTip(i) : ''));
  });
  hit.addEventListener('mouseleave', () => { cross.setAttribute('visibility', 'hidden'); dots.forEach((d) => d.setAttribute('visibility', 'hidden')); hideTip(); });
  if (o.onClick) hit.addEventListener('click', (e) => { const r = svg.getBoundingClientRect(); const px = (e.clientX - r.left) * W / r.width; o.onClick(Math.floor((px - m.l) / ((W - m.l - m.r) / n))); });
}
function niceMax(v) { if (!(v > 0)) return 1; const p = 10 ** Math.floor(Math.log10(v)); for (const k of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (k * p >= v) return k * p; return 10 * p; }

function timeTicks(k) {
  const n = S.d.window.intervals; const out = []; const off0 = S.tz === 'ist' ? 330 / S.d.window.interval_min : 0;
  for (let i = 0; i < n; i++) if ((i + off0) % 72 === 0) out.push([i / k, fmt(ivDate(i), (i + off0) % 288 === 0)]);
  return out;
}

function renderTraffic() {
  const k = S.res; const d = S.d;
  const vendors = Object.keys(d.traffic_gb_per_interval);
  const per = vendors.map((v) => agg(d.traffic_gb_per_interval[v], k, 'sum'));
  const total = per[0].map((_, i) => per.reduce((a, s) => a + (s[i] || 0), 0));
  const series = [{ name: 'All cells', color: css('--ink'), values: total }, ...vendors.map((v, j) => ({ name: v, color: VENDOR[v], values: per[j] }))];
  $('#trafficLegend').innerHTML = series.map((s) => `<span><i class="line" style="background:${s.color}"></i>${s.name}</span>`).join('') +
    `<span><i style="background:${STATUS.I.color};width:3px"></i>unplanned incident start</span>`;
  const unit = k === 1 ? 'GB per 5 min' : 'GB per hour';
  lineChart($('#trafficChart'), {
    label: `Traffic, ${unit}`, series, height: 240, xTicks: timeTicks(k),
    yFmt: (v, full) => (full ? v.toFixed(1) + ' GB' : (v >= 1000 ? (v / 1000).toFixed(1) + 'k' : v.toFixed(0))),
    xTip: (i) => `${fmt(ivDate(i * k))}–${fmt(ivDate((i + 1) * k), false)} ${tzName()} · ${unit}`,
    marks: d.incidents.filter((x) => !x.planned).map((x) => ({ i: Math.floor(x.start_iv / k), color: STATUS.I.color })),
    onClick: (i) => { setIv(i * k); document.getElementById('map').scrollIntoView(); },
  });
  const prb = vendors.map((v) => {
    let vals = agg(d.prb_pct_per_interval[v], k, 'mean');
    if (S.rawPrb && d.quality.prb_scales[v].scale !== 1) vals = vals.map((x) => (x === null ? null : x / d.quality.prb_scales[v].scale));
    return { name: v + (S.rawPrb && d.quality.prb_scales[v].scale !== 1 ? ' (as reported)' : ''), color: VENDOR[v], values: vals };
  });
  lineChart($('#prbChart'), {
    label: 'PRB utilisation by vendor', series: prb, height: 180, xTicks: timeTicks(k), ymin: 1,
    yFmt: (v, full) => (full ? v.toFixed(2) + ' %' : v.toFixed(0)),
    xTip: (i) => `${fmt(ivDate(i * k))} ${tzName()} · mean PRB`,
  });
}

/* ---------- sleeping ---------- */
function renderSleeping() {
  const c = S.d.config.sleeping;
  $('#sleepMethod').innerHTML = `Method: a cell is a suspect when, for at least <b>${c.min_run_intervals} intervals (${c.min_run_intervals * S.d.window.interval_min} min)</b>, it reports itself available (<code>avail_sec &gt; 0</code>) yet carries <b>0 bytes</b> and has <b>0 connected users</b>, while the same cell at the same time of day on the other day carried ≥ ${c.baseline_min_volume_bytes / 1e6} MB and ≥ ${c.baseline_min_rrc} users per interval (±${c.smooth_slots} slot). Cells that are quiet at the same time every day never meet the "normally busy" test. Missing rows neither break nor extend a silent stretch.`;
  $('#sleepCards').innerHTML = S.d.sleeping.map((s, k) => `
    <div class="card">
      <div class="card-head"><h3>☾ ${s.cell_id}</h3><span class="badge"><span class="dot" style="background:${STATUS.S.color}"></span>${s.confidence} confidence</span></div>
      <div class="meta">${vend(s.vendor)} · ${s.band_mhz} MHz · ${s.cluster} · site ${s.site_id}</div>
      <div class="ev">
        <div><span>Silent</span><span class="mono">${fmtIso(s.start_utc)}–${fmtIso(s.end_utc, false)}</span></div>
        <div><span>Duration</span><span>${s.silent_minutes} min</span></div>
        <div><span>Avail reported</span><span>${s.avg_avail_sec} / 300 s</span></div>
        <div><span>Users now / usual</span><span>${s.rrc_total} / ${s.usual_rrc_avg} avg</span></div>
        <div><span>Traffic now / usual</span><span>${s.traffic_gb} / ${s.usual_traffic_gb} GB</span></div>
        <div><span>Sibling cells</span><span>${s.siblings_traffic_ratio}× usual</span></div>
      </div>
      <div class="legend"><span><i class="line" style="background:${css('--accent')}"></i>this day (MB / 5 min)</span><span><i class="dash"></i>same time other day</span><span><i style="background:${STATUS.S.color};opacity:.5"></i>silent stretch</span></div>
      <div class="chart" id="sl${k}"></div>
      <p class="why">Siblings on the same tower carried normal traffic, so the area was not empty — this cell stopped serving while still claiming to be up.</p>
      <button class="chip" data-cell="${s.cell_id}">Open cell</button>
    </div>`).join('') || '<div class="empty">No sleeping cells found.</div>';
  S.d.sleeping.forEach((s, k) => {
    lineChart($('#sl' + k), {
      label: `${s.cell_id} traffic`, height: 130,
      series: [{ name: 'other day', color: css('--ink-2'), values: s.series_usual_mb, dash: true, width: 1.5 }, { name: 'this day', color: css('--accent'), values: s.series_today_mb }],
      bands: [{ s: s.start_iv - s.day_start_iv, e: s.end_iv - s.day_start_iv, color: STATUS.S.color, opacity: .25 }],
      yFmt: (v, full) => (full ? v.toFixed(1) + ' MB' : v.toFixed(0)),
      xTicks: [0, 72, 144, 216].map((i) => [i, fmt(ivDate(s.day_start_iv + i), false)]),
      xTip: (i) => `${fmt(ivDate(s.day_start_iv + i))} ${tzName()}`,
    });
  });
  $('#sleepCards').querySelectorAll('button[data-cell]').forEach((b) => b.addEventListener('click', () => openCell(b.dataset.cell)));
  const near = S.d.sleeping_near_misses;
  $('#near').innerHTML = near.length ? `<table><tr><th>Cell</th><th>Silent intervals</th><th>From</th><th>Usual users</th></tr>${near.map((x) => `<tr><td class="mono">${x.cell_id}</td><td>${x.silent_intervals}</td><td class="mono">${fmtIso(x.start_utc)}</td><td>${x.usual_rrc_avg}</td></tr>`).join('')}</table>`
    : `<p class="hint">None. The next-longest silent stretch in a normally busy slot is under 3 intervals, so the 5 suspects stand clear of the noise.</p>`;
}

/* ---------- quality ---------- */
function renderQuality() {
  const q = S.d.quality, p = S.d.perf;
  $('#findings').innerHTML = q.findings.map((f) => `<div class="finding ${f.severity}"><b>${f.severity === 'dictionary' ? '⚠ Dictionary is wrong: ' : ''}${esc(f.title)}</b><p>${esc(f.detail)}</p></div>`).join('');
  const st = q.stats;
  const kv = [['Rows read', p.rows.toLocaleString('en-US')], ['Workers', p.workers], ['Ingest time', p.ingest_seconds + ' s'], ['Rows / second', p.rows_per_sec.toLocaleString('en-US')], ['Detection time', p.detect_seconds + ' s'],
    ['Duplicates dropped (R1)', st.duplicates], ['…of which counter in KiB', st.dup_kib_scaled], ['Rows later than 2 h (R2)', st.too_late], ['Counter restarts (R3)', st.restarts], ['Bad / unknown rows', st.bad_rows + st.unknown_cell + st.out_of_range], ['Peak rows held in memory', st.max_buffered_rows.toLocaleString('en-US')], ['Peak open intervals', st.max_open_intervals]];
  $('#perf').innerHTML = `<h3 style="margin-top:4px">Pipeline run</h3><div class="kv">${kv.map(([k, v]) => `<div><span>${k}</span><span>${v}</span></div>`).join('')}</div>`;
}

/* ---------- drawer: incident + cell ---------- */
function openDrawer(title, html) {
  $('#drawerTitle').innerHTML = title; $('#drawerBody').innerHTML = html;
  $('#drawer').classList.add('open'); $('#drawer').setAttribute('aria-hidden', 'false');
}
function closeDrawer() { $('#drawer').classList.remove('open'); $('#drawer').setAttribute('aria-hidden', 'true'); }

function stripCanvas(c, a, b, mwList) {
  const cv = document.createElement('canvas'); const n = b - a + 1; cv.width = n * 6; cv.height = 16;
  const g = cv.getContext('2d');
  for (let i = 0; i < n; i++) { g.fillStyle = STATUS[S.rows[c][a + i]].color; g.fillRect(i * 6, 0, 5, 16); }
  (mwList || []).forEach((m) => { const x0 = ((Date.parse(m.start_utc) - start()) / ivMs() - a) * 6, x1 = ((Date.parse(m.end_utc) - start()) / ivMs() - a) * 6; g.strokeStyle = css('--warning'); g.setLineDash([3, 2]); g.strokeRect(x0 + .5, .5, x1 - x0 - 1, 15); });
  return cv;
}

function openIncident(id) {
  const inc = S.d.incidents.find((i) => i.id === id); if (!inc) return;
  S.selInc = id; drawHeat(); setIv(inc.start_iv);
  const a = Math.max(0, inc.start_iv - 24), b = Math.min(S.d.window.intervals - 1, inc.end_iv + 24);
  const cells = S.sites[inc.site_id].slice().sort();
  const mw = S.mwBySite[inc.site_id] || [];
  openDrawer(`${inc.id} · <span class="mono">${inc.site_id}</span> ${typeBadge(inc)}`, `
    <div class="ev">
      <div><span>Start</span><span class="mono">${fmtIso(inc.start_utc)} ${tzName()}</span></div>
      <div><span>End</span><span class="mono">${fmtIso(inc.end_utc)} ${tzName()}</span></div>
      <div><span>Duration</span><span>${inc.duration_min} min</span></div>
      <div><span>Cells down</span><span>${inc.cells.length} of ${cells.length}</span></div>
      <div><span>Vendor / cluster</span><span>${inc.vendor} / ${inc.cluster}</span></div>
      <div><span>Est. traffic not carried</span><span>${inc.est_traffic_lost_gb} GB</span></div>
    </div>
    ${inc.planned ? `<p class="hint">Fully inside ${inc.ticket} (${esc(inc.activity)}), window ${mw.map((m) => fmtIso(m.start_utc) + '–' + fmtIso(m.end_utc, false)).join(', ')} ${tzName()}.</p>` :
      mw.length ? `<p class="hint">Site has a window (${mw.map((m) => m.ticket + ' ' + fmtIso(m.start_utc) + '–' + fmtIso(m.end_utc, false)).join(', ')}) but this incident is not fully inside it.</p>` : '<p class="hint">No approved maintenance window for this site.</p>'}
    <h3>Each square is 5 minutes · ${fmt(ivDate(a))} → ${fmt(ivDate(b + 1), false)} ${tzName()}</h3>
    <div id="strips"></div>
    <h3>Down runs</h3>
    <table><tr><th>Cell</th><th>From</th><th>To</th><th class="num">Intervals</th></tr>${inc.runs.map((r) => `<tr><td class="mono">${r.cell_id}</td><td class="mono">${fmtIso(r.start_utc)}</td><td class="mono">${fmtIso(r.end_utc, false)}</td><td class="num">${r.intervals}</td></tr>`).join('')}</table>
    <div style="margin-top:14px;display:flex;gap:8px;flex-wrap:wrap">${cells.map((c) => `<button class="chip" data-cell="${c}">Open ${c}</button>`).join('')}</div>`);
  const host = $('#strips');
  cells.forEach((c) => { const row = document.createElement('div'); row.className = 'strip'; row.innerHTML = `<span>${c}</span>`; row.appendChild(stripCanvas(c, a, b, mw)); host.appendChild(row); });
  $('#drawerBody').querySelectorAll('button[data-cell]').forEach((bt) => bt.addEventListener('click', () => openCell(bt.dataset.cell)));
}

async function openCell(c) {
  const j = await api('/api/cell/' + encodeURIComponent(c));
  const m = j.cell, sr = j.series || { vol_mb: [], prb: [], rrc: [] };
  const n = S.d.window.intervals;
  const counts = {}; [...j.status].forEach((ch) => (counts[ch] = (counts[ch] || 0) + 1));
  openDrawer(`<span class="mono">${c}</span>`, `
    <div class="meta">${vend(m.vendor)} · ${m.band_mhz} MHz · ${m.cluster} · site ${m.site_id} · ${m.status}${m.decommissioned_at ? ' since ' + fmtIso(m.decommissioned_at) : ''}</div>
    <div class="ev">${Object.entries(counts).map(([k, v]) => `<div><span>${STATUS[k].ico} ${STATUS[k].label}</span><span>${v}</span></div>`).join('')}
      <div><span>Traffic 48 h</span><span>${(sr.vol_mb.reduce((a, b) => a + b, 0) / 1000).toFixed(2)} GB</span></div>
      <div><span>Counter restarts</span><span>${(sr.restarts || []).length}</span></div></div>
    <h3>Status · 48 h</h3><div class="strip"><span>${c}</span></div>
    <h3>Traffic, MB per 5 min</h3><div class="chart" id="cellVol"></div>
    <h3>Connected users (rrc_conn)</h3><div class="chart" id="cellRrc"></div>
    ${j.incidents.length ? `<h3>Incidents</h3>${j.incidents.map((i) => `<button class="chip" data-inc="${i.id}">${i.id} ${fmtIso(i.start_utc)} ${i.planned ? 'planned' : 'unplanned'}</button>`).join(' ')}` : ''}
  `);
  const st = $('#drawerBody .strip'); const cv = stripCanvas(c, 0, n - 1, S.mwBySite[m.site_id]); cv.style.height = '16px'; st.appendChild(cv);
  const ticks = timeTicks(1);
  const bands = [...j.incidents.flatMap((i) => i.runs.filter((r) => r.cell_id === c).map((r) => ({ s: r.start_iv, e: r.end_iv, color: i.planned ? STATUS.M.color : STATUS.I.color, opacity: .35 }))),
    ...j.sleeping.map((s) => ({ s: s.start_iv, e: s.end_iv, color: STATUS.S.color, opacity: .3 }))];
  lineChart($('#cellVol'), { series: [{ name: 'traffic', color: VENDOR[m.vendor], values: sr.vol_mb.map((v, i) => (sr.avail[i] < 0 ? null : v)) }], height: 170, xTicks: ticks, bands,
    yFmt: (v, f) => (f ? v.toFixed(1) + ' MB' : v.toFixed(0)), xTip: (i) => `${fmt(ivDate(i))} ${tzName()} · ${STATUS[j.status[i]].label}` + (sr.avail[i] >= 0 ? ` · avail ${sr.avail[i]}s` : '') });
  lineChart($('#cellRrc'), { series: [{ name: 'users', color: css('--ink-2'), values: sr.rrc.map((v) => (v < 0 ? null : v)) }], height: 120, xTicks: ticks, bands,
    yFmt: (v, f) => (f ? v.toFixed(0) : v.toFixed(0)), xTip: (i) => `${fmt(ivDate(i))} ${tzName()}` });
  $('#drawerBody').querySelectorAll('button[data-inc]').forEach((bt) => bt.addEventListener('click', () => openIncident(bt.dataset.inc)));
}

/* ---------- tooltip ---------- */
function showTip(e, html) {
  const t = $('#tip'); t.innerHTML = html; t.style.display = 'block';
  const r = t.getBoundingClientRect();
  let x = e.clientX + 14, y = e.clientY + 14;
  if (x + r.width > innerWidth - 8) x = e.clientX - r.width - 14;
  if (y + r.height > innerHeight - 8) y = e.clientY - r.height - 14;
  t.style.left = x + 'px'; t.style.top = y + 'px';
}
function hideTip() { $('#tip').style.display = 'none'; }

/* ---------- wiring ---------- */
function wire() {
  $('#incFilters').addEventListener('click', (e) => { const b = e.target.closest('button[data-f]'); if (!b) return; S.incFilter = b.dataset.f; $('#incFilters').querySelectorAll('button').forEach((x) => x.classList.toggle('on', x === b)); renderIncidents(); });
  $('#nightSel').addEventListener('change', (e) => { S.night = e.target.value; renderNights(); renderIncidents(); });
  $('#incSearch').addEventListener('input', (e) => { S.incSearch = e.target.value; renderIncidents(); });
  $('#tz').addEventListener('change', (e) => { S.tz = e.target.value; renderAll(); });
  $('#onlyProblems').addEventListener('click', () => { S.onlyProblems = true; $('#onlyProblems').classList.add('on'); $('#allCells').classList.remove('on'); drawHeat(); });
  $('#allCells').addEventListener('click', () => { S.onlyProblems = false; $('#allCells').classList.add('on'); $('#onlyProblems').classList.remove('on'); drawHeat(); });
  $('#slider').addEventListener('input', (e) => setIv(+e.target.value));
  $('#play').addEventListener('click', togglePlay);
  $('#trafficRes').addEventListener('click', (e) => { const b = e.target.closest('button[data-r]'); if (!b) return; S.res = +b.dataset.r; $('#trafficRes').querySelectorAll('button').forEach((x) => x.classList.toggle('on', x === b)); renderTraffic(); });
  $('#rawPrb').addEventListener('change', (e) => { S.rawPrb = e.target.checked; renderTraffic(); });
  const heat = $('#heat');
  heat.addEventListener('mousemove', (e) => { const h = heatHit(e); h ? showTip(e, cellStatusTip(h.c, h.iv)) : hideTip(); });
  heat.addEventListener('mouseleave', hideTip);
  heat.addEventListener('click', (e) => { const h = heatHit(e); if (!h) return; setIv(h.iv); const inc = S.d.incidents.find((i) => i.cells.includes(h.c) && h.iv >= i.start_iv && h.iv <= i.end_iv); inc ? openIncident(inc.id) : openCell(h.c); });
  $('#drawerClose').addEventListener('click', closeDrawer);
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') closeDrawer();
    if (e.target.tagName === 'INPUT' || e.target.tagName === 'SELECT') return;
    if (e.key === 'ArrowRight') setIv(S.iv + 1);
    if (e.key === 'ArrowLeft') setIv(S.iv - 1);
  });
  $('#copyNote').addEventListener('click', async () => { await navigator.clipboard.writeText(S.note || ''); $('#copyNote').textContent = 'Copied'; setTimeout(() => ($('#copyNote').textContent = 'Copy'), 1200); });
  $('#dlNote').addEventListener('click', () => { const a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([S.note || ''], { type: 'text/markdown' })); a.download = `handover-${S.d.handover_ref}.md`; a.click(); });
  $('#rerun').addEventListener('click', async () => {
    const b = $('#rerun'); b.disabled = true; b.textContent = 'Running…';
    try { const r = await api('/api/rerun?workers=4', { method: 'POST' }); await load(); b.textContent = `Done · ${r.perf.rows_per_sec.toLocaleString('en-US')} rows/s`; }
    catch (err) { b.textContent = 'Failed: ' + err.message; }
    setTimeout(() => { if (b.textContent !== 'Read-only deploy') { b.disabled = false; b.textContent = 'Re-run pipeline'; } }, 2500);
  });
  let rt; window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => { drawHeat(); renderTraffic(); renderSleeping(); }, 150); });
}

wire();
load().catch((e) => { $('#sub').textContent = 'Could not load results: ' + e.message; });
