/* Night Shift Handover console. Plain JS, no build step.
   Three data sources share one renderer:
     results - the document produced by the Python streaming pipeline (/api/results)
     live    - the bundled feed replayed through Web Workers in this browser (engine/)
     upload  - the user's own CSV files, same in-browser engine
   Every source produces the same results document, so every panel works for all three. */
'use strict';

const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const css = (v) => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const fmtN = (x, d = 0) => Number(x).toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });

const EXTRA_VENDOR_COLORS = ['#f2a600', '#ee7fac', '#9c9c9c'];
let VENDOR = {};
const vcolor = (v) => VENDOR[v] || (VENDOR[v] = EXTRA_VENDOR_COLORS[(Object.keys(VENDOR).length - 3) % EXTRA_VENDOR_COLORS.length]);
const STATUS = {
  U: { label: 'Up', color: '', ico: '●' },
  p: { label: 'Up, partly unavailable', color: '', ico: '◐' },
  '.': { label: 'Missing row (not an outage)', color: '', ico: '?' },
  X: { label: 'Decommissioned', color: '', ico: '×' },
  ' ': { label: 'Not received yet', color: '', ico: '…' },
  d: { label: 'Down 1 interval (not an incident)', color: css('--serious'), ico: '▲' },
  I: { label: 'Down: unplanned incident', color: css('--critical'), ico: '■' },
  M: { label: 'Down: planned, inside window', color: css('--warning'), ico: '◆' },
  S: { label: 'Sleeping: up but no traffic', color: css('--sleep'), ico: '☾' },
};
const PROBLEM = new Set(['I', 'M', 'd', 'S']);

/* ---------- theme: every colour the canvas and SVG code uses is read from CSS variables ---------- */
function readThemeColors() {
  VENDOR = { ALPHA: css('--alpha'), BRAVO: css('--bravo'), CHARLIE: css('--charlie') };
  const st = { U: '--st-up', p: '--st-partial', '.': '--st-missing', X: '--st-decom', ' ': '--st-pending', d: '--serious', I: '--critical', M: '--warning', S: '--sleep' };
  for (const [k, v] of Object.entries(st)) STATUS[k].color = css(v);
}
function setTheme(t, animate = true) {
  const root = document.documentElement;
  if (animate) { root.classList.add('theming'); setTimeout(() => root.classList.remove('theming'), 300); }
  root.dataset.theme = t;
  try { localStorage.setItem('ns-theme', t); } catch { /* private mode */ }
  $('#themeBtn').textContent = t === 'light' ? '☾' : '☀';
  $('#themeBtn').title = `Switch to ${t === 'light' ? 'dark' : 'light'} theme (L)`;
  readThemeColors();
  if (S.d) { S.tilesKey = ''; renderAll(true); }
  if ($('#drawer').classList.contains('open')) { if (S.selInc) openIncident(S.selInc); }
}
readThemeColors();

const S = {
  d: null, ref: null, engine: 'server', mode: 'results', staticDeploy: false,
  tz: 'ist', incFilter: 'unplanned', sevFilter: 'any', incSearch: '', night: 'any', trustFilter: 'flagged',
  onlyProblems: true, iv: 0, playing: null, res: 12, rawPrb: false, selInc: null,
  run: null, running: false, upload: {}, rules: {}, change: null, view: 'base', apiPrefix: '/api', rulesLate: false, seenInc: new Set(), seenSleep: new Set(), freshInc: new Set(), tilesKey: '', sleepKey: '',
  triage: {}, agentHistory: [], agentOnline: false,
};
try { S.triage = JSON.parse(localStorage.getItem('ns-triage') || '{}') || {}; } catch { S.triage = {}; }
const triageKey = (i) => i.site_id + ':' + i.start_iv;
const TRIAGE_NEXT = { new: 'ack', ack: 'ticketed', ticketed: 'escalated', escalated: 'new' };
const TRIAGE_LABEL = { new: 'New', ack: 'Ack', ticketed: 'Ticketed', escalated: 'Escalated' };
function triageStatus(k) { const v = S.triage[k]; return typeof v === 'string' ? v : (v?.status || 'new'); }
function triageNote(k) { const v = S.triage[k]; return typeof v === 'string' ? '' : (v?.note || ''); }
async function syncTriageFromServer() {
  if (S.staticDeploy || S.engine !== 'server') return;
  try {
    const res = await api('/api/triage');
    if (res && res.items) { S.triage = Object.assign({}, S.triage, res.items); renderIncidents(); }
  } catch {}
}

/* ---------- time ---------- */
const start = () => Date.parse(S.d.window.start_utc);
const ivMs = () => S.d.window.interval_min * 60000;
const nIv = () => S.d.window.intervals;
const ivDate = (iv) => new Date(start() + iv * ivMs());
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
function fmt(date, withDate = true) {
  const d = new Date(date.getTime() + (S.tz === 'ist' ? 330 * 60000 : 0));
  const p = (n) => String(n).padStart(2, '0');
  const t = `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}`;
  return withDate ? `${p(d.getUTCDate())} ${MONTHS[d.getUTCMonth()]} ${t}` : t;
}
const fmtIso = (s, wd = true) => fmt(new Date(s), wd);
const tzName = () => (S.tz === 'ist' ? 'IST' : 'UTC');

/* ---------- data access ---------- */
async function api(path, opts) {
  const r = await fetch(path, opts);
  const j = await r.json();
  if (!r.ok) throw new Error(j.error || r.statusText);
  return j;
}
async function text(path) { const r = await fetch(path); if (!r.ok) throw new Error(`${path}: ${r.status}`); return r.text(); }

function setDoc(doc, engine, full = true) {
  S.d = doc; S.engine = engine;
  S.rows = {}; doc.timeline.cells.forEach((c, i) => (S.rows[c] = doc.timeline.rows[i]));
  S.meta = {}; doc.cells.forEach((c) => (S.meta[c.cell_id] = c));
  S.sites = {}; doc.cells.forEach((c) => (S.sites[c.site_id] = S.sites[c.site_id] || []).push(c.cell_id));
  S.mwBySite = {}; doc.maintenance.forEach((m) => (S.mwBySite[m.site_id] = S.mwBySite[m.site_id] || []).push(m));
  $('#slider').max = nIv() - 1;
  if (S.iv >= nIv()) S.iv = 0;
  renderAll(full);
}

/* ---------- render ---------- */
function renderAll(full = true) {
  const d = S.d;
  const src = S.engine === 'server' ? (S.view === 'change' ? 'Python pipeline · after the change request' : 'Python pipeline') : (S.mode === 'upload' ? 'your dataset · in-browser engine' : 'live replay · in-browser engine');
  $('#sub').textContent = `${d.summary.cells} cells · ${d.summary.sites} sites · ${fmtIso(d.window.start_utc)} → ${fmtIso(d.window.end_utc)} ${tzName()} · ${src}`;
  renderAnswers();
  renderNights();
  renderIncidents();
  renderMaintenance();
  renderLegend();
  buildTiles();
  drawHeat();
  setIv(S.iv);
  renderTraffic();
  const sk = d.sleeping.map((s) => s.cell_id + s.end_iv).join() + d.live;
  if (full || sk !== S.sleepKey) { renderSleeping(); S.sleepKey = sk; }
  renderQuality();
  if (window.NSRan3D) NSRan3D.syncDoc(d);
  S.note = NSCore.handoverMarkdown(d);
  $('#note').textContent = S.note;
}

function renderAnswers() {
  const a = S.d.answers, s = S.d.summary;
  const sameAsCR = S.change && S.d.change_request && (S.d.change_request.late_files || []).length && S.d.config.min_down_intervals === S.change.config.min_down_intervals;
  const refDoc = sameAsCR ? S.change : S.ref;
  const ref = refDoc && S.engine === 'browser' && !S.d.live ? refDoc.answers : null;
  const delta = (k, fmtv) => {
    if (!ref || ref[k] === a[k]) return '';
    if (typeof a[k] === 'number') { const dl = a[k] - ref[k]; return `<span class="delta" title="vs Python reference ${ref[k]}">${dl > 0 ? '+' : ''}${fmtv(dl)}</span>`; }
    return `<span class="delta" title="reference: ${esc(ref[k])}">changed</span>`;
  };
  const unit = (u) => ` <small style="font-size:14px;color:var(--ink-2)">${u}</small>`;
  const sleepers = a.A5_sleeping_cells.split(',').filter(Boolean);
  const tiles = [
    ['A1', 'Clean readings', fmtN(a.A1_clean_readings) + delta('A1_clean_readings', (x) => fmtN(x)), `${fmtN(s.missing_readings)} expected rows never arrived`, 'var(--accent)'],
    ['A2', 'Total traffic', fmtN(a.A2_total_traffic_gb, 2) + unit('GB') + delta('A2_total_traffic_gb', (x) => fmtN(x, 2)), Object.entries(s.traffic_by_vendor_gb).map(([v, g]) => `${v} ${fmtN(g)}`).join(' · '), 'var(--charlie)'],
    ['A3', 'Unplanned incidents', a.A3_unplanned_incidents + delta('A3_unplanned_incidents', (x) => x), `+ ${s.incidents_planned} planned · ${s.down_blips} one-interval blips`, 'var(--critical)'],
    ['A4', 'Mean PRB', a.A4_mean_prb_pct.toFixed(2) + unit('%') + delta('A4_mean_prb_pct', (x) => x.toFixed(2)), `${s.prb_mean_unscaled_pct ?? '—'}% if 0–1 vendors were not rescaled`, 'var(--warning)'],
    ['A5', 'Sleeping cells', sleepers.length + delta('A5_sleeping_cells'), sleepers.join(', ') || 'none found', 'var(--sleep)'],
  ];
  $('#answers').innerHTML = tiles.map(([k, t, v, d, c]) => `
    <div class="tile" style="--c:${c}"><div class="k"><span>${esc(t)}</span><b>${k}</b></div>
    <div class="v">${v}</div><div class="d">${esc(d)}</div></div>`).join('');
  $('#engineNote').textContent = S.d.live ? 'provisional — feed still arriving'
    : (S.engine === 'server' ? (S.view === 'change' ? 'Python pipeline · after the change request' : 'from the Python pipeline')
      : (S.d.change_request ? 'in-browser engine · change request applied' : 'from the in-browser engine'));
  renderNocTicker();
  renderRfRadar();
  renderRfRibbon();
  renderUspStrip();
  renderChange();
}

function renderNocTicker() {
  const bar = $('#nocTicker'), track = $('#tickerTrack'), d = S.d;
  if (!bar || !track || !d) return;
  const a = d.answers, s = d.summary;
  const p1 = d.incidents.filter((i) => !i.planned && i.severity === 'P1').map((i) => `${i.id} ${i.site_id} (${i.duration_min}m)`).join(', ') || 'none';
  const items = [
    ['var(--accent)', `${s.cells} SECTORS · ${s.sites} TOWERS`, '700 / 1800 / 2300 MHz'],
    ['var(--charlie)', 'A2 TRAFFIC', `${fmtN(a.A2_total_traffic_gb, 2)} GB carried`],
    ['var(--critical)', 'A3 UNPLANNED', `${a.A3_unplanned_incidents} incidents · P1: ${p1}`],
    ['var(--sleep)', 'A5 SLEEPING', a.A5_sleeping_cells || 'none'],
    ['var(--warning)', 'R7 DICTIONARY FIX', `PRB ${a.A4_mean_prb_pct.toFixed(2)}% (${s.prb_mean_unscaled_pct}% raw)`],
    ['var(--good)', 'TELEMETRY TRUST', `mean ${d.quality?.cell_profiles?.summary?.mean_score ?? '—'}/100`],
  ];
  const html = items.map(([c, k, v]) => `<span class="ticker-item"><i class="ticker-dot" style="background:${c}"></i><b>${esc(k)}</b><span>${esc(v)}</span></span>`).join('');
  bar.hidden = false;
  track.innerHTML = html + html;
}

function renderRfRadar() {
  const cmd = $('#rfCommand'), card = $('#rfRadarCard'), d = S.d;
  if (!cmd || !card || !d) return;
  cmd.hidden = false;
  const un = d.incidents.filter((i) => !i.planned);
  const p1 = un.find((i) => i.severity === 'P1') || un[0];
  const slp = d.sleeping[0];
  const lowCell = d.quality?.cell_profiles?.cells?.[0];
  card.innerHTML = `
    <svg class="rf-radar-svg" viewBox="0 0 88 88" aria-hidden="true">
      <circle cx="44" cy="44" r="40" fill="none" stroke="var(--grid)" stroke-width="1"/>
      <circle cx="44" cy="44" r="27" fill="none" stroke="var(--grid)" stroke-width="1" stroke-dasharray="3 3"/>
      <circle cx="44" cy="44" r="14" fill="none" stroke="var(--grid)" stroke-width="1"/>
      <line x1="44" y1="4" x2="44" y2="84" stroke="var(--grid)" stroke-width="1"/>
      <line x1="4" y1="44" x2="84" y2="44" stroke="var(--grid)" stroke-width="1"/>
      <g class="radar-sweep">
        <path d="M44,44 L44,4 A40,40 0 0,1 78,24 Z" fill="var(--charlie)" opacity="0.18"/>
        <line x1="44" y1="44" x2="44" y2="4" stroke="var(--charlie)" stroke-width="1.5" opacity="0.75"/>
      </g>
      <circle cx="44" cy="44" r="3" fill="var(--charlie)"/>
      ${p1 ? `<circle class="radar-ping" cx="62" cy="24" r="3" fill="none" stroke="var(--critical)" stroke-width="1.5"/><circle cx="62" cy="24" r="3" fill="var(--critical)"/>` : ''}
      ${slp ? `<circle cx="24" cy="61" r="3.2" fill="var(--sleep)"/>` : ''}
      ${lowCell ? `<circle cx="64" cy="62" r="2.6" fill="var(--warning)"/>` : ''}
    </svg>
    <div class="rf-radar-info">
      <div class="k">3-Sector RAN Watch</div>
      <div class="title">${d.summary.sites} Towers · ${d.summary.cells} Cells</div>
      <div class="rf-radar-pills">
        ${p1 ? `<button type="button" data-rinc="${p1.id}" title="Inspect priority incident">${esc(p1.severity || 'INC')} ${esc(p1.site_id)}</button>` : ''}
        ${slp ? `<button type="button" data-rcell="${esc(slp.cell_id)}" title="Inspect sleeping cell">☾ ${esc(slp.cell_id)}</button>` : ''}
        ${lowCell ? `<button type="button" data-rcell="${esc(lowCell.cell_id)}" title="Lowest telemetry trust">⚠ ${esc(lowCell.cell_id)}</button>` : ''}
      </div>
    </div>`;
  $$('[data-rinc]', card).forEach((b) => b.addEventListener('click', () => openIncident(b.dataset.rinc)));
  $$('[data-rcell]', card).forEach((b) => b.addEventListener('click', () => openCell(b.dataset.rcell)));
}

function renderRfRibbon() {
  const box = $('#rfRibbon'), d = S.d;
  if (!box || !d || !d.cells) return;
  const bands = { 700: { name: '700 MHz · Coverage', cells: [], down: 0, slp: 0 }, 1800: { name: '1800 MHz · Mid-Band', cells: [], down: 0, slp: 0 }, 2300: { name: '2300 MHz · TDD Cap', cells: [], down: 0, slp: 0 } };
  const incCells = new Set(d.incidents.filter((i) => !i.planned).flatMap((i) => i.cells));
  const slpCells = new Set(d.sleeping.map((s) => s.cell_id));
  d.cells.forEach((c) => {
    const b = bands[c.band_mhz];
    if (!b) return;
    b.cells.push(c.cell_id);
    if (incCells.has(c.cell_id)) b.down++;
    if (slpCells.has(c.cell_id)) b.slp++;
  });
  const colMap = { 700: 'var(--charlie)', 1800: 'var(--accent)', 2300: 'var(--sleep)' };
  const activeBands = Object.entries(bands).filter(([, b]) => b.cells.length > 0);
  if (!activeBands.length) { box.hidden = true; return; }
  box.hidden = false;
  const meanTrust = d.quality?.cell_profiles?.summary?.mean_score;
  box.innerHTML = activeBands.map(([mhz, b]) => {
    const okPct = Math.max(0, Math.round(100 * (b.cells.length - b.down - b.slp) / b.cells.length));
    return `<div class="rf-band" style="--c:${colMap[mhz] || 'var(--accent)'}">
      <div class="rf-band-top"><span>${esc(b.name)}</span><b>${b.cells.length} cells</b></div>
      <div class="rf-band-mid"><span>${b.down} outage · ${b.slp} sleeping</span><span class="mono">${okPct}% healthy</span></div>
      <div class="rf-bar"><i style="width:${okPct}%"></i></div>
    </div>`;
  }).join('') + `<div class="rf-band" style="--c:var(--good)">
    <div class="rf-band-top"><span>RAN Telemetry Health</span><b>${d.summary.sites} towers</b></div>
    <div class="rf-band-mid"><span>Mean PRB ${d.answers.A4_mean_prb_pct.toFixed(1)}%</span><span class="mono">${meanTrust != null ? meanTrust + '/100 trust' : 'live'}</span></div>
    <div class="rf-bar"><i style="width:${Math.min(100, Math.round(meanTrust ?? 90))}%"></i></div>
  </div>`;
}

function renderUspStrip() {
  const box = $('#uspStrip');
  const imp = S.d.impact, cp = S.d.quality?.cell_profiles?.summary;
  if (!imp || !cp) { box.hidden = true; return; }
  box.hidden = false;
  const sb = imp.severity_breakdown || {};
  box.innerHTML = `
    <div class="usp-card" data-jump="#broke" title="Estimated baseline shortfall (proxy, not measured subscriber loss)">
      <div class="k"><span>Est. Unplanned Shortfall</span><span>${esc(imp.confidence_label.replace(/_/g, ' '))}</span></div>
      <div class="val">${fmtN(imp.total_unplanned_shortfall_gb, 2)} <small style="font-size:12px;color:var(--ink-2)">GB proxy</small></div>
      <div class="sub">${fmtN(imp.unplanned_est_traffic_lost_gb, 2)} GB outages + ${fmtN(imp.sleeping_est_traffic_lost_gb, 2)} GB sleeping cells</div>
    </div>
    <div class="usp-card" data-jump="#broke">
      <div class="k"><span>Incident Priority Mix</span><span>rule v${esc(imp.rule_version || '1.0')}</span></div>
      <div class="val"><span class="sev P1">P1 ${sb.P1 || 0}</span> <span class="sev P2">P2 ${sb.P2 || 0}</span> <span class="sev P3">P3 ${sb.P3 || 0}</span> <span class="sev P4">P4 ${sb.P4 || 0}</span></div>
      <div class="sub">Weighted by duration, blast radius, shortfall &amp; sibling load</div>
    </div>
    <div class="usp-card" data-jump="#quality">
      <div class="k"><span>Telemetry Trust Index</span><span>${cp.total_cells} cells</span></div>
      <div class="val">${cp.mean_score} <small style="font-size:12px;color:var(--ink-2)">/ 100 mean · min ${cp.min_score}</small></div>
      <div class="sub">${cp.cells_below_95} below 95 · ${cp.cells_low_coverage} low coverage · ${cp.cells_late_rebuilt} late-rebuilt</div>
    </div>`;
  $$('#uspStrip .usp-card').forEach((el) => el.addEventListener('click', () => document.querySelector(el.dataset.jump)?.scrollIntoView()));
}

/* A6 / A7: the Python run after the change request, next to the original answers. */
function renderChange() {
  const box = $('#crRow');
  if (!S.change || !S.ref) { box.hidden = true; return; }
  box.hidden = false;
  const o = S.ref.answers, c = S.change.answers, cr = S.change.change_request || {};
  const dTraffic = c.A2_total_traffic_gb - o.A2_total_traffic_gb, dInc = c.A3_unplanned_incidents - o.A3_unplanned_incidents;
  const sign = (x, d = 0) => (x > 0 ? '+' : x < 0 ? '−' : '±') + fmtN(Math.abs(x), d);
  $('#answers2').innerHTML = [
    ['A6', 'Total traffic after the change', fmtN(c.A2_total_traffic_gb, 2) + ' <small style="font-size:14px;color:var(--ink-2)">GB</small>', `${sign(dTraffic, 2)} GB vs A2`, 'var(--charlie)'],
    ['A7', 'Unplanned incidents after the change', c.A3_unplanned_incidents, `${sign(dInc)} vs A3 · ${S.change.summary.incidents_planned} planned`, 'var(--critical)'],
  ].map(([k, t, v, d, col]) => `<div class="tile" style="--c:${col}"><div class="k"><span>${esc(t)}</span><b>${k}</b></div><div class="v">${v}</div><div class="d">${esc(d)}</div></div>`).join('');
  $('#crWhat').textContent = `${(cr.late_files || []).join(', ') || 'no late file'} · ${(cr.overrides || []).join(', ') || 'rules unchanged'}`;
  const key = (i) => i.site_id + ':' + i.start_iv;
  const before = new Map(S.ref.incidents.filter((i) => !i.planned).map((i) => [key(i), i]));
  const after = new Map(S.change.incidents.filter((i) => !i.planned).map((i) => [key(i), i]));
  const added = [...after.values()].filter((i) => !before.has(key(i)));
  const gone = [...before.values()].filter((i) => !after.has(key(i)));
  const minRun = S.change.config.min_down_intervals;
  const desc = (i) => `<span class="mono">${esc(i.site_id)}</span> ${i.whole_site ? 'whole site' : (i.cells.length > 1 ? 'cells ' : 'cell ') + i.cells.map((x) => x.split('-').pop()).join(', ')} · ${fmtIso(i.start_utc)} ${tzName()} · ${i.duration_min} min`;
  $('#crWhy').innerHTML = `<b>What changed</b><ul>
    <li><b>${cr.late_rows ?? 0}</b> late collector rows accepted (more than 2 h late, so R2 would drop them): <b>${cr.late_filled ?? 0}</b> filled gaps, <b>${cr.late_replaced ?? 0}</b> replaced a reading by R1, <b>${cr.late_ignored ?? 0}</b> lost to a higher <code>ingest_seq</code>; ${cr.late_cells ?? 0} cells rebuilt.</li>
    <li>An incident now needs <b>${minRun}</b> down intervals in a row (was ${S.ref.config.min_down_intervals}).</li>
    ${added.map((i) => `<li><span class="plus">+1</span> ${desc(i)}: an outage the offline collector had held back</li>`).join('')}
    ${gone.map((i) => `<li><span class="minus">−1</span> ${desc(i)}: ${i.duration_min / S.d.window.interval_min < minRun ? 'too short under the new rule' : 'no longer an incident'}</li>`).join('')}
    <li>Traffic <b>${sign(dTraffic, 2)} GB</b>: the filled gaps expose counter growth that a restart inside a gap had hidden, and replaced readings carry the collector's later counters.</li>
  </ul>`;
}

/* ---------- incidents ---------- */
function typeBadge(i) {
  if (i.ongoing) return `<span class="badge ongoing"><span class="dot" style="background:${STATUS.I.color}"></span>ongoing${i.planned ? ' · planned' : ''}</span>`;
  return i.planned
    ? `<span class="badge"><span class="dot" style="background:${STATUS.M.color}"></span>Planned · ${esc(i.ticket)}</span>`
    : `<span class="badge"><span class="dot" style="background:${STATUS.I.color}"></span>Unplanned</span>`;
}
const vend = (v) => `<span class="vend"><i style="background:${vcolor(v)}"></i>${esc(v)}</span>`;

function renderNights() {
  $('#minRunText').textContent = `${S.d.config.min_down_intervals}+`;
  const s = S.d.summary, nights = s.nights || [], cfg = S.d.config;
  if (S.night !== 'any' && !nights.includes(S.night)) S.night = 'any';
  $('#nightSel').innerHTML = `<option value="any">Any time</option>` + nights.slice().reverse().map((n) =>
    `<option value="${n}">Night ${n}${n === s.last_night ? ' · last night' : ''}</option>`).join('');
  $('#nightSel').value = S.night;
  const hh = (h) => String(h).padStart(2, '0') + ':00';
  $('#nights').innerHTML = nights.slice().reverse().map((n) => {
    const inn = S.d.incidents.filter((i) => i.night === n), un = inn.filter((i) => !i.planned);
    return `<div class="night ${S.night === n ? 'on' : ''}" data-night="${n}" role="button" tabindex="0">
      <div class="t">${S.d.live && n === nights[nights.length - 1] ? 'Night so far' : n === s.last_night ? 'Last night' : 'Earlier night'} · ${n} · ${hh(cfg.night_start_hour_local ?? 18)}–${hh(cfg.night_end_hour_local ?? 6)} IST</div>
      <div class="n">${un.length} unplanned<small>${inn.length - un.length} planned · ${un.reduce((a, i) => a + i.duration_min, 0)} min down in total</small></div>
      <div class="s">${un.map((i) => i.site_id).join(' · ') || 'quiet night'}</div></div>`;
  }).join('');
  $$('#nights .night').forEach((el) => el.addEventListener('click', () => { S.night = S.night === el.dataset.night ? 'any' : el.dataset.night; renderNights(); renderIncidents(); }));
}

function renderIncidents() {
  let list = S.d.incidents;
  if (S.incFilter === 'planned') list = list.filter((i) => i.planned);
  if (S.incFilter === 'unplanned') list = list.filter((i) => !i.planned);
  if (S.sevFilter !== 'any') list = list.filter((i) => i.severity === S.sevFilter);
  if (S.night !== 'any') list = list.filter((i) => i.night === S.night);
  const q = S.incSearch.trim().toLowerCase();
  if (q) list = list.filter((i) => [i.id, i.site_id, i.vendor, i.cluster, i.fingerprint || '', i.severity || '', ...i.cells].join(' ').toLowerCase().includes(q));
  const head = `<tr><th>ID</th><th>Priority</th><th>Site</th><th>Cells down</th><th>Vendor</th><th>Start ${tzName()}</th><th>End</th><th class="num">Min</th><th>Type &amp; pattern</th><th class="num">Est. GB lost</th><th>Triage</th></tr>`;
  const rows = list.map((i) => {
    const tk = triageKey(i), tr = triageStatus(tk), tNote = triageNote(tk);
    const sev = i.severity || (i.planned ? 'planned' : 'P4');
    return `<tr class="click ${S.freshInc.has(i.site_id + ':' + i.start_iv) ? 'new' : ''}" data-inc="${i.id}">
      <td class="mono">${i.id}</td>
      <td><span class="sev ${esc(sev)}" title="Priority score ${i.priority_score ?? '—'}/100">${esc(sev)}</span></td>
      <td class="mono">${esc(i.site_id)}</td>
      <td class="mono">${i.whole_site ? 'all 3' : (i.cells.length > 1 ? 'cells ' : 'cell ') + i.cells.map((c) => c.split('-').pop()).join(', ')}</td>
      <td>${vend(i.vendor)}</td>
      <td class="mono">${fmtIso(i.start_utc)}</td><td class="mono">${i.ongoing ? '…' : fmtIso(i.end_utc, false)}</td>
      <td class="num">${i.duration_min}</td>
      <td>${typeBadge(i)}${i.fingerprint ? ` <span class="fp">${esc(i.fingerprint.replace(/_/g, ' '))}</span>` : ''}</td>
      <td class="num">${i.est_traffic_lost_gb.toFixed(2)}</td>
      <td><button class="triage ${tr}" data-triage="${esc(tk)}" title="${esc(tNote || 'Cycle handover triage state')}">${TRIAGE_LABEL[tr] || esc(tr)}</button></td></tr>`;
  }).join('');
  $('#incTable').innerHTML = head + (rows || `<tr><td colspan="11" class="empty">${S.d.live ? 'Nothing yet — incidents appear here as the feed arrives.' : 'No incidents match.'}</td></tr>`);
  $$('#incTable tr[data-inc]').forEach((tr) => tr.addEventListener('click', (e) => { if (!e.target.closest('[data-triage]')) openIncident(tr.dataset.inc); }));
  $$('#incTable button[data-triage]').forEach((bt) => bt.addEventListener('click', async (e) => {
    e.stopPropagation();
    const k = bt.dataset.triage, cur = triageStatus(k), nxt = TRIAGE_NEXT[cur] || 'new';
    if (nxt === 'new') delete S.triage[k]; else S.triage[k] = { status: nxt, note: triageNote(k), updated_by: 'operator' };
    try { localStorage.setItem('ns-triage', JSON.stringify(S.triage)); } catch {}
    renderIncidents();
    if (backendAgentReady()) {
      api('/api/triage', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ key: k, status: nxt, note: triageNote(k) }) }).catch(() => {});
    }
  }));
  const b = S.d.blips;
  $('#blipSummary').textContent = `${b.length} single-interval blips (avail_sec = 0 for one interval only — not incidents)`;
  $('#blips').innerHTML = b.map((x) => `<span data-cell="${x.cell_id}" title="${x.start_utc}">${x.cell_id} · ${fmtIso(x.start_utc)}</span>`).join('');
  $$('#blips span').forEach((s) => s.addEventListener('click', () => openCell(s.dataset.cell)));
  renderLifecycleAndPatterns();
}

function renderLifecycleAndPatterns() {
  const box = $('#lifecycleBox'), lc = S.d.alert_lifecycle, pat = S.d.incident_patterns;
  if (!lc || !pat) { box.hidden = true; return; }
  box.hidden = false;
  const rep = pat.repeat_offender_sites || [];
  const vendTxt = Object.entries(pat.by_vendor || {}).map(([v, x]) => `${v}: ${x.unplanned} unplanned (${x.minutes_down} min)`).join(' · ');
  box.innerHTML = `<div class="lifecycle-row"><b>Alert lifecycle &amp; suppression:</b>
    <span>${lc.firing_unplanned} firing unplanned · ${lc.firing_sleeping} sleeping · <b>${lc.suppressed_blips}</b> blips suppressed (&lt;${lc.min_down_intervals} iv) · ${lc.suppressed_planned_maintenance} planned · ${fmtN(lc.missing_separated_from_outages)} missing separated</span></div>
    <div class="lifecycle-row"><b>Vendor mix:</b> <span class="muted">${esc(vendTxt)}</span></div>` +
    (rep.length ? `<div class="lifecycle-row"><b>Repeat / multi-event sites (click for topology):</b>${rep.slice(0, 8).map((s) =>
      `<button class="chip" data-topo="${esc(s.site_id)}">${esc(s.site_id)} (${s.unplanned_incidents} inc, ${s.blips} blip${s.sleeping_cells ? ', ' + s.sleeping_cells + ' slp' : ''})</button>`).join('')}</div>` : '');
  $$('#lifecycleBox button[data-topo]').forEach((bt) => bt.addEventListener('click', () => openTopology(bt.dataset.topo)));
}

function renderMaintenance() {
  const head = `<tr><th>Ticket</th><th>Site</th><th>Activity</th><th>Window ${tzName()}</th><th>Outcome</th></tr>`;
  $('#mwTable').innerHTML = head + (S.d.maintenance.map((m) => `<tr class="click" data-site="${m.site_id}">
    <td class="mono">${esc(m.ticket)}</td><td class="mono">${esc(m.site_id)}</td><td>${esc(m.activity)}</td>
    <td class="mono">${fmtIso(m.start_utc)} → ${fmtIso(m.end_utc, false)}</td>
    <td>${m.incidents.length ? `<span class="badge"><span class="dot" style="background:${STATUS.M.color}"></span>outage seen · ${m.incidents.join(', ')}</span>` : `<span class="badge">${esc(m.outcome)}</span>`}</td></tr>`).join('') || '<tr><td colspan="5" class="empty">No maintenance windows.</td></tr>');
  $$('#mwTable tr[data-site]').forEach((tr) => tr.addEventListener('click', () => {
    const inc = S.d.incidents.find((i) => i.site_id === tr.dataset.site);
    if (inc) openIncident(inc.id); else if (S.sites[tr.dataset.site]) openCell(S.sites[tr.dataset.site][0]);
  }));
}

/* ---------- heat map ---------- */
function renderLegend() {
  const keys = Object.keys(STATUS).filter((k) => k !== ' ' || S.d.live);
  $('#legend').innerHTML = keys.map((k) => `<span><i style="background:${STATUS[k].color};${k === 'X' || k === ' ' ? 'outline:1px solid ' + css('--st-outline') : ''}"></i>${STATUS[k].label}</span>`).join('') +
    `<span><i style="background:none;outline:1px dashed ${css('--warning')}"></i>Approved maintenance window</span>`;
}
function heatRows() {
  const cells = S.d.timeline.cells;
  if (!S.onlyProblems) return cells;
  const sites = new Set(cells.filter((c) => PROBLEM_ROW(c)).map((c) => S.meta[c].site_id));
  Object.keys(S.mwBySite).forEach((s) => sites.add(s));
  return cells.filter((c) => sites.has(S.meta[c].site_id));
}
const PROBLEM_ROW = (c) => { const r = S.rows[c]; for (let i = 0; i < r.length; i++) if (PROBLEM.has(r[i])) return true; return false; };
function hex(h) { const v = parseInt(h.slice(1), 16); return [(v >> 16) & 255, (v >> 8) & 255, v & 255]; }
const HEAT = { left: 86, bottom: 22, gap: 8 };

function drawHeat() {
  const cv = $('#heat');
  const rows = heatRows();
  const rowH = S.onlyProblems ? 9 : 2;
  const n = nIv();
  const W = cv.parentElement.clientWidth;
  const layout = []; let y = 0, prevCl = null;
  rows.forEach((c) => {
    const cl = S.meta[c].cluster;
    if (cl !== prevCl) { if (prevCl !== null) y += HEAT.gap; layout.push({ cluster: cl, y, rows: [] }); prevCl = cl; }
    layout[layout.length - 1].rows.push({ c, y }); y += rowH;
  });
  if (!rows.length) y = 40;
  const H = y + HEAT.bottom, dpr = window.devicePixelRatio || 1;
  cv.width = W * dpr; cv.height = H * dpr; cv.style.height = H + 'px';
  const g = cv.getContext('2d'); g.setTransform(dpr, 0, 0, dpr, 0, 0); g.clearRect(0, 0, W, H);
  const plotW = W - HEAT.left - 4, cw = plotW / n;
  if (!rows.length) { g.fillStyle = css('--ink-2'); g.font = '13px system-ui'; g.fillText('No problem sites yet.', HEAT.left, 24); }
  else {
    const off = document.createElement('canvas'); off.width = n; off.height = rows.length;
    const og = off.getContext('2d'), img = og.createImageData(n, rows.length);
    const rgb = {}; for (const [k, s] of Object.entries(STATUS)) rgb[k] = hex(s.color);
    rows.forEach((c, r) => { const s = S.rows[c]; for (let i = 0; i < n; i++) { const [R, G, B] = rgb[s[i]] || [255, 0, 255]; const o = (r * n + i) * 4; img.data[o] = R; img.data[o + 1] = G; img.data[o + 2] = B; img.data[o + 3] = 255; } });
    og.putImageData(img, 0, 0);
    g.imageSmoothingEnabled = false;
    let r0 = 0;
    layout.forEach((blk) => {
      const k = blk.rows.length;
      g.drawImage(off, 0, r0, n, k, HEAT.left, blk.y, plotW, k * rowH);
      if (rowH > 4) { g.fillStyle = css('--surface'); blk.rows.forEach((_, j) => g.fillRect(HEAT.left, blk.y + (j + 1) * rowH - 1, plotW, 1)); }
      g.textBaseline = 'middle';
      if (rowH > 4) blk.rows.forEach((rw) => { g.fillStyle = PROBLEM_ROW(rw.c) ? css('--ink') : css('--ink-2'); g.font = '10px ui-monospace, monospace'; g.fillText(rw.c, 4, rw.y + rowH / 2); });
      else { g.fillStyle = css('--ink-2'); g.font = '11px system-ui'; g.fillText(blk.cluster, 4, blk.y + k * rowH / 2); }
      r0 += k;
    });
    g.setLineDash([3, 2]); g.strokeStyle = css('--warning'); g.lineWidth = 1;
    layout.forEach((blk) => {
      const bySite = {}; blk.rows.forEach((rw) => { const s = S.meta[rw.c].site_id; (bySite[s] = bySite[s] || []).push(rw.y); });
      Object.entries(bySite).forEach(([site, ys]) => (S.mwBySite[site] || []).forEach((m) => {
        const a = (Date.parse(m.start_utc) - start()) / ivMs(), b = (Date.parse(m.end_utc) - start()) / ivMs();
        g.strokeRect(HEAT.left + a * cw + .5, Math.min(...ys) - .5, (b - a) * cw, Math.max(...ys) - Math.min(...ys) + rowH);
      }));
    });
    g.setLineDash([]);
    if (S.selInc) {
      const inc = S.d.incidents.find((i) => i.id === S.selInc);
      const ys = layout.flatMap((b) => b.rows).filter((rw) => S.meta[rw.c].site_id === inc?.site_id).map((rw) => rw.y);
      if (ys.length) { g.strokeStyle = css('--ink'); g.lineWidth = 1.5; g.strokeRect(HEAT.left + inc.start_iv * cw - 3, Math.min(...ys) - 3, (inc.end_iv - inc.start_iv + 1) * cw + 6, Math.max(...ys) - Math.min(...ys) + rowH + 6); }
    }
  }
  g.fillStyle = css('--ink-2'); g.font = '11px system-ui'; g.textBaseline = 'top'; g.strokeStyle = css('--axis'); g.lineWidth = 1;
  const spd = 1440 / S.d.window.interval_min, off0 = S.tz === 'ist' ? 330 / S.d.window.interval_min : 0, every = spd / 8;
  const startOff = Math.round((start() / ivMs()) % spd);
  for (let i = 0; i <= n; i++) {
    if (((i + off0 + startOff) % every) !== 0) continue;
    const x = HEAT.left + i * cw;
    g.beginPath(); g.moveTo(x + .5, y); g.lineTo(x + .5, y + 4); g.stroke();
    g.fillText(fmt(ivDate(i), ((i + off0 + startOff) % spd) === 0), Math.min(x - 14, W - 70), y + 6);
  }
  S.heat = { layout, rowH, cw, H: y, rows };
  drawCursor();
}

function drawCursor() {
  const cv = $('#heat'), h = S.heat; if (!h) return;
  let ov = $('#heatCursor');
  if (!ov) { ov = document.createElement('canvas'); ov.id = 'heatCursor'; ov.style.cssText = 'position:absolute;left:0;top:0;pointer-events:none;width:100%'; cv.parentElement.appendChild(ov); }
  const dpr = window.devicePixelRatio || 1;
  ov.width = cv.width; ov.height = cv.height; ov.style.height = cv.style.height;
  const o = ov.getContext('2d'); o.setTransform(dpr, 0, 0, dpr, 0, 0);
  const x = HEAT.left + (S.iv + .5) * h.cw;
  o.strokeStyle = css('--cursor'); o.lineWidth = 1; o.beginPath(); o.moveTo(x, 0); o.lineTo(x, h.H); o.stroke();
  if (S.d.live && S.d.edge < nIv()) { const ex = HEAT.left + S.d.edge * h.cw; o.strokeStyle = css('--critical'); o.setLineDash([4, 3]); o.beginPath(); o.moveTo(ex, 0); o.lineTo(ex, h.H); o.stroke(); }
}

function heatHit(ev) {
  const h = S.heat; const r = $('#heat').getBoundingClientRect();
  const x = ev.clientX - r.left, y = ev.clientY - r.top;
  const iv = Math.floor((x - HEAT.left) / h.cw);
  if (iv < 0 || iv >= nIv()) return null;
  for (const b of h.layout) for (const rw of b.rows) if (y >= rw.y && y < rw.y + h.rowH) return { c: rw.c, iv };
  return null;
}
function cellStatusTip(c, iv, hintClick = true) {
  const m = S.meta[c], st = STATUS[S.rows[c][iv]] || STATUS['.'];
  const inc = S.d.incidents.find((i) => i.cells.includes(c) && iv >= i.start_iv && iv <= i.end_iv);
  return `<b>${c}</b> · ${esc(m.vendor)} · ${m.band_mhz} MHz · ${esc(m.cluster)}<br>${fmt(ivDate(iv))}–${fmt(ivDate(iv + 1), false)} ${tzName()}<br>
    <span class="row"><i style="background:${st.color}"></i>${st.ico} ${st.label}</span>${inc ? `<br>${inc.id} ${inc.planned ? '(planned, ' + inc.ticket + ')' : '(unplanned)'}` : ''}${hintClick ? '<br><span style="color:var(--ink-2)">click for detail</span>' : ''}`;
}

/* ---------- time scrubber + site tiles ---------- */
function buildTiles() {
  const key = S.d.timeline.cells.join();
  if (key === S.tilesKey) return;
  S.tilesKey = key;
  const byCl = {};
  S.d.cells.forEach((c) => { (byCl[c.cluster] = byCl[c.cluster] || {}); (byCl[c.cluster][c.site_id] = byCl[c.cluster][c.site_id] || []).push(c.cell_id); });
  const ncl = Object.keys(byCl).length;
  $('#tiles').style.gridTemplateColumns = `repeat(${Math.min(8, Math.max(1, ncl))}, minmax(0, 1fr))`;
  $('#tiles').innerHTML = Object.keys(byCl).sort().map((cl) => `<div class="cluster"><h4>${esc(cl)}</h4><div class="sites">${Object.keys(byCl[cl]).sort().map((s) =>
    `<div class="site" data-site="${esc(s)}">${byCl[cl][s].sort().map((c) => `<i data-c="${esc(c)}"></i>`).join('')}</div>`).join('')}</div></div>`).join('');
  S.tileEls = $$('#tiles i[data-c]'); S.siteEls = $$('#tiles .site');
  S.siteEls.forEach((el) => {
    el.addEventListener('mousemove', (e) => showTip(e, S.sites[el.dataset.site].map((c) => cellStatusTip(c, S.iv, false)).join('<hr style="border:0;border-top:1px solid #333">')));
    el.addEventListener('mouseleave', hideTip);
    el.addEventListener('click', () => { const inc = S.d.incidents.find((i) => i.site_id === el.dataset.site && S.iv >= i.start_iv - 6 && S.iv <= i.end_iv + 6); inc ? openIncident(inc.id) : openCell(S.sites[el.dataset.site][0]); });
  });
}

function setIv(iv) {
  const n = nIv();
  S.iv = Math.max(0, Math.min(n - 1, iv));
  $('#slider').value = S.iv;
  const counts = {}; let tot = 0;
  S.tileEls.forEach((el) => { const ch = S.rows[el.dataset.c][S.iv]; counts[ch] = (counts[ch] || 0) + 1; el.style.background = (STATUS[ch] || STATUS['.']).color; });
  const t = ivDate(S.iv).getTime();
  S.siteEls.forEach((el) => el.classList.toggle('mw', (S.mwBySite[el.dataset.site] || []).some((m) => Date.parse(m.start_utc) <= t && t < Date.parse(m.end_utc))));
  for (const v in S.d.traffic_gb_per_interval) tot += S.d.traffic_gb_per_interval[v][S.iv] || 0;
  $('#scrubTime').textContent = `${fmt(ivDate(S.iv))} – ${fmt(ivDate(S.iv + 1), false)} ${tzName()}  ·  interval ${S.iv + 1}/${n}`;
  const active = S.d.incidents.filter((i) => S.iv >= i.start_iv && S.iv <= i.end_iv);
  $('#snapStats').innerHTML = Object.keys(STATUS).filter((k) => counts[k]).map((k) =>
    `<div><span><span style="color:${STATUS[k].color}" class="status-ico">${STATUS[k].ico}</span> ${STATUS[k].label}</span><span>${counts[k]}</span></div>`).join('') +
    `<div><span>Network traffic this interval</span><span>${tot.toFixed(1)} GB</span></div>` +
    `<div><span>Active incidents</span><span>${active.map((i) => i.id).join(', ') || '—'}</span></div>`;
  drawCursor();
  if (window.NSRan3D) NSRan3D.syncIv(S.iv);
}
function togglePlay() {
  if (S.playing) { clearInterval(S.playing); S.playing = null; $('#play').textContent = '▶ Play'; return; }
  $('#play').textContent = '❚❚ Pause';
  S.playing = setInterval(() => { if (S.iv >= nIv() - 1) S.iv = -1; setIv(S.iv + 1); }, 70);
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
function niceMax(v) { if (!(v > 0)) return 1; const p = 10 ** Math.floor(Math.log10(v)); for (const k of [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10]) if (k * p >= v) return k * p; return 10 * p; }

/* Generic SVG line chart with crosshair tooltip. One y axis only. */
function lineChart(el, o) {
  const W = el.clientWidth || 800, H = o.height || 220, m = { l: 52, r: 14, t: 10, b: 24 };
  const n = o.series[0].values.length;
  const all = o.series.flatMap((s) => s.values).filter((v) => v !== null);
  const ymax = niceMax(Math.max(o.ymin ?? 0, ...all) * 1.05);
  const X = (i) => m.l + (i + .5) * (W - m.l - m.r) / n;
  const Y = (v) => H - m.b - (v / ymax) * (H - m.t - m.b);
  let s = `<svg viewBox="0 0 ${W} ${H}" height="${H}" role="img" aria-label="${esc(o.label || '')}">`;
  (o.bands || []).forEach((b) => { s += `<rect x="${X(b.s) - (W - m.l - m.r) / n / 2}" y="${m.t}" width="${Math.max(2, (b.e - b.s + 1) * (W - m.l - m.r) / n)}" height="${H - m.t - m.b}" fill="${b.color}" opacity="${b.opacity ?? .18}"/>`; });
  for (let i = 0; i <= 4; i++) { const v = ymax * i / 4, y = Y(v); s += `<line class="${i ? 'gl' : 'ax'}" x1="${m.l}" x2="${W - m.r}" y1="${y}" y2="${y}"/><text x="${m.l - 6}" y="${y + 4}" text-anchor="end">${o.yFmt(v)}</text>`; }
  (o.xTicks || []).forEach(([i, lbl]) => { s += `<text x="${X(i)}" y="${H - 6}" text-anchor="middle">${lbl}</text>`; });
  o.series.forEach((sr) => {
    let d = '', pen = false;
    sr.values.forEach((v, i) => { if (v === null) { pen = false; return; } d += `${pen ? 'L' : 'M'}${X(i).toFixed(1)},${Y(v).toFixed(1)}`; pen = true; });
    s += `<path d="${d}" fill="none" stroke="${sr.color}" stroke-width="${sr.width || 2}" ${sr.dash ? 'stroke-dasharray="4 3"' : ''} stroke-linejoin="round" stroke-linecap="round"/>`;
  });
  (o.marks || []).forEach((mk) => { s += `<line x1="${X(mk.i)}" x2="${X(mk.i)}" y1="${H - m.b}" y2="${H - m.b + 5}" stroke="${mk.color}" stroke-width="2"/>`; });
  s += `<line class="cross" id="x" x1="0" x2="0" y1="${m.t}" y2="${H - m.b}" visibility="hidden"/>`;
  o.series.forEach((sr, k) => { s += `<circle data-k="${k}" r="4" fill="${sr.color}" stroke="${css('--surface')}" stroke-width="2" visibility="hidden"/>`; });
  s += `<rect x="${m.l}" y="0" width="${W - m.l - m.r}" height="${H}" fill="transparent"/></svg>`;
  el.innerHTML = s;
  const svg = el.querySelector('svg'), hit = svg.lastElementChild, cross = svg.querySelector('#x'), dots = svg.querySelectorAll('circle');
  const idx = (e) => { const r = svg.getBoundingClientRect(); const px = (e.clientX - r.left) * W / r.width; return Math.max(0, Math.min(n - 1, Math.floor((px - m.l) / ((W - m.l - m.r) / n)))); };
  hit.addEventListener('mousemove', (e) => {
    const i = idx(e);
    cross.setAttribute('x1', X(i)); cross.setAttribute('x2', X(i)); cross.setAttribute('visibility', 'visible');
    dots.forEach((dt, k) => { const v = o.series[k].values[i]; if (v === null) { dt.setAttribute('visibility', 'hidden'); return; } dt.setAttribute('cx', X(i)); dt.setAttribute('cy', Y(v)); dt.setAttribute('visibility', 'visible'); });
    showTip(e, `<div>${o.xTip(i)}</div>` + o.series.map((sr) => `<div class="row"><i style="background:${sr.color}"></i>${esc(sr.name)} <b style="margin-left:auto">${sr.values[i] === null ? '—' : o.yFmt(sr.values[i], true)}</b></div>`).join(''));
  });
  hit.addEventListener('mouseleave', () => { cross.setAttribute('visibility', 'hidden'); dots.forEach((d) => d.setAttribute('visibility', 'hidden')); hideTip(); });
  if (o.onClick) hit.addEventListener('click', (e) => o.onClick(idx(e)));
}
function timeTicks(k) {
  const n = nIv(), out = [], spd = 1440 / S.d.window.interval_min, off0 = S.tz === 'ist' ? 330 / S.d.window.interval_min : 0;
  const startOff = Math.round((start() / ivMs()) % spd);
  for (let i = 0; i < n; i++) if ((i + off0 + startOff) % (spd / 4) === 0) out.push([i / k, fmt(ivDate(i), (i + off0 + startOff) % spd === 0)]);
  return out;
}

function renderTraffic() {
  const k = S.res, d = S.d;
  const vendors = Object.keys(d.traffic_gb_per_interval);
  if (!vendors.length) return;
  const cut = (arr) => (d.live ? arr.map((x, i) => (i < d.edge ? x : null)) : arr);
  const per = vendors.map((v) => agg(cut(d.traffic_gb_per_interval[v]), k, 'sum'));
  const total = per[0].map((_, i) => (per.every((s) => s[i] === null) ? null : per.reduce((a, s) => a + (s[i] || 0), 0)));
  const series = [{ name: 'All cells', color: css('--ink'), values: total }, ...vendors.map((v, j) => ({ name: v, color: vcolor(v), values: per[j] }))];
  $('#trafficLegend').innerHTML = series.map((s) => `<span><i class="line" style="background:${s.color}"></i>${esc(s.name)}</span>`).join('') +
    `<span><i style="background:${STATUS.I.color};width:3px"></i>unplanned incident start</span>`;
  const unit = k === 1 ? 'GB per 5 min' : 'GB per hour';
  lineChart($('#trafficChart'), {
    label: `Traffic, ${unit}`, series, height: 240, xTicks: timeTicks(k),
    yFmt: (v, full) => (full ? v.toFixed(1) + ' GB' : (v >= 1000 ? (v / 1000).toFixed(1) + 'k' : v.toFixed(0))),
    xTip: (i) => `${fmt(ivDate(i * k))}–${fmt(ivDate((i + 1) * k), false)} ${tzName()} · ${unit}`,
    marks: d.incidents.filter((x) => !x.planned).map((x) => ({ i: Math.floor(x.start_iv / k), color: STATUS.I.color })),
    onClick: (i) => { $('#follow').checked = false; setIv(i * k); document.getElementById('map').scrollIntoView(); },
  });
  const prb = vendors.map((v) => {
    let vals = agg(cut(d.prb_pct_per_interval[v]), k, 'mean');
    const sc = (d.quality.prb_scales[v] || {}).scale || 1;
    if (S.rawPrb && sc !== 1) vals = vals.map((x) => (x === null ? null : x / sc));
    return { name: v + (S.rawPrb && sc !== 1 ? ' (as reported)' : ''), color: vcolor(v), values: vals };
  });
  lineChart($('#prbChart'), { label: 'PRB utilisation by vendor', series: prb, height: 180, xTicks: timeTicks(k), ymin: 1,
    yFmt: (v, full) => (full ? v.toFixed(2) + ' %' : v.toFixed(0)), xTip: (i) => `${fmt(ivDate(i * k))} ${tzName()} · mean PRB` });
}

/* ---------- sleeping ---------- */
function renderSleeping() {
  const c = S.d.config.sleeping;
  $('#sleepMethod').innerHTML = `A cell is a suspect when, for at least <b>${c.min_run_intervals} intervals (${c.min_run_intervals * S.d.window.interval_min} min)</b>, it reports itself available (<code>avail_sec &gt; 0</code>) yet carries <b>0 bytes</b> and has <b>0 connected users</b>, while the same cell at the same time of day on the other day carried ≥ ${c.baseline_min_volume_bytes / 1e6} MB and ≥ ${c.baseline_min_rrc} users per interval (±${c.smooth_slots} slot). Cells that are quiet at the same time every day never pass the "normally busy" test.`;
  $('#sleepCards').innerHTML = S.d.sleeping.map((s, k) => `
    <div class="card">
      <div class="card-head"><h3>☾ ${esc(s.cell_id)}</h3>${s.ongoing ? `<span class="badge ongoing"><span class="dot" style="background:${STATUS.S.color}"></span>still silent</span>` : `<span class="badge"><span class="dot" style="background:${STATUS.S.color}"></span>${s.confidence} confidence</span>`}</div>
      <div class="meta">${vend(s.vendor)} · ${s.band_mhz} MHz · ${esc(s.cluster)} · site ${esc(s.site_id)}</div>
      <div class="ev">
        <div><span>Silent</span><span class="mono">${fmtIso(s.start_utc)}–${fmtIso(s.end_utc, false)}</span></div>
        <div><span>Duration</span><span>${s.silent_minutes} min</span></div>
        <div><span>Avail reported</span><span>${s.avg_avail_sec} / ${S.d.window.interval_min * 60} s</span></div>
        <div><span>Users now / usual</span><span>${s.rrc_total} / ${s.usual_rrc_avg} avg</span></div>
        <div><span>Traffic now / usual</span><span>${s.traffic_gb} / ${s.usual_traffic_gb} GB</span></div>
        <div><span>Sibling cells</span><span>${s.siblings_traffic_ratio ?? '—'}× usual</span></div>
        <div><span>Call attempts now / usual</span><span>${s.call_attempts_total ?? 0} / ${s.usual_call_attempts_avg ?? '—'} avg</span></div>
        <div><span>Cell trust score</span><span>${s.cell_quality_score ?? '—'} / 100</span></div>
      </div>
      <div class="legend"><span><i class="line" style="background:${css('--accent')}"></i>this day (MB / 5 min)</span><span><i class="dash"></i>same time other day</span><span><i style="background:${STATUS.S.color};opacity:.5"></i>silent stretch</span></div>
      <div class="chart" id="sl${k}"></div>
      <p class="why">Siblings on the same tower carried their normal traffic, so the area was not empty — this cell stopped serving while still claiming to be up.</p>
      <button class="chip" data-cell="${esc(s.cell_id)}">Open cell →</button>
    </div>`).join('') || `<div class="empty">${S.d.live ? 'No sleeping cells yet — they need a full silent stretch and the other day to compare with.' : 'No sleeping cells found.'}</div>`;
  S.d.sleeping.forEach((s, k) => {
    lineChart($('#sl' + k), { label: `${s.cell_id} traffic`, height: 130,
      series: [{ name: 'other day', color: css('--ink-2'), values: s.series_usual_mb, dash: true, width: 1.5 }, { name: 'this day', color: css('--accent'), values: s.series_today_mb }],
      bands: [{ s: s.start_iv - s.day_start_iv, e: s.end_iv - s.day_start_iv, color: STATUS.S.color, opacity: .25 }],
      yFmt: (v, full) => (full ? v.toFixed(1) + ' MB' : v.toFixed(0)),
      xTicks: [0, 72, 144, 216].filter((i) => i < s.series_today_mb.length).map((i) => [i, fmt(ivDate(s.day_start_iv + i), false)]),
      xTip: (i) => `${fmt(ivDate(s.day_start_iv + i))} ${tzName()}` });
  });
  $$('#sleepCards button[data-cell]').forEach((b) => b.addEventListener('click', () => openCell(b.dataset.cell)));
  const near = S.d.sleeping_near_misses;
  $('#near').innerHTML = near.length ? `<table><tr><th>Cell</th><th>Silent intervals</th><th>From</th><th>Usual users</th></tr>${near.map((x) => `<tr><td class="mono">${esc(x.cell_id)}</td><td>${x.silent_intervals}</td><td class="mono">${fmtIso(x.start_utc)}</td><td>${x.usual_rrc_avg}</td></tr>`).join('')}</table>`
    : `<p class="hint">None: no other cell has even 3 silent intervals in a row in a slot where it is normally busy.</p>`;
}

/* ---------- quality ---------- */
function renderQuality() {
  const q = S.d.quality, p = S.d.perf;
  const mk = q.multi_kpi;
  const mkHtml = mk ? `<div class="finding"><b>Multi-KPI robust screening (${esc(mk.metric)})</b><p>${esc(mk.note)}</p></div>` : '';
  $('#findings').innerHTML = q.findings.map((f) => `<div class="finding ${f.severity}"><b>${f.severity === 'dictionary' ? '⚠ Dictionary is wrong: ' : ''}${esc(f.title)}</b><p>${esc(f.detail)}</p></div>`).join('') + mkHtml;
  const st = q.stats;
  const kv = [['Engine', p.engine || 'Python (multiprocessing)'], ['Rows read', fmtN(p.rows)], ['Workers', p.workers], ['Ingest time', p.ingest_seconds + ' s'], ['Rows / second', fmtN(p.rows_per_sec)], ['Detection time', p.detect_seconds + ' s'],
    ['Duplicates dropped (R1)', fmtN(st.duplicates)], ['…of which counter in KiB', fmtN(st.dup_kib_scaled)], ['Rows later than 2 h (R2)', st.too_late], ['Counter restarts (R3)', st.restarts], ['Bad / unknown / out-of-window rows', st.bad_rows + st.unknown_cell + st.out_of_range], ['Peak rows held in memory', fmtN(st.max_buffered_rows)], ['Peak open intervals', st.max_open_intervals]];
  if (S.ref && S.engine === 'browser') kv.push(['Python reference run', `${fmtN(S.ref.perf.rows_per_sec)} rows/s · ${S.ref.perf.workers} workers`]);
  $('#perf').innerHTML = `<h3 style="margin-top:4px">Pipeline run</h3><div class="kv">${kv.map(([k, v]) => `<div><span>${k}</span><span>${esc(v)}</span></div>`).join('')}</div>`;
  renderTrustProfiles();
}

function renderTrustProfiles() {
  const cp = S.d.quality?.cell_profiles;
  const sec = $('#trustSection');
  if (!cp || !cp.cells || !cp.cells.length) { sec.hidden = true; return; }
  sec.hidden = false;
  const s = cp.summary;
  $('#trustSummary').textContent = `Mean ${s.mean_score}/100 (min ${s.min_score}) · ${s.cells_below_95} below 95 · ${s.cells_low_coverage} low coverage · ${s.cells_with_restarts} with counter resets · ${s.cells_late_rebuilt} late-rebuilt. ${s.note}`;
  let list = cp.cells;
  if (S.trustFilter === 'flagged') list = list.filter((c) => c.quality_score < 95 || c.flags.includes('low_coverage') || c.flags.includes('late_rebuilt'));
  else if (S.trustFilter !== 'all') list = list.filter((c) => c.flags.includes(S.trustFilter));
  const shown = list.slice(0, 30);
  const head = `<tr><th>Cell</th><th>Site</th><th>Vendor</th><th class="num">Trust</th><th class="num">Coverage</th><th class="num">Conflicts (KiB)</th><th class="num">Restarts</th><th class="num">Late</th><th>Flags</th></tr>`;
  const rows = shown.map((c) => `<tr class="click" data-tcell="${esc(c.cell_id)}">
    <td class="mono">${esc(c.cell_id)}</td><td class="mono">${esc(c.site_id)}</td><td>${vend(c.vendor)}</td>
    <td class="num mono">${c.quality_score.toFixed(2)}</td>
    <td class="num mono">${(c.coverage_ratio * 100).toFixed(1)}%</td>
    <td class="num">${c.dup_value_conflicts} (${c.dup_kib_scaled})</td>
    <td class="num">${c.restarts}</td>
    <td class="num">${c.late_filled + c.late_replaced}</td>
    <td>${c.flags.map((f) => `<span class="flag-pill ${['low_coverage', 'counter_reset'].includes(f) ? 'warn' : ''}">${esc(f.replace(/_/g, ' '))}</span>`).join('')}</td>
  </tr>`).join('');
  $('#trustTable').innerHTML = head + (rows || `<tr><td colspan="9" class="empty">No cells match this trust filter.</td></tr>`) +
    (list.length > shown.length ? `<tr><td colspan="9" class="muted small">Showing lowest ${shown.length} of ${list.length} matching cells.</td></tr>` : '');
  $$('#trustTable tr[data-tcell]').forEach((tr) => tr.addEventListener('click', () => openCell(tr.dataset.tcell)));
}

/* ---------- drawers: incident + cell ---------- */
function openDrawer(title, html) {
  $('#drawerTitle').innerHTML = title; $('#drawerBody').innerHTML = html;
  closePanel('rules'); closePanel('copilot'); $('#drawer').classList.add('open'); $('#drawer').setAttribute('aria-hidden', 'false');
}
function closeDrawer() { $('#drawer').classList.remove('open'); $('#drawer').setAttribute('aria-hidden', 'true'); }
function stripCanvas(c, a, b, mwList) {
  const cv = document.createElement('canvas'); const n = b - a + 1; cv.width = n * 6; cv.height = 16;
  const g = cv.getContext('2d');
  for (let i = 0; i < n; i++) { g.fillStyle = (STATUS[S.rows[c][a + i]] || STATUS['.']).color; g.fillRect(i * 6, 0, 5, 16); }
  (mwList || []).forEach((m) => { const x0 = ((Date.parse(m.start_utc) - start()) / ivMs() - a) * 6, x1 = ((Date.parse(m.end_utc) - start()) / ivMs() - a) * 6; g.strokeStyle = css('--warning'); g.setLineDash([3, 2]); g.strokeRect(x0 + .5, .5, x1 - x0 - 1, 15); });
  return cv;
}
function openIncident(id) {
  const inc = S.d.incidents.find((i) => i.id === id); if (!inc) return;
  S.selInc = id; $('#follow').checked = false; drawHeat(); setIv(inc.start_iv);
  if (window.NSRan3D) NSRan3D.focusSite(inc.site_id);
  const a = Math.max(0, inc.start_iv - 24), b = Math.min(nIv() - 1, inc.end_iv + 24);
  const cells = S.sites[inc.site_id].slice().sort(), mw = S.mwBySite[inc.site_id] || [];
  const ep = inc.evidence_pack, sc = inc.severity_components || {}, sev = inc.severity || (inc.planned ? 'planned' : 'P4');
  const epHtml = ep ? `<div class="ev-pack">
      <div class="panel-head"><b>Evidence Pack · rule v${esc(ep.rule_version)}</b>
        <button class="chip" id="dlEvidence">⤓ Download Evidence JSON</button></div>
      <div class="bars">
        <div class="bar"><span>Duration</span><b>+${sc.duration_pts ?? 0}</b></div>
        <div class="bar"><span>Blast radius</span><b>+${sc.blast_radius_pts ?? 0}</b></div>
        <div class="bar"><span>Traffic risk</span><b>+${sc.traffic_at_risk_pts ?? 0}</b></div>
        <div class="bar"><span>Sibling uplift</span><b>+${sc.sibling_uplift_pts ?? 0}</b></div>
      </div>
      <div class="ev">
        <div><span>Fingerprint</span><span class="mono">${esc(inc.fingerprint || '—')}</span></div>
        <div><span>Priority score</span><span class="mono">${inc.priority_score ?? '—'} / 100 (${esc(sev)})</span></div>
        <div><span>Sibling traffic ratio</span><span>${ep.sibling_context?.siblings_traffic_ratio ?? '—'}× usual (PRB ${ep.sibling_context?.siblings_prb_avg_pct ?? '—'}%)</span></div>
        <div><span>Call attempts / drops</span><span>${ep.call_kpi_context?.observed_call_attempts ?? 0} att · ${ep.call_kpi_context?.observed_drop_calls ?? 0} drops (usual ${ep.call_kpi_context?.usual_call_attempts ?? 0})</span></div>
        <div><span>Restarts near window</span><span>${(ep.telemetry_quality?.restarts_near_window || []).length}</span></div>
        <div><span>Late intervals in window</span><span>${(ep.telemetry_quality?.late_intervals_in_window || []).length}</span></div>
      </div>
      <ul>${(ep.limitations || []).map((l) => `<li>${esc(l)}</li>`).join('')}</ul>
    </div>` : '';
  openDrawer(`${inc.id} · <span class="mono">${esc(inc.site_id)}</span> ${typeBadge(inc)} <span class="sev ${esc(sev)}">${esc(sev)}</span>`, `
    <div class="ev">
      <div><span>Start</span><span class="mono">${fmtIso(inc.start_utc)} ${tzName()}</span></div>
      <div><span>End</span><span class="mono">${inc.ongoing ? 'ongoing' : fmtIso(inc.end_utc) + ' ' + tzName()}</span></div>
      <div><span>Duration</span><span>${inc.duration_min} min${inc.ongoing ? ' so far' : ''}</span></div>
      <div><span>Cells down</span><span>${inc.cells.length} of ${cells.length}</span></div>
      <div><span>Vendor / cluster</span><span>${esc(inc.vendor)} / ${esc(inc.cluster)}</span></div>
      <div><span>Est. traffic not carried</span><span>${inc.est_traffic_lost_gb} GB</span></div>
    </div>
    ${inc.planned ? `<p class="hint">Fully inside ${esc(inc.ticket)} (${esc(inc.activity)}), window ${mw.map((m) => fmtIso(m.start_utc) + '–' + fmtIso(m.end_utc, false)).join(', ')} ${tzName()}.</p>` :
      mw.length ? `<p class="hint">Site has a window (${mw.map((m) => esc(m.ticket) + ' ' + fmtIso(m.start_utc) + '–' + fmtIso(m.end_utc, false)).join(', ')}) but this incident is not fully inside it.</p>` : '<p class="hint">No approved maintenance window for this site.</p>'}
    <h3>Each square is 5 minutes · ${fmt(ivDate(a))} → ${fmt(ivDate(b + 1), false)} ${tzName()}</h3>
    <div id="strips"></div>
    <h3>Down runs</h3>
    <table><tr><th>Cell</th><th>From</th><th>To</th><th class="num">Intervals</th></tr>${inc.runs.map((r) => `<tr><td class="mono">${esc(r.cell_id)}</td><td class="mono">${fmtIso(r.start_utc)}</td><td class="mono">${fmtIso(r.end_utc, false)}</td><td class="num">${r.intervals}</td></tr>`).join('')}</table>
    ${epHtml}
    <div style="margin-top:14px;display:flex;gap:8px;flex-wrap:wrap">${cells.map((c) => `<button class="chip" data-cell="${esc(c)}">Open ${esc(c)}</button>`).join('')}<button class="chip" id="openIncTopo">Site topology →</button></div>`);
  const host = $('#strips');
  cells.forEach((c) => { const row = document.createElement('div'); row.className = 'strip'; row.innerHTML = `<span>${esc(c)}</span>`; row.appendChild(stripCanvas(c, a, b, mw)); host.appendChild(row); });
  $$('#drawerBody button[data-cell]').forEach((bt) => bt.addEventListener('click', () => openCell(bt.dataset.cell)));
  const topoBt = $('#openIncTopo'); if (topoBt) topoBt.addEventListener('click', () => openTopology(inc.site_id));
  const dlEv = $('#dlEvidence');
  if (dlEv) dlEv.addEventListener('click', () => {
    const payload = { handover_ref: S.d.handover_ref || 'NOC-8239', incident_id: inc.id, site_id: inc.site_id, severity: inc.severity, priority_score: inc.priority_score, fingerprint: inc.fingerprint, severity_components: inc.severity_components, planned: inc.planned, ticket: inc.ticket, start_utc: inc.start_utc, end_utc: inc.end_utc, duration_min: inc.duration_min, affected_cells: inc.cells, runs: inc.runs, evidence_pack: inc.evidence_pack };
    const aEl = document.createElement('a'); aEl.href = URL.createObjectURL(new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' })); aEl.download = `${inc.id}-evidence.json`; aEl.click();
  });
}
async function openCell(c) {
  const j = S.engine === 'browser' && S.run ? NSCore.cellDetail(S.d, S.run.store, c) : await api(S.apiPrefix + '/cell/' + encodeURIComponent(c)).catch(() => null);
  if (!j) return;
  const m = j.cell, sr = j.series, n = nIv();
  if (window.NSRan3D && m?.site_id) NSRan3D.focusSite(m.site_id);
  const counts = {}; [...j.status].forEach((ch) => (counts[ch] = (counts[ch] || 0) + 1));
  const qual = sr.quality || (S.d.quality?.cell_profiles?.cells || []).find((x) => x.cell_id === c);
  const qualHtml = qual ? `<div class="ev-pack"><b>Telemetry Trust Profile · ${qual.quality_score.toFixed(2)} / 100</b>
    <div class="ev">
      <div><span>Coverage</span><span>${qual.clean_readings}/${qual.expected_intervals} (${(qual.coverage_ratio * 100).toFixed(1)}%)</span></div>
      <div><span>Duplicates (conflicts / KiB)</span><span>${qual.duplicates} (${qual.dup_value_conflicts} / ${qual.dup_kib_scaled})</span></div>
      <div><span>Call attempts / drops</span><span>${fmtN(qual.call_attempts_total)} / ${fmtN(qual.drop_calls_total)} (${qual.drop_rate_pct ?? '—'}%)</span></div>
      <div><span>Late rebuilt</span><span>${qual.late_filled} filled · ${qual.late_replaced} replaced</span></div>
    </div>
    <div>${qual.flags.map((f) => `<span class="flag-pill">${esc(f.replace(/_/g, ' '))}</span>`).join('')}</div>
    <ul>${qual.limitations.map((l) => `<li>${esc(l)}</li>`).join('')}</ul></div>` : '';
  openDrawer(`<span class="mono">${esc(c)}</span>`, `
    <div class="meta">${vend(m.vendor)} · ${m.band_mhz} MHz · ${esc(m.cluster)} · site ${esc(m.site_id)} · ${esc(m.status)}${m.decommissioned_at ? ' since ' + fmtIso(m.decommissioned_at) : ''}</div>
    <div class="ev">${Object.entries(counts).map(([k, v]) => `<div><span>${(STATUS[k] || STATUS['.']).ico} ${(STATUS[k] || STATUS['.']).label}</span><span>${v}</span></div>`).join('')}
      <div><span>Traffic</span><span>${(sr.vol_mb.reduce((a, b) => a + b, 0) / 1000).toFixed(2)} GB</span></div>
      <div><span>Counter restarts</span><span>${(sr.restarts || []).length}</span></div></div>
    ${qualHtml}
    <h3>Status</h3><div class="strip"><span>${esc(c)}</span></div>
    <h3>Traffic, MB per 5 min</h3><div class="chart" id="cellVol"></div>
    <h3>Connected users (rrc_conn)</h3><div class="chart" id="cellRrc"></div>
    ${j.incidents.length ? `<h3>Incidents</h3>${j.incidents.map((i) => `<button class="chip" data-inc="${i.id}">${i.id} ${fmtIso(i.start_utc)} ${i.planned ? 'planned' : 'unplanned'}</button>`).join(' ')}` : ''}
    <div style="margin-top:14px"><button class="chip" id="openCellTopo">Site &amp; cluster topology →</button></div>`);
  const ctBt = $('#openCellTopo'); if (ctBt) ctBt.addEventListener('click', () => openTopology(m.site_id));
  const st = $('#drawerBody .strip'); const cv = stripCanvas(c, 0, n - 1, S.mwBySite[m.site_id]); cv.style.height = '16px'; st.appendChild(cv);
  const ticks = timeTicks(1);
  const bands = [...j.incidents.flatMap((i) => i.runs.filter((r) => r.cell_id === c).map((r) => ({ s: r.start_iv, e: r.end_iv, color: i.planned ? STATUS.M.color : STATUS.I.color, opacity: .35 }))),
    ...j.sleeping.map((s) => ({ s: s.start_iv, e: s.end_iv, color: STATUS.S.color, opacity: .3 }))];
  lineChart($('#cellVol'), { series: [{ name: 'traffic', color: vcolor(m.vendor), values: sr.vol_mb.map((v, i) => (sr.avail[i] < 0 ? null : v)) }], height: 170, xTicks: ticks, bands,
    yFmt: (v, f) => (f ? v.toFixed(1) + ' MB' : v.toFixed(0)), xTip: (i) => `${fmt(ivDate(i))} ${tzName()} · ${(STATUS[j.status[i]] || STATUS['.']).label}` + (sr.avail[i] >= 0 ? ` · avail ${sr.avail[i]}s` : '') });
  lineChart($('#cellRrc'), { series: [{ name: 'users', color: css('--ink-2'), values: sr.rrc.map((v) => (v < 0 ? null : v)) }], height: 120, xTicks: ticks, bands,
    yFmt: (v) => v.toFixed(0), xTip: (i) => `${fmt(ivDate(i))} ${tzName()}` });
  $$('#drawerBody button[data-inc]').forEach((bt) => bt.addEventListener('click', () => openIncident(bt.dataset.inc)));
}

function localSiteTopology(siteId) {
  const siteCells = S.d.cells.filter((c) => c.site_id === siteId);
  if (!siteCells.length) return null;
  const cluster = siteCells[0].cluster, vendor = siteCells[0].vendor;
  const qMap = {}; ((S.d.quality?.cell_profiles?.cells) || []).forEach((c) => (qMap[c.cell_id] = c));
  const slSet = new Set(S.d.sleeping.map((s) => s.cell_id));
  const siteInc = S.d.incidents.filter((i) => i.site_id === siteId);
  const peers = {};
  S.d.cells.forEach((c) => { if (c.cluster === cluster && c.site_id !== siteId) { peers[c.site_id] = peers[c.site_id] || { site_id: c.site_id, vendor: c.vendor, cells: 0, unplanned_incidents: 0, planned_incidents: 0, sleeping_cells: 0 }; peers[c.site_id].cells++; } });
  S.d.incidents.forEach((i) => { if (i.cluster === cluster && peers[i.site_id]) peers[i.site_id][i.planned ? 'planned_incidents' : 'unplanned_incidents']++; });
  S.d.sleeping.forEach((s) => { if (s.cluster === cluster && peers[s.site_id]) peers[s.site_id].sleeping_cells++; });
  return {
    site_id: siteId, cluster, vendor,
    cells: siteCells.slice().sort((a, b) => a.cell_id.localeCompare(b.cell_id)).map((c) => ({
      cell_id: c.cell_id, band_mhz: c.band_mhz, status: c.status, decommissioned_at: c.decommissioned_at,
      quality_score: qMap[c.cell_id]?.quality_score ?? null, sleeping: slSet.has(c.cell_id),
      incidents: siteInc.filter((i) => i.cells.includes(c.cell_id)).map((i) => i.id),
    })),
    incidents: siteInc.map((i) => ({ id: i.id, severity: i.severity, fingerprint: i.fingerprint, planned: i.planned, start_ist: i.start_ist, end_ist: i.end_ist, duration_min: i.duration_min, cells: i.cells, sibling_context: i.evidence_pack?.sibling_context })),
    maintenance: S.d.maintenance.filter((m) => m.site_id === siteId),
    blips: S.d.blips.filter((b) => b.site_id === siteId),
    cluster_peers: Object.values(peers).sort((a, b) => b.unplanned_incidents - a.unplanned_incidents || b.sleeping_cells - a.sleeping_cells || a.site_id.localeCompare(b.site_id)),
    limitations: ['Radio neighbour adjacency lists and geographic coordinates are absent from cells.csv; topology reflects tower co-location (site_id) and cluster grouping only.'],
  };
}

function sectorLobeColor(c) {
  if (c.decommissioned_at || c.status === 'decommissioned') return 'var(--st-decom)';
  if (c.incidents && c.incidents.length) return 'var(--critical)';
  if (c.sleeping) return 'var(--sleep)';
  return 'var(--good)';
}

async function openTopology(siteId) {
  if (window.NSRan3D) NSRan3D.focusSite(siteId);
  const j = S.engine === 'server' ? await api(S.apiPrefix + '/topology/' + encodeURIComponent(siteId)).catch(() => localSiteTopology(siteId)) : localSiteTopology(siteId);
  if (!j) return;
  const lobes = j.cells.slice(0, 3).map((c, idx) => {
    const deg = idx * 120 - 30;
    const col = sectorLobeColor(c);
    return `<g class="sector-lobe" data-tcell="${esc(c.cell_id)}" transform="rotate(${deg} 74 74)" opacity="0.82">
      <path d="M74,74 L74,16 A58,58 0 0,1 124,45 Z" fill="${col}" fill-opacity="0.32" stroke="${col}" stroke-width="1.8"/>
      <text x="96" y="38" fill="var(--ink)" font-size="9.5" font-family="var(--mono)" transform="rotate(${-deg} 96 38)">-${esc(c.cell_id.split('-').pop())}</text>
    </g>`;
  }).join('');
  openDrawer(`Topology · <span class="mono">${esc(j.site_id)}</span>`, `
    <div class="meta">${vend(j.vendor)} · cluster ${esc(j.cluster)} · ${j.cells.length} co-located sector(s)</div>
    <h3>3-Sector Tower Azimuth Footprint (${esc(j.site_id)})</h3>
    <div class="sector-diagram">
      <svg class="sector-svg" viewBox="0 0 148 148" role="img" aria-label="3-sector antenna azimuth diagram">
        <circle cx="74" cy="74" r="60" fill="none" stroke="var(--grid)" stroke-dasharray="3 3"/>
        <circle cx="74" cy="74" r="32" fill="none" stroke="var(--grid)"/>
        ${lobes}
        <circle cx="74" cy="74" r="5" fill="var(--ink)"/>
      </svg>
      <div class="sector-legend">
        ${j.cells.map((c) => `<div class="sector-legend-row" data-tcell="${esc(c.cell_id)}">
          <span><b class="mono">${esc(c.cell_id)}</b> · ${c.band_mhz} MHz</span>
          <span class="mono" style="color:${sectorLobeColor(c)}">${c.incidents.length ? c.incidents.join(',') : (c.sleeping ? 'sleeping' : (c.decommissioned_at ? 'decom' : 'active'))}</span>
        </div>`).join('')}
      </div>
    </div>
    <h3>Co-located cells on ${esc(j.site_id)}</h3>
    <table><tr><th>Cell</th><th>Band</th><th>Status</th><th class="num">Trust</th><th>Incidents / Sleeping</th></tr>
      ${j.cells.map((c) => `<tr class="click" data-tcell="${esc(c.cell_id)}"><td class="mono">${esc(c.cell_id)}</td><td>${c.band_mhz} MHz</td><td>${esc(c.status)}</td><td class="num mono">${c.quality_score ?? '—'}</td><td>${c.incidents.join(', ') || (c.sleeping ? '<span class="sev P2">sleeping</span>' : '—')}</td></tr>`).join('')}
    </table>
    ${j.incidents.length ? `<h3>Site incidents &amp; correlated sibling context</h3>
      <table><tr><th>ID</th><th>Severity</th><th>Cells</th><th class="num">Min</th><th>Sibling ratio / PRB</th></tr>
      ${j.incidents.map((i) => `<tr class="click" data-tinc="${i.id}"><td class="mono">${i.id}</td><td><span class="sev ${esc(i.severity || 'P4')}">${esc(i.severity || '—')}</span></td><td class="mono">${i.cells.length}</td><td class="num">${i.duration_min}</td><td>${i.sibling_context?.siblings_traffic_ratio ?? '—'}× · ${i.sibling_context?.siblings_prb_avg_pct ?? '—'}%</td></tr>`).join('')}</table>` : ''}
    <h3>Cluster peers in ${esc(j.cluster)} (${j.cluster_peers.length} sites)</h3>
    <table><tr><th>Site</th><th>Vendor</th><th class="num">Unplanned</th><th class="num">Planned</th><th class="num">Sleeping</th></tr>
      ${j.cluster_peers.slice(0, 12).map((p) => `<tr class="click" data-tsite="${esc(p.site_id)}"><td class="mono">${esc(p.site_id)}</td><td>${vend(p.vendor)}</td><td class="num">${p.unplanned_incidents}</td><td class="num">${p.planned_incidents}</td><td class="num">${p.sleeping_cells}</td></tr>`).join('')}
    </table>
    <div class="ev-pack"><ul>${(j.limitations || []).map((l) => `<li>${esc(l)}</li>`).join('')}</ul></div>`);
  $$('#drawerBody [data-tcell]').forEach((el) => el.addEventListener('click', () => openCell(el.dataset.tcell)));
  $$('#drawerBody tr[data-tinc]').forEach((tr) => tr.addEventListener('click', () => openIncident(tr.dataset.tinc)));
  $$('#drawerBody tr[data-tsite]').forEach((tr) => tr.addEventListener('click', () => openTopology(tr.dataset.tsite)));
}

/* ---------- tooltip, toasts, panels ---------- */
function showTip(e, html) {
  const t = $('#tip'); t.innerHTML = html; t.style.display = 'block';
  const r = t.getBoundingClientRect();
  let x = e.clientX + 14, y = e.clientY + 14;
  if (x + r.width > innerWidth - 8) x = e.clientX - r.width - 14;
  if (y + r.height > innerHeight - 8) y = e.clientY - r.height - 14;
  t.style.left = x + 'px'; t.style.top = y + 'px';
}
function hideTip() { $('#tip').style.display = 'none'; }
function toast(title, body, color, onClick) {
  const box = $('#toasts');
  const el = document.createElement('div'); el.className = 'toast'; el.style.setProperty('--c', color || 'var(--accent)');
  el.innerHTML = `<b>${esc(title)}</b>${body ? `<small>${esc(body)}</small>` : ''}`;
  el.addEventListener('click', () => { onClick && onClick(); el.remove(); });
  box.appendChild(el);
  while (box.children.length > 4) box.firstChild.remove();
  setTimeout(() => el.remove(), 6000);
}
function openPanel(id) {
  if (id === 'rules') { closeDrawer(); closePanel('copilot'); $('#rules').classList.add('open'); $('#rules').setAttribute('aria-hidden', 'false'); }
  else if (id === 'copilot') { closeDrawer(); closePanel('rules'); $('#copilotDrawer').classList.add('open'); $('#copilotDrawer').setAttribute('aria-hidden', 'false'); refreshCopilotStatus(); }
  else if (id === 'upload') $('#uploadModal').hidden = false;
  else $('#' + id).hidden = false;
}
function closePanel(id) {
  if (id === 'rules') { $('#rules').classList.remove('open'); $('#rules').setAttribute('aria-hidden', 'true'); }
  else if (id === 'copilot') { $('#copilotDrawer').classList.remove('open'); $('#copilotDrawer').setAttribute('aria-hidden', 'true'); }
  else if (id === 'upload') $('#uploadModal').hidden = true;
  else $('#' + id).hidden = true;
}

/* ---------- Groq NOC AI Agent & Shift Automations ---------- */
function backendAgentReady() {
  return S.mode === 'results' && (S.agentOnline || (!S.staticDeploy && S.engine === 'server'));
}
async function refreshCopilotStatus() {
  const b = $('#copilotBadge');
  if (S.mode !== 'results') {
    b.textContent = 'local grounded fallback';
    $$('#agentAutomations button').forEach((bt) => (bt.disabled = true));
    return;
  }
  try {
    const [st, au] = await Promise.all([api('/api/copilot/status'), api('/api/agent/automations').catch(() => ({}))]);
    if (!st || typeof st.configured !== 'boolean') throw new Error('Agent API unavailable');
    S.agentOnline = true;
    $$('#agentAutomations button').forEach((bt) => (bt.disabled = false));
    b.textContent = st.configured ? `Groq Agent · ${st.model}` : 'deterministic agent';
    if (au.recent_runs && au.recent_runs.length) {
      const r = au.recent_runs[0];
      $('#autoStatus').textContent = `last run: ${r.playbook_name} (${r.mode})`;
    }
  } catch {
    S.agentOnline = false;
    b.textContent = S.staticDeploy || S.engine === 'browser' ? 'local grounded fallback' : 'deterministic agent';
    $$('#agentAutomations button').forEach((bt) => (bt.disabled = Boolean(S.staticDeploy || S.engine === 'browser')));
  }
}
function formatCopilotText(txt) {
  return esc(txt)
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/\*\*([^*]+)\*\*/g, '<b>$1</b>')
    .split(/\n{2,}/)
    .map((p) => `<p>${p.replace(/\n/g, '<br>')}</p>`)
    .join('');
}
function localCopilotAnswer(q) {
  const d = S.d, a = d.answers, s = d.summary;
  const ql = q.toLowerCase();
  const cites = [];
  let abstained = false, parts = [];
  if (/(root cause|hardware|power|revenue|subscriber|neighbour|neighbor|predict)/.test(ql)) {
    abstained = true;
    parts.push('Abstained on physical root cause, subscriber/revenue impact, or radio neighbour handovers: the 48h telemetry CSVs do not include equipment alarms, subscriber tables, or adjacency maps.');
  }
  if (/(last night|broke|incident|outage)/.test(ql)) {
    const ln = s.last_night, lni = d.incidents.filter((i) => !i.planned && i.night === ln);
    parts.push(`Across 48h there are **${a.A3_unplanned_incidents}** unplanned incidents. Last night (${ln}): ${lni.map((i) => `\`${i.id}\` \`${i.site_id}\` (${i.duration_min} min, ${i.severity})`).join(', ') || 'none'}.`);
    lni.forEach((i) => cites.push(i.id));
  }
  if (/(sleep|silent)/.test(ql)) {
    parts.push(`Sleeping cells: **${a.A5_sleeping_cells || 'none'}**. ` + d.sleeping.map((x) => `\`${x.cell_id}\` silent ${x.silent_minutes} min (usual ${x.usual_traffic_gb} GB)`).join('; '));
    d.sleeping.forEach((x) => cites.push(x.cell_id));
  }
  if (!parts.length) parts.push(`\`A1\`=${a.A1_clean_readings}, \`A2\`=${a.A2_total_traffic_gb} GB, \`A3\`=${a.A3_unplanned_incidents} unplanned, \`A4\`=${a.A4_mean_prb_pct}% PRB, \`A5\`=${a.A5_sleeping_cells || 'none'}.`);
  return { mode: 'browser_grounded_fallback', answer: parts.join('\n\n'), citations: [...new Set(cites)], abstained, confidence: abstained ? 'medium' : 'high', steps: [], executed_actions: [], recommended_actions: [], limitations: ['Local browser grounded summary (Groq tool-calling agent requires server.py with GROQ_API_KEY).'] };
}
function renderAgentTurn(title, res) {
  const log = $('#copilotLog');
  const card = document.createElement('div');
  card.className = 'copilot-turn';
  const citeBtns = (res.citations || []).map((c) => `<button type="button" data-cite="${esc(c)}">${esc(c)}</button>`).join('');
  const steps = res.steps || [];
  const actions = res.executed_actions || [];
  const recs = res.recommended_actions || [];
  card.innerHTML = `<div class="copilot-q">${esc(title)}</div>
    <div class="copilot-a">${formatCopilotText(res.answer || '')}</div>
    ${actions.length ? `<div class="agent-actions-box"><b>Executed actions (${actions.length}):</b> ${actions.map((a) => {
      if (a.tool === 'triage_incident') return `${esc(a.incident_id)} → ${esc(a.status)}`;
      if (a.tool === 'generate_pdf_report') return `<a href="${esc(a.download_url)}" download="${esc(a.filename)}">⤓ Download ${esc(a.filename)} (${Math.round(a.bytes / 1024)} KB)</a>`;
      return `${esc(a.tool)} (${a.scenarios_passed}/${a.scenarios_total} pass)`;
    }).join(' · ')}</div>` : ''}
    ${recs.length ? `<details class="sub-details" open><summary>Recommended next-shift actions (${recs.length})</summary><ul>${recs.map((r) => `<li>${esc(r)}</li>`).join('')}</ul></details>` : ''}
    ${citeBtns ? `<div class="copilot-cites">${citeBtns}</div>` : ''}
    <div class="copilot-meta">
      <span class="badge">${esc(res.mode)}${res.model ? ' · ' + esc(res.model) : ''}${res.latency_ms ? ' · ' + res.latency_ms + ' ms' : ''}${steps.length ? ' · ' + steps.length + ' tool step(s)' : ''}</span>
      <span>confidence: ${esc(res.confidence || '—')}</span>
      ${res.abstained ? '<span class="abstain-badge">Abstained (insufficient telemetry)</span>' : ''}
      <button type="button" class="chip speak-turn" title="Read this response aloud">🔊 Speak</button>
    </div>
    ${steps.length ? `<details class="agent-steps"><summary>Agent tool trace (${steps.length} steps)</summary><ol>${steps.map((st) => `<li>${esc(st.tool)}(${esc(JSON.stringify(st.args))}) → ${esc(st.summary)}</li>`).join('')}</ol></details>` : ''}
    ${(res.limitations || []).length ? `<details class="sub-details"><summary>Limitations (${res.limitations.length})</summary><ul>${res.limitations.map((l) => `<li>${esc(l)}</li>`).join('')}</ul></details>` : ''}`;
  log.prepend(card);
  $$('[data-cite]', card).forEach((bt) => bt.addEventListener('click', () => {
    const c = bt.dataset.cite;
    if (/^INC-\d+$/.test(c)) openIncident(c);
    else if (/^MH\d{4}-\d+$/.test(c)) openCell(c);
    else if (/^MH\d{4}$/.test(c)) openTopology(c);
  }));
  const spk = $('.speak-turn', card);
  if (spk) spk.addEventListener('click', () => speakText(res.answer || ''));
  if ($('#autoSpeak')?.checked && res.answer) speakText(res.answer);
}

/* ---------- Voice Assistant (Groq Whisper STT + Web Speech TTS) ---------- */
function speakText(raw) {
  if (!('speechSynthesis' in window)) { toast('Voice output unavailable', 'Your browser does not support Web Speech synthesis.', css('--warning')); return; }
  window.speechSynthesis.cancel();
  const clean = String(raw || '').replace(/[`*_#>\[\]]/g, ' ').replace(/\s+/g, ' ').trim();
  if (!clean) return;
  const utt = new SpeechSynthesisUtterance(clean.slice(0, 1200));
  utt.rate = 1.04;
  const stopBtn = $('#stopSpeakBtn');
  utt.onstart = () => { if (stopBtn) stopBtn.hidden = false; };
  utt.onend = utt.onerror = () => { if (stopBtn) stopBtn.hidden = true; };
  window.speechSynthesis.speak(utt);
}
function stopSpeaking() {
  if ('speechSynthesis' in window) window.speechSynthesis.cancel();
  const stopBtn = $('#stopSpeakBtn'); if (stopBtn) stopBtn.hidden = true;
}
function startBrowserSpeechFallback() {
  const SR = window.SpeechRecognition || window.webkitSpeechRecognition;
  if (!SR) { toast('Microphone unavailable', 'Allow microphone access or use Chrome/Edge for voice input.', css('--warning')); return; }
  const btn = $('#voiceBtn'), lbl = $('#voiceLabel');
  const rec = new SR(); rec.lang = 'en-US'; rec.interimResults = false;
  btn.classList.add('listening'); lbl.textContent = 'Listening…';
  rec.onresult = (ev) => { const txt = ev.results?.[0]?.[0]?.transcript || ''; if (txt) { $('#copilotInput').value = txt; askCopilot(txt); } };
  rec.onerror = (ev) => toast('Voice input error', ev.error || 'failed', css('--warning'));
  rec.onend = () => { btn.classList.remove('listening'); lbl.textContent = '🎤 Speak query'; };
  rec.start();
}
async function toggleVoiceRecording() {
  const btn = $('#voiceBtn'), lbl = $('#voiceLabel');
  if (S.voiceRec && S.voiceRec.state === 'recording') { S.voiceRec.stop(); return; }
  if (!backendAgentReady() || !navigator.mediaDevices?.getUserMedia || typeof MediaRecorder === 'undefined') {
    return startBrowserSpeechFallback();
  }
  try {
    const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    const chunks = [];
    const mr = new MediaRecorder(stream);
    S.voiceRec = mr;
    mr.ondataavailable = (e) => { if (e.data.size > 0) chunks.push(e.data); };
    mr.onstop = async () => {
      stream.getTracks().forEach((t) => t.stop());
      btn.classList.remove('listening'); lbl.textContent = 'Transcribing…'; btn.disabled = true;
      try {
        const blob = new Blob(chunks, { type: mr.mimeType || 'audio/webm' });
        const r = await fetch('/api/agent/transcribe', { method: 'POST', headers: { 'Content-Type': blob.type || 'audio/webm' }, body: blob });
        const d = await r.json();
        if (!r.ok) throw new Error(d.error || r.statusText);
        if (d.text) { $('#copilotInput').value = d.text; toast('Voice transcribed (Groq Whisper)', d.text, css('--charlie')); await askCopilot(d.text); }
        else toast('No speech detected', 'Try speaking closer to the microphone.', css('--warning'));
      } catch (err) {
        toast('Whisper fallback', err.message, css('--warning'));
      }
      btn.disabled = false; lbl.textContent = '🎤 Speak query';
    };
    btn.classList.add('listening'); lbl.textContent = 'Listening… click to stop';
    mr.start();
  } catch {
    startBrowserSpeechFallback();
  }
}
async function askCopilot(question) {
  const q = question.trim(); if (!q || !S.d) return;
  const btn = $('#copilotSend');
  btn.disabled = true; btn.textContent = 'Running…';
  let res;
  try {
    if (!backendAgentReady()) res = localCopilotAnswer(q);
    else {
      res = await api('/api/agent/run', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ question: q, view: S.view, history: S.agentHistory.slice(-4), allow_actions: true }),
      });
      S.agentHistory.push({ role: 'user', content: q }, { role: 'assistant', content: res.answer || '' });
      if ((res.executed_actions || []).some((a) => a.tool === 'triage_incident')) await syncTriageFromServer();
    }
  } catch (err) {
    if (S.staticDeploy) {
      res = localCopilotAnswer(q);
      res.limitations = (res.limitations || []).concat([`Serverless agent fallback (${err.message})`]);
    } else {
      res = { mode: 'error', answer: `Agent error: ${err.message}`, citations: [], abstained: false, confidence: 'low', steps: [], executed_actions: [], limitations: [] };
    }
  }
  btn.disabled = false; btn.textContent = 'Ask Agent';
  renderAgentTurn(q, res);
}
async function runAgentAutomation(playbookId, label) {
  if (!backendAgentReady()) return;
  const btns = $$('#agentAutomations button');
  btns.forEach((b) => (b.disabled = true));
  $('#autoStatus').textContent = `running ${label}…`;
  try {
    const res = await api('/api/agent/automations/run', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ playbook_id: playbookId, view: S.view }),
    });
    $('#autoStatus').textContent = `completed ${res.playbook_name} (${res.mode})`;
    renderAgentTurn(`⚡ Automation: ${res.playbook_name}`, res);
    if ((res.executed_actions || []).some((a) => a.tool === 'triage_incident')) await syncTriageFromServer();
    toast('Automation complete', `${res.playbook_name} · ${(res.steps || []).length} tool step(s)`, css('--good'));
  } catch (err) {
    $('#autoStatus').textContent = 'automation failed';
    toast('Automation failed', err.message, css('--critical'));
  }
  btns.forEach((b) => (b.disabled = false));
}

/* ---------- which Python run: original rules or after the change request ---------- */
function setView(v) {
  if (v === 'change' && !S.change) return;
  S.view = v; S.apiPrefix = v === 'change' ? '/api/change' : '/api';
  $$('#runSeg button').forEach((b) => b.classList.toggle('on', b.dataset.run === v));
  if (S.mode !== 'results') { setMode('results'); return; }
  S.selInc = null; setDoc(v === 'change' ? S.change : S.ref, 'server'); setState('idle');
  toast(v === 'change' ? 'After the change request' : 'Original rules', v === 'change' ? 'kpi_late.csv added · an incident needs 3 down intervals' : 'kpi_5min.csv · an incident needs 2 down intervals');
}

/* ---------- data sources ---------- */
function setMode(mode) {
  if (S.running) { toast('A run is in progress', 'Stop it first, then switch source.', css('--warning')); return; }
  S.mode = mode;
  $$('#modeSeg button').forEach((b) => b.classList.toggle('on', b.dataset.mode === mode));
  $('#ctlResults').hidden = mode !== 'results'; $('#ctlLive').hidden = mode !== 'live'; $('#ctlUpload').hidden = mode !== 'upload';
  if (mode === 'results' && S.ref) { S.onlyProblems = true; $('#onlyProblems').classList.add('on'); $('#allCells').classList.remove('on'); setDoc(S.view === 'change' && S.change ? S.change : S.ref, 'server'); setState('idle'); }
  if (mode !== 'results') setState('idle');
  if (mode === 'upload') openPanel('upload');
}
function setState(state, label) {
  $('#statePill').className = 'pill ' + ({ live: 'live', done: 'done', paused: 'paused' }[state] || '');
  $('#stateText').textContent = label || { idle: 'Ready', live: 'LIVE', done: 'Done', paused: 'Paused', error: 'Error', prescan: 'Scanning file' }[state] || state;
  if (state === 'idle') {
    const res = S.mode === 'results' && S.ref;
    $('#progBar').style.width = res ? '100%' : '0';
    $('#progText').textContent = res ? `${fmtN(S.ref.perf.rows)} rows · ${fmtN(S.ref.perf.rows_per_sec)} rows/s · ${S.ref.perf.workers} workers` : (S.mode === 'live' ? 'press ▶ Start to stream the feed' : '');
  }
}
function cellList(map) {
  return Object.values(map).sort((a, b) => (a.cluster < b.cluster ? -1 : a.cluster > b.cluster ? 1 : a.site_id < b.site_id ? -1 : a.site_id > b.site_id ? 1 : a.cell_id < b.cell_id ? -1 : 1));
}
function deepMerge(a, b) { for (const [k, v] of Object.entries(b || {})) { if (v && typeof v === 'object' && !Array.isArray(v)) a[k] = deepMerge(a[k] || {}, v); else a[k] = v; } return a; }
function effectiveCfg() { return deepMerge(structuredClone(S.ref ? S.ref.config : S.defaultCfg), S.rules); }

async function runFeed({ stream, totalBytes, cfg, cells, maintText, ivPerSec, workers, notes, label, late, changeRequest }) {
  const maint = NSCore.loadMaintenance(maintText, cfg);
  S.seenInc = new Set(); S.seenSleep = new Set(); S.freshInc = new Set(); S.selInc = null;
  S.onlyProblems = false; $('#allCells').classList.add('on'); $('#onlyProblems').classList.remove('on');
  $('#follow').checked = ivPerSec > 0;
  S.run = new NSRunner.Run({ stream, totalBytes, cfg, cells, maint, workers, ivPerSec, notes, late, changeRequest, onTick: (doc, prog) => onTick(doc, prog, label) });
  S.running = true; setState('live'); liveButtons(true);
  try { return await S.run.start(); }
  catch (e) { setState('error'); toast('Run failed', e.message, css('--critical')); throw e; }
  finally { S.running = false; liveButtons(false); }
}
function onTick(doc, prog, label) {
  const first = !S.d || S.engine !== 'browser' || S.d.window.start_utc !== doc.window.start_utc || S.d.cells.length !== doc.cells.length;
  S.freshInc = new Set();
  if (!prog.final) {
    doc.incidents.forEach((i) => { const k = i.site_id + ':' + i.start_iv; if (!S.seenInc.has(k)) { S.seenInc.add(k); S.freshInc.add(k); if (S.run.o.ivPerSec > 0) toast(`${i.planned ? 'Planned outage' : 'Unplanned incident'} · ${i.site_id}`, `${fmtIso(i.start_utc)} ${tzName()} · ${i.cells.length} cell(s) · ${i.vendor} ${i.cluster}`, i.planned ? css('--warning') : css('--critical'), () => openIncident(i.id)); } });
    doc.sleeping.forEach((s) => { if (!S.seenSleep.has(s.cell_id)) { S.seenSleep.add(s.cell_id); if (S.run.o.ivPerSec > 0) toast(`Sleeping cell · ${s.cell_id}`, `silent since ${fmtIso(s.start_utc)} ${tzName()}, usually ~${s.usual_rrc_avg} users`, css('--sleep'), () => openCell(s.cell_id)); } });
  }
  if ($('#follow').checked && !prog.final) S.iv = Math.max(0, prog.edge - 1);
  setDoc(doc, 'browser', first || prog.final);
  const pct = prog.final ? 100 : Math.min(100, Math.round(100 * Math.max(0, prog.feedIv + 1) / prog.n));
  $('#progBar').style.width = pct + '%';
  $('#progText').textContent = `${prog.feedIv >= 0 ? 'feed ' + fmt(ivDate(Math.min(prog.feedIv, prog.n - 1))) + ' ' + tzName() + ' · ' : ''}${fmtN(prog.rows)} rows · ${fmtN(prog.rowsPerSec)} rows/s · ${prog.workers} workers · ${fmtN(prog.buffered)} buffered`;
  if (prog.final) {
    setState('done', `Done · ${label}`);
    toast('Run complete', `${fmtN(doc.perf.rows)} rows · ${fmtN(doc.perf.rows_per_sec)} rows/s · A3 = ${doc.answers.A3_unplanned_incidents}`, css('--good'));
    renderRulesCompare();
  } else setState(S.run.paused ? 'paused' : 'live');
}
function liveButtons(running) {
  $('#liveStart').disabled = running; $('#livePause').disabled = !running; $('#liveStop').disabled = !running;
  $('#livePause').textContent = '❚❚ Pause'; $('#upRun').disabled = running || !S.upload.kpi; $('#rulesRun').disabled = running;
}
async function bundled() {
  if (!S.bundle) S.bundle = { cells: await text('data/cells.csv'), maint: await text('data/maintenance.csv') };
  return S.bundle;
}
/* cr: the change request (late rows + 3 down intervals); late: only add the late rows (Rules panel) */
async function startLive(ivPerSec = +$('#speed').value, workers = +$('#workers').value, { cr = $('#liveCR').checked, late = false } = {}) {
  try {
    const b = await bundled(), cfg = effectiveCfg(), overrides = [];
    for (const [k, v] of Object.entries(changedRules())) overrides.push(`${k}=${JSON.stringify(v)}`);
    if (cr && cfg.min_down_intervals !== 3) { cfg.min_down_intervals = 3; overrides.push('min_down_intervals=3'); }
    const r = await fetch('data/kpi_5min.csv'); if (!r.ok) throw new Error('could not fetch data/kpi_5min.csv');
    let lateStreams = [];
    if (cr || late) {
      const lr = await fetch('data/kpi_late.csv'); if (!lr.ok) throw new Error('could not fetch data/kpi_late.csv');
      lateStreams = [{ stream: lr.body, name: 'kpi_late.csv' }];
    }
    const changeRequest = lateStreams.length || overrides.length ? { late_files: lateStreams.map((x) => x.name), overrides } : null;
    await runFeed({ stream: r.body, totalBytes: +r.headers.get('content-length') || null, cfg, cells: cellList(NSCore.loadCells(b.cells)), maintText: b.maint, ivPerSec, workers,
      label: lateStreams.length ? 'bundled feed + late rows' : 'bundled feed', late: lateStreams, changeRequest });
  } catch (e) { console.error(e); toast('Live replay failed', e.message, css('--critical')); }
}

/* ---------- upload ---------- */
function wireUpload() {
  $$('.drop').forEach((z) => {
    const kind = z.dataset.kind, input = z.querySelector('input');
    const take = async (file) => {
      if (!file) return;
      const head = (await file.slice(0, 2048).text()).split(/\r?\n/)[0];
      const kpiCols = ['ingest_seq', 'ts', 'cell_id', 'dl_bytes_total', 'prb_util', 'rrc_conn', 'avail_sec'];
      const need = { kpi: kpiCols, late: kpiCols, cells: ['cell_id'], maint: ['ticket', 'site_id', 'start_ist', 'end_ist'] }[kind];
      const cols = head.split(',').map((x) => x.trim()), miss = need.filter((c) => !cols.includes(c));
      z.classList.toggle('ok', !miss.length); z.classList.toggle('bad', !!miss.length);
      z.querySelector('em').textContent = miss.length ? `${file.name}: missing ${miss.join(', ')}` : `✓ ${file.name} · ${file.size > 1e6 ? (file.size / 1e6).toFixed(1) + ' MB' : Math.max(1, Math.round(file.size / 1e3)) + ' KB'}`;
      if (!miss.length) S.upload[kind] = file; else delete S.upload[kind];
      $('#upRun').disabled = !S.upload.kpi || S.running;
      $('#upMsg').textContent = S.upload.kpi ? 'Ready.' : 'Add a kpi_5min.csv to start.';
    };
    input.addEventListener('change', () => take(input.files[0]));
    z.addEventListener('dragover', (e) => { e.preventDefault(); z.classList.add('over'); });
    z.addEventListener('dragleave', () => z.classList.remove('over'));
    z.addEventListener('drop', (e) => { e.preventDefault(); z.classList.remove('over'); take(e.dataTransfer.files[0]); });
  });
  $('#openUpload').addEventListener('click', () => openPanel('upload'));
  $('#upRun').addEventListener('click', () => runUpload());
}
async function runUpload() {
  const f = S.upload.kpi; if (!f) return;
  closePanel('upload');
  try {
    setState('prescan'); $('#progText').textContent = 'reading the time window…';
    const scan = await NSRunner.prescan(f.stream(), () => {});
    if (!scan.min) throw new Error('no timestamps found in ' + f.name);
    const cfg = effectiveCfg(), step = cfg.interval_min * 60000;
    const t0 = Math.floor(NSCore.parseUtc(scan.min) / step) * step, t1 = NSCore.parseUtc(scan.max);
    cfg.start_utc = NSCore.isoUtc(t0); cfg.num_intervals = Math.floor((t1 - t0) / step) + 1;
    const notes = [];
    let cellsMap;
    if (S.upload.cells) cellsMap = NSCore.loadCells(await S.upload.cells.text());
    else {
      cellsMap = NSCore.loadCells((await bundled()).cells);
      for (const c of Object.keys(cellsMap)) if (!scan.cellsSeen.has(c)) delete cellsMap[c];
      notes.push(['Cells file', 'No cells.csv uploaded: used the bundled cells.csv for the cells it knows.']);
    }
    const unknown = [...scan.cellsSeen].filter((c) => !cellsMap[c]);
    if (unknown.length) {
      unknown.forEach((c) => (cellsMap[c] = { cell_id: c, site_id: NSCore.siteOf(c), cluster: '—', vendor: 'UNKNOWN', band_mhz: 0, status: 'active', decommissioned_at: null }));
      notes.push(['Cells not in cells.csv', `${unknown.length} cell ids in the feed were not in cells.csv; they were added with vendor UNKNOWN (site taken from the id).`]);
    }
    let maintText = '';
    if (S.upload.maint) maintText = await S.upload.maint.text();
    else { maintText = (await bundled()).maint; notes.push(['Maintenance file', 'No maintenance.csv uploaded: used the bundled one.']); }
    $('#uploadInfo').textContent = `${f.name} · ${fmtN(scan.rows)} rows · ${Object.keys(cellsMap).length} cells · ${cfg.num_intervals} intervals`;
    const late = S.upload.late ? [{ stream: S.upload.late.stream(), name: S.upload.late.name }] : [];
    const overrides = Object.entries(changedRules()).map(([k, v]) => `${k}=${JSON.stringify(v)}`);
    const changeRequest = late.length || overrides.length ? { late_files: late.map((x) => x.name), overrides } : null;
    await runFeed({ stream: f.stream(), totalBytes: f.size, cfg, cells: cellList(cellsMap), maintText, ivPerSec: +$('#upSpeed').value, workers: +$('#upWorkers').value, notes, label: f.name, late, changeRequest });
  } catch (e) { setState('error'); toast('Could not run the file', e.message, css('--critical')); }
}

/* ---------- rules (change request) ---------- */
const RULES = [
  ['Incidents (R4–R6)', [['min_down_intervals', 'Down intervals in a row', 'int'], ['down_when_avail_sec_at_most', 'Down when avail_sec ≤', 'int'], ['missing_row_breaks_run', 'Missing row breaks a run', 'bool'], ['merge_overlapping_on_site', 'Merge overlaps on a site', 'bool']]],
  ['Maintenance windows', [['maintenance_tz_offset_min', 'Window time zone (min from UTC)', 'int'], ['maintenance_pad_before_min', 'Grace before window (min)', 'int'], ['maintenance_pad_after_min', 'Grace after window (min)', 'int']]],
  ['Feed & traffic (R2, R3)', [['late_tolerance_min', 'Late rows accepted for (min)', 'int'], ['bytes_per_gb', 'Bytes per GB', 'int']]],
  ['PRB (R7)', [['prb_fraction_vendors', 'Vendors reporting 0–1', 'list'], ['prb_auto_detect_fraction', 'Auto-detect 0–1 vendors', 'bool']]],
  ['Sleeping cells', [['sleeping.min_run_intervals', 'Silent intervals needed', 'int'], ['sleeping.baseline_min_volume_bytes', 'Usual traffic ≥ bytes', 'int'], ['sleeping.baseline_min_rrc', 'Usual users ≥', 'num'], ['sleeping.smooth_slots', 'Baseline ± slots', 'int']]],
  ['Nights (IST)', [['night_start_hour_local', 'Night starts at hour', 'int'], ['night_end_hour_local', 'Night ends at hour', 'int']]],
];
const getPath = (o, p) => p.split('.').reduce((a, k) => (a == null ? a : a[k]), o);
const setPath = (o, p, v) => { const ks = p.split('.'); let a = o; ks.slice(0, -1).forEach((k) => (a = a[k] = a[k] || {})); a[ks[ks.length - 1]] = v; };
function renderRules() {
  const base = S.ref ? S.ref.config : {}, cur = effectiveCfg();
  $('#rulesForm').innerHTML = RULES.map(([g, fields]) => `<fieldset><legend>${g}</legend>${fields.map(([k, label, t]) => {
    const v = getPath(cur, k), changed = JSON.stringify(v) !== JSON.stringify(getPath(base, k));
    const input = t === 'bool' ? `<input type="checkbox" data-k="${k}" data-t="${t}" ${v ? 'checked' : ''}>` :
      t === 'list' ? `<input type="text" data-k="${k}" data-t="${t}" value="${esc((v || []).join(','))}">` : `<input type="number" data-k="${k}" data-t="${t}" value="${v}" step="${t === 'num' ? 'any' : 1}">`;
    return `<label class="${changed ? 'changed' : ''}" title="config.json: ${k}"><span>${label}</span>${input}</label>`;
  }).join('')}</fieldset>`).join('');
  $$('#rulesForm input').forEach((inp) => inp.addEventListener('change', () => {
    const t = inp.dataset.t, v = t === 'bool' ? inp.checked : t === 'list' ? inp.value.split(',').map((x) => x.trim()).filter(Boolean) : Number(inp.value);
    setPath(S.rules, inp.dataset.k, v);
    localStorage.setItem('ns-rules', JSON.stringify(S.rules)); renderRules();
  }));
  renderRulesCompare();
}
function changedRules() {
  const base = S.ref ? S.ref.config : {}, cur = effectiveCfg(), out = {};
  RULES.forEach(([, f]) => f.forEach(([k]) => { if (JSON.stringify(getPath(cur, k)) !== JSON.stringify(getPath(base, k))) setPath(out, k, getPath(cur, k)); }));
  return out;
}
function renderRulesCompare() {
  if (!S.ref) { $('#rulesCompare').innerHTML = ''; return; }
  const a = S.ref.answers, c = S.change ? S.change.answers : null, b = S.engine === 'browser' && S.d && !S.d.live ? S.d.answers : null;
  const rows = Object.keys(a).map((k) => `<tr><td class="mono">${k.slice(0, 2)}</td><td>${k.slice(3).replace(/_/g, ' ')}</td><td class="mono">${esc(a[k])}</td>${c ? `<td class="mono ${c[k] !== a[k] ? 'diff' : ''}">${esc(c[k])}</td>` : ''}<td class="mono ${b && b[k] !== a[k] ? 'diff' : ''}">${b ? esc(b[k]) : '—'}</td></tr>`).join('');
  const ch = changedRules();
  const runInfo = b && S.d.change_request ? ` This run: ${esc([...(S.d.change_request.late_files || []), ...(S.d.change_request.overrides || [])].join(', '))}.` : '';
  $('#rulesCompare').innerHTML = `<table><tr><th></th><th>Answer</th><th>Original (Python)</th>${c ? '<th>Change request (Python)</th>' : ''}<th>This run (browser)</th></tr>${rows}</table>
    <p class="hint">${Object.keys(ch).length ? 'Changed rules: <code>' + esc(JSON.stringify(ch)) + '</code>.' : 'No rule changed from config.json.'}${S.rulesLate ? ' Late collector rows included.' : ''}${runInfo}${b ? '' : ' Run the feed to fill the right-hand column.'}</p>`;
}

/* ---------- wiring ---------- */
function wire() {
  $('#incFilters').addEventListener('click', (e) => { const b = e.target.closest('button[data-f]'); if (!b) return; S.incFilter = b.dataset.f; $$('#incFilters button').forEach((x) => x.classList.toggle('on', x === b)); renderIncidents(); });
  $('#sevSel').addEventListener('change', (e) => { S.sevFilter = e.target.value; renderIncidents(); });
  $('#nightSel').addEventListener('change', (e) => { S.night = e.target.value; renderNights(); renderIncidents(); });
  $('#trustFilters').addEventListener('click', (e) => { const b = e.target.closest('button[data-tf]'); if (!b) return; S.trustFilter = b.dataset.tf; $$('#trustFilters button').forEach((x) => x.classList.toggle('on', x === b)); renderTrustProfiles(); });
  $('#incSearch').addEventListener('input', (e) => { S.incSearch = e.target.value; renderIncidents(); });
  $('#tz').addEventListener('change', (e) => { S.tz = e.target.value; renderAll(true); });
  $('#onlyProblems').addEventListener('click', () => { S.onlyProblems = true; $('#onlyProblems').classList.add('on'); $('#allCells').classList.remove('on'); drawHeat(); });
  $('#allCells').addEventListener('click', () => { S.onlyProblems = false; $('#allCells').classList.add('on'); $('#onlyProblems').classList.remove('on'); drawHeat(); });
  $('#slider').addEventListener('input', (e) => { $('#follow').checked = false; setIv(+e.target.value); });
  $('#play').addEventListener('click', togglePlay);
  $('#trafficRes').addEventListener('click', (e) => { const b = e.target.closest('button[data-r]'); if (!b) return; S.res = +b.dataset.r; $$('#trafficRes button').forEach((x) => x.classList.toggle('on', x === b)); renderTraffic(); });
  $('#rawPrb').addEventListener('change', (e) => { S.rawPrb = e.target.checked; renderTraffic(); });
  const heat = $('#heat');
  heat.addEventListener('mousemove', (e) => { const h = heatHit(e); h ? showTip(e, cellStatusTip(h.c, h.iv)) : hideTip(); });
  heat.addEventListener('mouseleave', hideTip);
  heat.addEventListener('click', (e) => { const h = heatHit(e); if (!h) return; $('#follow').checked = false; setIv(h.iv); const inc = S.d.incidents.find((i) => i.cells.includes(h.c) && h.iv >= i.start_iv && h.iv <= i.end_iv); inc ? openIncident(inc.id) : openCell(h.c); });
  $('#drawerClose').addEventListener('click', closeDrawer);
  $$('[data-close]').forEach((b) => b.addEventListener('click', () => closePanel(b.dataset.close)));
  $$('.modal').forEach((m) => m.addEventListener('click', (e) => { if (e.target === m) m.hidden = true; }));
  $('#modeSeg').addEventListener('click', (e) => { const b = e.target.closest('button[data-mode]'); if (b) setMode(b.dataset.mode); });
  $('#liveStart').addEventListener('click', () => startLive());
  $('#livePause').addEventListener('click', () => { if (!S.run) return; S.run.pause(!S.run.paused); $('#livePause').textContent = S.run.paused ? '▶ Resume' : '❚❚ Pause'; setState(S.run.paused ? 'paused' : 'live'); });
  $('#liveStop').addEventListener('click', () => { if (S.run) { S.run.stop(); setState('idle', 'Stopped'); } });
  $('#pdfBtn').addEventListener('click', () => {
    const url = S.view === 'change' && S.change ? '/api/change/report/pdf' : '/api/report/pdf';
    const a = document.createElement('a'); a.href = url; a.download = `NOC-8239-report${S.view === 'change' ? '-change' : ''}.pdf`; a.click();
    toast('Generating PDF report', 'Includes 48h traffic, PRB, severity, sleeping-cell & trust charts.', css('--accent'));
  });
  $('#voiceBtn').addEventListener('click', toggleVoiceRecording);
  $('#stopSpeakBtn').addEventListener('click', stopSpeaking);
  $('#copilotBtn').addEventListener('click', () => openPanel('copilot'));
  $('#copilotForm').addEventListener('submit', (e) => { e.preventDefault(); const inp = $('#copilotInput'); const q = inp.value; inp.value = ''; askCopilot(q); });
  $$('#copilotPrompts button[data-q]').forEach((bt) => bt.addEventListener('click', () => askCopilot(bt.dataset.q)));
  $$('#agentAutomations button[data-auto]').forEach((bt) => bt.addEventListener('click', () => runAgentAutomation(bt.dataset.auto, bt.textContent.replace(/^▶\s*/, ''))));
  $('#rulesBtn').addEventListener('click', () => { renderRules(); openPanel('rules'); });
  $('#helpBtn').addEventListener('click', () => openPanel('help'));
  $('#themeBtn').addEventListener('click', () => setTheme(document.documentElement.dataset.theme === 'light' ? 'dark' : 'light'));
  $('#rulesReset').addEventListener('click', () => { S.rules = {}; S.rulesLate = false; $('#rulesLate').checked = false; localStorage.setItem('ns-rules', '{}'); localStorage.setItem('ns-rules-late', ''); renderRules(); });
  $('#rulesCopy').addEventListener('click', async () => { await navigator.clipboard.writeText(JSON.stringify(changedRules(), null, 2)); toast('Copied', 'Changed keys as JSON, ready for config.json'); });
  $('#rulesRun').addEventListener('click', async () => {
    if (S.mode === 'upload' && S.upload.kpi) return runUpload();
    if (S.mode !== 'live') setMode('live');
    await startLive(0, +$('#workers').value, { cr: false, late: S.rulesLate });
  });
  $('#rulesLate').addEventListener('change', (e) => { S.rulesLate = e.target.checked; localStorage.setItem('ns-rules-late', S.rulesLate ? '1' : ''); renderRulesCompare(); });
  $('#rulesCR').addEventListener('click', () => {
    S.rules = { min_down_intervals: 3 }; S.rulesLate = true; $('#rulesLate').checked = true;
    localStorage.setItem('ns-rules', JSON.stringify(S.rules)); localStorage.setItem('ns-rules-late', '1'); renderRules();
    toast('Change request loaded', 'late rows on, 3 down intervals. Press ▶ Run with these rules.');
  });
  $('#runSeg').addEventListener('click', (e) => { const b = e.target.closest('button[data-run]'); if (b) setView(b.dataset.run); });
  $('#copyAnswers').addEventListener('click', async () => { const a = S.d.answers; const o = S.ref ? S.ref.answers : a, c = S.change ? S.change.answers : null; await navigator.clipboard.writeText(`A1 ${o.A1_clean_readings}\nA2 ${o.A2_total_traffic_gb.toFixed(2)}\nA3 ${o.A3_unplanned_incidents}\nA4 ${o.A4_mean_prb_pct.toFixed(2)}\nA5 ${o.A5_sleeping_cells}` + (c ? `\nA6 ${c.A2_total_traffic_gb.toFixed(2)}\nA7 ${c.A3_unplanned_incidents}` : '')); toast('Answers copied', c ? 'A1–A7, ready for the submission form' : 'A1–A5, ready for the submission form', css('--good')); });
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') { closeDrawer(); closePanel('rules'); closePanel('copilot'); closePanel('upload'); closePanel('help'); }
    if (['INPUT', 'SELECT', 'TEXTAREA'].includes(e.target.tagName)) return;
    if (e.key === 'ArrowRight') { $('#follow').checked = false; setIv(S.iv + 1); }
    if (e.key === 'ArrowLeft') { $('#follow').checked = false; setIv(S.iv - 1); }
    if (e.key === ' ') { e.preventDefault(); togglePlay(); }
    if (e.key === '/') { e.preventDefault(); $('#incSearch').focus(); }
    if (e.key === 't') { S.tz = S.tz === 'ist' ? 'utc' : 'ist'; $('#tz').value = S.tz; renderAll(true); }
    if (e.key === '?') openPanel('help');
    if (e.key === 'l' || e.key === 'L') setTheme(document.documentElement.dataset.theme === 'light' ? 'dark' : 'light');
  });
  $('#copyNote').addEventListener('click', async () => { await navigator.clipboard.writeText(S.note || ''); toast('Handover note copied'); });
  $('#dlNote').addEventListener('click', () => { const a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([S.note || ''], { type: 'text/markdown' })); a.download = `handover-${S.d.handover_ref}.md`; a.click(); });
  $('#rerun').addEventListener('click', async () => {
    const b = $('#rerun'); b.disabled = true; b.textContent = 'Running…';
    try { const r = await api('/api/rerun?workers=4', { method: 'POST' }); S.ref = await api('/api/results'); S.change = await api('/api/change/results').catch(() => null); setDoc(S.view === 'change' && S.change ? S.change : S.ref, 'server'); setState('idle'); toast('Python pipeline re-run', `${fmtN(r.perf.rows_per_sec)} rows/s with ${r.perf.workers} workers`, css('--good')); }
    catch (err) { toast('Re-run failed', err.message, css('--critical')); }
    b.disabled = false; b.textContent = '↻ Re-run pipeline';
  });
  $('#replayBtn').addEventListener('click', async () => {
    const b = $('#replayBtn'), box = $('#replayBox'); b.disabled = true; b.textContent = 'Running replay…';
    try {
      const r = await api('/api/replay?workers=2', { method: 'POST' });
      box.hidden = false;
      box.innerHTML = `<div class="panel-head"><b>Fault-Injection Replay Verification · ${r.scenarios_passed}/${r.scenarios_total} passed</b><span class="mono">${esc(r.handover_ref)}</span></div>` +
        `<table><tr><th>Scenario</th><th>Description</th><th>Status</th><th class="num">Recon err (GB)</th></tr>` +
        r.scenarios.map((s) => `<tr><td class="mono">${esc(s.scenario_id)}</td><td>${esc(s.title)}</td><td class="${s.passed ? 'pass' : 'fail'}">${s.passed ? 'PASS' : 'FAIL'}</td><td class="num mono">${(s.traffic_reconciliation_error_gb ?? 0).toFixed(4)}</td></tr>`).join('') + `</table>`;
      toast('Replay verification complete', `${r.scenarios_passed}/${r.scenarios_total} scenarios passed`, r.all_passed ? css('--good') : css('--critical'));
    } catch (err) { toast('Replay failed', err.message, css('--critical')); }
    b.disabled = false; b.textContent = '▶ Verify fault-injection replay';
  });
  const links = $$('#jump a');
  const obs = new IntersectionObserver((ents) => ents.forEach((en) => { if (en.isIntersecting) links.forEach((a) => a.classList.toggle('active', a.getAttribute('href') === '#' + en.target.id)); }), { rootMargin: '-140px 0px -60% 0px' });
  $$('main > section').forEach((s) => obs.observe(s));
  let rt; window.addEventListener('resize', () => { clearTimeout(rt); rt = setTimeout(() => { if (S.d) { drawHeat(); renderTraffic(); renderSleeping(); } }, 150); });
  wireUpload();
}

function syncTop() {
  const h = $('header.top').offsetHeight, sb = $('#sourcebar').offsetHeight;
  document.documentElement.style.setProperty('--top-h', h + 'px');
  document.documentElement.style.scrollPaddingTop = (h + sb + 12) + 'px';
}
async function init() {
  wire();
  setTheme(document.documentElement.dataset.theme === 'light' ? 'light' : 'dark', false);
  syncTop(); new ResizeObserver(syncTop).observe($('header.top')); new ResizeObserver(syncTop).observe($('#sourcebar'));
  try { S.rules = JSON.parse(localStorage.getItem('ns-rules') || '{}') || {}; } catch { S.rules = {}; }
  S.rulesLate = !!localStorage.getItem('ns-rules-late'); $('#rulesLate').checked = S.rulesLate;
  try {
    S.ref = await api('/api/results');
    S.change = await api('/api/change/results').catch(() => null);
    if (!S.change) $('#runSeg').hidden = true;
    const health = await api('/api/health').catch(() => ({}));
    S.staticDeploy = health.mode === 'static';
    if (S.staticDeploy) { $('#rerun').hidden = true; $('#replayBtn').hidden = true; }
    $('#resultsInfo').textContent = `Python streaming pipeline · ${S.ref.perf.workers} workers · ${fmtN(S.ref.perf.rows_per_sec)} rows/s${S.staticDeploy ? ' · computed at deploy' : ''}`;
    S.iv = S.ref.incidents.find((i) => !i.planned)?.start_iv ?? 0;
    setDoc(S.ref, 'server'); setState('idle');
    refreshCopilotStatus();
    await syncTriageFromServer();
    if (Object.keys(changedRules()).length) toast('Custom rules active', 'Your saved rule changes apply to browser runs. Open ⚙ Rules to review.', css('--warning'));
  } catch (e) {
    console.error(e);
    try { S.defaultCfg = await (await fetch('config.json')).json(); } catch { /* no defaults */ }
    $('#sub').textContent = 'No pipeline results here — run your own dataset.';
    setMode('upload');
  }
}
init();
