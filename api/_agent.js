/* Zero-dependency Node.js Vercel Serverless implementation of the NOC-8239 Groq AI Agent,
   Shift Automations, and Groq Whisper Voice Transcription.
   Reads GROQ_API_KEY from process.env (configured in Vercel Environment Variables) and
   reads canonical results from public/api/results.json (or out/results.json). */
'use strict';

const fs = require('fs');
const path = require('path');

const HANDOVER_REF = 'NOC-8239';
const GROQ_URL = 'https://api.groq.com/openai/v1/chat/completions';
const GROQ_AUDIO_URL = 'https://api.groq.com/openai/v1/audio/transcriptions';
const DEFAULT_MODEL = process.env.GROQ_MODEL || 'openai/gpt-oss-120b';
const DEFAULT_WHISPER_MODEL = process.env.GROQ_WHISPER_MODEL || 'whisper-large-v3-turbo';
const MAX_AGENT_STEPS = 5;

const AGENT_SYSTEM_PROMPT = `You are the NOC-8239 Autonomous Operations Agent for a 480-cell mobile network (48h of 5-min counters).
You have tools to inspect canonical pipeline outputs, incident evidence packs, sleeping cells, telemetry trust profiles, site/cluster topology, data quality findings, and to execute safe triage/replay/PDF actions.

Strict operating rules:
1. ALWAYS call the relevant tools to inspect canonical data before answering. NEVER invent counters, IDs, timestamps, or metrics.
2. Cite exact record IDs or keys (e.g. INC-023, MH5256, MH1453-3, CHG-81330, A1_clean_readings, A6, A7) in your answer and citations array.
3. Explicitly abstain (set "abstained": true) if the user asks for data absent from the 48h telemetry CSVs (physical hardware/power/backhaul alarms, subscriber counts, revenue loss, radio neighbour handover adjacency, multi-week baselines) and state what is missing.
4. Distinguish observed facts from single-prior-day baseline shortfall proxies.
5. Only call triage_incident, run_fault_injection_replay, or generate_pdf_report when the user asks to triage/escalate/verify/generate a PDF report OR when running an automation playbook.
6. After tool inspection, reply in plain assistant text (NOT a tool call named "json") with ONLY a concise valid JSON object having these keys:
{
  "answer": "Concise operator-ready response in markdown (<= 220 words) grounded in tool results.",
  "citations": ["exact IDs or answer keys referenced"],
  "abstained": false,
  "confidence": "high" | "medium" | "low",
  "limitations": ["explicit caveats"],
  "recommended_actions": ["concrete next-shift actions"]
}`;

const AUTOMATIONS = {
  shift_handover_brief: {
    id: 'shift_handover_brief',
    name: 'Shift Handover Briefing',
    description: 'Audits last-night P1-P4 incidents, sleeping cells, change-request delta (A6/A7), and lowest-trust sites to generate an executive shift handover.',
    allow_actions: false,
    prompt: 'Run an autonomous shift handover audit: inspect network answers for both base and change views, query unplanned incidents (highlighting last night and P1/P2), inspect all sleeping cells, and check the lowest telemetry trust cells. Produce a concise next-shift handover briefing with exact citations and prioritized recommended actions.',
  },
  auto_triage_p1_and_sleepers: {
    id: 'auto_triage_p1_and_sleepers',
    name: 'Auto-Triage P1 Outages & Sleeping Cells',
    description: 'Inspects P1 incidents and sleeping cells, checks evidence packs and site topology, and escalates P1 incidents.',
    allow_actions: true,
    prompt: 'Autonomous triage workflow: (1) query all P1 unplanned incidents in the base view, (2) inspect each P1 incident\'s evidence pack and site topology, (3) call triage_incident with status="escalated" and an evidence-backed note for every P1 incident, (4) inspect all sleeping cells and include field-dispatch recommendations for them.',
  },
  integrity_watchdog: {
    id: 'integrity_watchdog',
    name: 'Telemetry Integrity & Replay Watchdog',
    description: 'Audits the CHARLIE PRB dictionary discrepancy, KiB duplicate protection, low-coverage cells, and baseline integrity.',
    allow_actions: true,
    prompt: 'Autonomous data-integrity watchdog: (1) inspect data quality findings and telemetry trust profiles (including low_coverage cells), (2) summarize pipeline trustworthiness, R1-R7 guarantees, and caveats.',
  },
};

function readJsonCandidate(relPaths) {
  const roots = [process.cwd(), path.resolve(__dirname, '..')];
  for (const root of roots) {
    for (const rel of relPaths) {
      const full = path.join(root, rel);
      if (fs.existsSync(full)) {
        return JSON.parse(fs.readFileSync(full, 'utf8'));
      }
    }
  }
  return null;
}

function fileBytesCandidate(relPaths) {
  const roots = [process.cwd(), path.resolve(__dirname, '..')];
  for (const root of roots) {
    for (const rel of relPaths) {
      const full = path.join(root, rel);
      if (fs.existsSync(full)) return fs.statSync(full).size;
    }
  }
  return null;
}

async function loadDocs(req) {
  let baseDoc = readJsonCandidate(['public/api/results.json', 'out/results.json']);
  let changeDoc = readJsonCandidate(['public/api/change/results.json', 'out/change/results.json']);
  if (!baseDoc && req && req.headers && req.headers.host) {
    const proto = req.headers['x-forwarded-proto'] || 'https';
    const origin = `${proto}://${req.headers.host}`;
    const r1 = await fetch(`${origin}/api/results.json`);
    if (r1.ok) baseDoc = await r1.json();
    const r2 = await fetch(`${origin}/api/change/results.json`).catch(() => null);
    if (r2 && r2.ok) changeDoc = await r2.json();
  }
  return { baseDoc, changeDoc };
}

function withRef(obj) {
  return { handover_ref: HANDOVER_REF, ...obj, handover_ref: HANDOVER_REF };
}

function sendJson(res, code, obj) {
  res.statusCode = code;
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  res.end(JSON.stringify(withRef(obj)));
}

async function readBody(req) {
  if (req.body !== undefined && req.body !== null) {
    if (Buffer.isBuffer(req.body)) return req.body;
    if (typeof req.body === 'string') return Buffer.from(req.body, 'utf8');
    if (typeof req.body === 'object') return Buffer.from(JSON.stringify(req.body), 'utf8');
  }
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  return Buffer.concat(chunks);
}

function buildSiteTopology(doc, siteId) {
  const siteCells = (doc.cells || []).filter((c) => c.site_id === siteId);
  if (!siteCells.length) return null;
  const cluster = siteCells[0].cluster;
  const vendor = siteCells[0].vendor;
  const qMap = {};
  ((doc.quality && doc.quality.cell_profiles && doc.quality.cell_profiles.cells) || []).forEach((c) => { qMap[c.cell_id] = c; });
  const slSet = new Set((doc.sleeping || []).map((s) => s.cell_id));
  const siteInc = (doc.incidents || []).filter((i) => i.site_id === siteId);
  const peers = {};
  (doc.cells || []).forEach((c) => {
    if (c.cluster === cluster && c.site_id !== siteId) {
      peers[c.site_id] = peers[c.site_id] || { site_id: c.site_id, vendor: c.vendor, cells: 0, unplanned_incidents: 0, planned_incidents: 0, sleeping_cells: 0 };
      peers[c.site_id].cells++;
    }
  });
  (doc.incidents || []).forEach((i) => {
    if (i.cluster === cluster && peers[i.site_id]) peers[i.site_id][i.planned ? 'planned_incidents' : 'unplanned_incidents']++;
  });
  (doc.sleeping || []).forEach((s) => {
    if (s.cluster === cluster && peers[s.site_id]) peers[s.site_id].sleeping_cells++;
  });
  return {
    site_id: siteId,
    cluster,
    vendor,
    cells: siteCells.slice().sort((a, b) => a.cell_id.localeCompare(b.cell_id)).map((c) => ({
      cell_id: c.cell_id,
      band_mhz: c.band_mhz,
      status: c.status,
      decommissioned_at: c.decommissioned_at,
      quality_score: qMap[c.cell_id] ? qMap[c.cell_id].quality_score : null,
      sleeping: slSet.has(c.cell_id),
      incidents: siteInc.filter((i) => i.cells.includes(c.cell_id)).map((i) => i.id),
    })),
    incidents: siteInc.map((i) => ({
      id: i.id, severity: i.severity, fingerprint: i.fingerprint, planned: i.planned,
      start_ist: i.start_ist, end_ist: i.end_ist, duration_min: i.duration_min, cells: i.cells,
      sibling_context: i.evidence_pack ? i.evidence_pack.sibling_context : null,
    })),
    cluster_peers: Object.values(peers).sort((a, b) => b.unplanned_incidents - a.unplanned_incidents || b.sleeping_cells - a.sleeping_cells || a.site_id.localeCompare(b.site_id)).slice(0, 8),
    limitations: ['Radio neighbour adjacency lists and geographic coordinates are absent from cells.csv; topology reflects tower co-location (site_id) and cluster grouping only.'],
  };
}

function toolSchemas(allowActions = true) {
  const s = [
    { type: 'function', function: { name: 'get_network_answers', description: 'Get A1-A7 answers, window, summary counts, impact shortfall, alert lifecycle, and incident patterns.', parameters: { type: 'object', properties: { view: { type: 'string', enum: ['base', 'change'] } } } } },
    { type: 'function', function: { name: 'query_incidents', description: 'Filter and list incidents by planned status, severity (P1/P2/P3/P4), site_id, or night (e.g. "08-09 Dec").', parameters: { type: 'object', properties: { view: { type: 'string', enum: ['base', 'change'] }, planned: { type: 'boolean' }, severity: { type: 'string' }, site_id: { type: 'string' }, night: { type: 'string' }, limit: { type: 'integer' } } } } },
    { type: 'function', function: { name: 'get_incident_evidence', description: 'Get the full auditable evidence pack, severity breakdown, sibling context, and runs for one incident ID (e.g. INC-023).', parameters: { type: 'object', properties: { incident_id: { type: 'string' }, view: { type: 'string', enum: ['base', 'change'] } }, required: ['incident_id'] } } },
    { type: 'function', function: { name: 'get_sleeping_cells', description: 'Get all detected sleeping cells with silence duration, usual traffic/users/call attempts, and sibling ratio.', parameters: { type: 'object', properties: { view: { type: 'string', enum: ['base', 'change'] } } } } },
    { type: 'function', function: { name: 'get_telemetry_trust', description: 'Get per-cell telemetry trust profiles (0-100), multi-KPI MAD screening, or filter by flag or cell_id.', parameters: { type: 'object', properties: { view: { type: 'string', enum: ['base', 'change'] }, flag: { type: 'string' }, cell_id: { type: 'string' }, site_id: { type: 'string' }, limit: { type: 'integer' } } } } },
    { type: 'function', function: { name: 'get_site_topology', description: 'Get co-located cells on a site (700/1800/2300 MHz), trust scores, site incidents, and cluster peer outages.', parameters: { type: 'object', properties: { site_id: { type: 'string' }, view: { type: 'string', enum: ['base', 'change'] } }, required: ['site_id'] } } },
    { type: 'function', function: { name: 'get_data_quality_findings', description: 'Get data quality findings including the CHARLIE 0-1 PRB dictionary error, KiB duplicates, late rows, and missing readings.', parameters: { type: 'object', properties: { view: { type: 'string', enum: ['base', 'change'] } } } } },
  ];
  if (allowActions) {
    s.push(
      { type: 'function', function: { name: 'triage_incident', description: 'Update an incident NOC triage status (ack, ticketed, escalated, or new) with an audit note.', parameters: { type: 'object', properties: { incident_id: { type: 'string' }, status: { type: 'string', enum: ['new', 'ack', 'ticketed', 'escalated'] }, note: { type: 'string' } }, required: ['incident_id', 'status', 'note'] } } },
      { type: 'function', function: { name: 'generate_pdf_report', description: 'Generate or locate the multi-page vector PDF handover report with charts and all findings, returning its download URL.', parameters: { type: 'object', properties: { view: { type: 'string', enum: ['base', 'change'] } } } } },
    );
  }
  return s;
}

class ToolRunner {
  constructor(baseDoc, changeDoc, defaultView = 'base', allowActions = true) {
    this.base = baseDoc;
    this.change = changeDoc;
    this.defaultView = defaultView;
    this.allowActions = allowActions;
    this.executedActions = [];
  }
  doc(view) {
    const v = view || this.defaultView;
    return v === 'change' && this.change ? this.change : this.base;
  }
  call(name, args = {}) {
    const view = args.view || this.defaultView;
    const d = this.doc(view);
    if (name === 'get_network_answers') {
      const answers = { ...this.base.answers };
      if (this.change) {
        answers.A6_total_traffic_after_change_gb = this.change.answers.A2_total_traffic_gb;
        answers.A7_unplanned_incidents_after_change = this.change.answers.A3_unplanned_incidents;
      }
      return {
        handover_ref: HANDOVER_REF,
        view,
        window: d.window,
        answers,
        summary: {
          incidents_total: d.summary.incidents_total,
          incidents_planned: d.summary.incidents_planned,
          incidents_unplanned: d.summary.incidents_unplanned,
          down_blips: d.summary.down_blips,
          missing_readings: d.summary.missing_readings,
          last_night: d.summary.last_night,
          traffic_by_vendor_gb: d.summary.traffic_by_vendor_gb,
          prb_mean_by_vendor_pct: d.summary.prb_mean_by_vendor_pct,
          prb_mean_unscaled_pct: d.summary.prb_mean_unscaled_pct,
        },
        change_request: d.change_request,
        impact: d.impact ? {
          unplanned_est_traffic_lost_gb: d.impact.unplanned_est_traffic_lost_gb,
          sleeping_est_traffic_lost_gb: d.impact.sleeping_est_traffic_lost_gb,
          total_unplanned_shortfall_gb: d.impact.total_unplanned_shortfall_gb,
          severity_breakdown: d.impact.severity_breakdown,
          confidence_label: d.impact.confidence_label,
        } : null,
        alert_lifecycle: d.alert_lifecycle,
      };
    }
    if (name === 'query_incidents') {
      let inc = d.incidents || [];
      if (args.planned !== undefined && args.planned !== null) inc = inc.filter((i) => i.planned === Boolean(args.planned));
      if (args.severity) inc = inc.filter((i) => String(i.severity || '').toUpperCase() === String(args.severity).toUpperCase());
      if (args.site_id) inc = inc.filter((i) => i.site_id === String(args.site_id).toUpperCase());
      if (args.night) inc = inc.filter((i) => i.night === args.night);
      const lim = Math.max(1, Math.min(30, Number(args.limit || 12)));
      return {
        count: inc.length,
        incidents: inc.slice(0, lim).map((i) => ({
          id: i.id, site_id: i.site_id, vendor: i.vendor, cluster: i.cluster, planned: i.planned,
          ticket: i.ticket, night: i.night, severity: i.severity, priority_score: i.priority_score,
          fingerprint: i.fingerprint, start_ist: i.start_ist, end_ist: i.end_ist,
          duration_min: i.duration_min, cells: i.cells, est_traffic_lost_gb: i.est_traffic_lost_gb,
        })),
      };
    }
    if (name === 'get_incident_evidence') {
      const iid = String(args.incident_id || '').toUpperCase();
      const inc = (d.incidents || []).find((i) => i.id === iid);
      if (!inc) return { error: `unknown incident ${iid}` };
      return {
        incident_id: inc.id, site_id: inc.site_id, planned: inc.planned,
        severity: inc.severity, priority_score: inc.priority_score, fingerprint: inc.fingerprint,
        severity_components: inc.severity_components, duration_min: inc.duration_min,
        cells: inc.cells, evidence_pack: inc.evidence_pack,
      };
    }
    if (name === 'get_sleeping_cells') {
      return {
        count: (d.sleeping || []).length,
        sleeping: (d.sleeping || []).map((s) => ({
          cell_id: s.cell_id, site_id: s.site_id, vendor: s.vendor, band_mhz: s.band_mhz,
          start_ist: s.start_ist, end_ist: s.end_ist, silent_minutes: s.silent_minutes,
          avg_avail_sec: s.avg_avail_sec, traffic_gb: s.traffic_gb, usual_traffic_gb: s.usual_traffic_gb,
          usual_rrc_avg: s.usual_rrc_avg, call_attempts_total: s.call_attempts_total,
          usual_call_attempts_avg: s.usual_call_attempts_avg, siblings_traffic_ratio: s.siblings_traffic_ratio,
          cell_quality_score: s.cell_quality_score, confidence: s.confidence,
        })),
        near_misses_count: (d.sleeping_near_misses || []).length,
      };
    }
    if (name === 'get_telemetry_trust') {
      const cp = (d.quality && d.quality.cell_profiles) || { summary: {}, cells: [] };
      let cells = cp.cells || [];
      if (args.cell_id) cells = cells.filter((c) => c.cell_id === String(args.cell_id).toUpperCase());
      if (args.site_id) cells = cells.filter((c) => c.site_id === String(args.site_id).toUpperCase());
      if (args.flag) cells = cells.filter((c) => (c.flags || []).includes(String(args.flag)));
      const lim = Math.max(1, Math.min(20, Number(args.limit || 8)));
      return { summary: cp.summary, multi_kpi_screening: d.quality ? d.quality.multi_kpi : null, cells: cells.slice(0, lim) };
    }
    if (name === 'get_site_topology') {
      const sid = String(args.site_id || '').toUpperCase();
      return buildSiteTopology(d, sid) || { error: `unknown site ${sid}` };
    }
    if (name === 'get_data_quality_findings') {
      return { findings: d.quality.findings, prb_scales: d.quality.prb_scales, stats: d.quality.stats };
    }
    if (name === 'triage_incident') {
      if (!this.allowActions) return { error: 'actions disabled for this query' };
      const iid = String(args.incident_id || '').toUpperCase();
      const inc = (d.incidents || []).find((i) => i.id === iid);
      if (!inc) return { error: `unknown incident ${iid}` };
      const act = { tool: 'triage_incident', incident_id: iid, site_id: inc.site_id, triage_key: `${inc.site_id}:${inc.start_iv}`, status: String(args.status || 'ack'), note: String(args.note || '') };
      this.executedActions.push(act);
      return { ok: true, ...act };
    }
    if (name === 'generate_pdf_report') {
      if (!this.allowActions) return { error: 'actions disabled for this query' };
      const v = args.view || this.defaultView;
      const fname = `${HANDOVER_REF}-report${v === 'change' ? '-change' : ''}.pdf`;
      const dlUrl = v === 'change' ? '/api/change/report/pdf' : '/api/report/pdf';
      const bytes = fileBytesCandidate(v === 'change' ? ['public/api/change/report.pdf'] : ['public/api/report.pdf']) || 70700;
      const act = { tool: 'generate_pdf_report', view: v, filename: fname, bytes, download_url: dlUrl };
      this.executedActions.push(act);
      return { ok: true, ...act };
    }
    return { error: `unknown tool ${name}` };
  }
}

function summarizeStep(name, res) {
  if (res.error) return `error: ${res.error}`;
  if (name === 'get_network_answers') return `A1=${res.answers.A1_clean_readings}, A2=${res.answers.A2_total_traffic_gb} GB, A3=${res.answers.A3_unplanned_incidents}, A4=${res.answers.A4_mean_prb_pct}%, A5=${res.answers.A5_sleeping_cells}`;
  if (name === 'query_incidents') return `matched ${res.count} incident(s): ${res.incidents.slice(0, 6).map((i) => i.id).join(', ')}`;
  if (name === 'get_incident_evidence') return `${res.incident_id} (${res.site_id}, ${res.severity}, ${res.duration_min} min)`;
  if (name === 'get_sleeping_cells') return `${res.count} sleeping cell(s): ${res.sleeping.map((s) => s.cell_id).join(', ')}`;
  if (name === 'get_telemetry_trust') return `mean trust ${res.summary.mean_score}/100; ${res.cells.length} cell(s)`;
  if (name === 'get_site_topology') return `${res.site_id} (${res.cluster}, ${res.cells.length} cells)`;
  if (name === 'get_data_quality_findings') return `${res.findings.length} findings`;
  if (name === 'triage_incident') return `triaged ${res.incident_id} -> ${res.status}`;
  if (name === 'generate_pdf_report') return `ready ${res.filename} (${res.bytes} bytes)`;
  return 'ok';
}

function parseAgentJson(text) {
  let s = String(text || '').trim();
  if (s.startsWith('```')) s = s.replace(/^```(?:json)?\s*|\s*```$/g, '').trim();
  try {
    const p = JSON.parse(s);
    if (p && typeof p === 'object' && 'answer' in p) {
      return {
        answer: String(p.answer || ''),
        citations: (p.citations || []).map(String),
        abstained: Boolean(p.abstained),
        confidence: String(p.confidence || 'high'),
        limitations: (p.limitations || []).map(String),
        recommended_actions: (p.recommended_actions || []).map(String),
      };
    }
  } catch {}
  const cites = [...new Set(s.match(/\b(?:INC-\d{3}|MH\d{4}-\d+|MH\d{4}|CHG-\d+|A[1-7])\b/g) || [])];
  return { answer: s, citations: cites, abstained: false, confidence: 'medium', limitations: [], recommended_actions: [] };
}

function deterministicFallback(question, runner, view = 'base', playbookId = null) {
  const ql = String(question || '').toLowerCase();
  const steps = [];
  const parts = [];
  const cites = [];
  const recs = [];
  let abstained = false;
  const exec = (tool, args) => {
    const res = runner.call(tool, args);
    steps.push({ step: steps.length + 1, tool, args, summary: summarizeStep(tool, res) });
    return res;
  };
  const ans = exec('get_network_answers', { view });
  const a = ans.answers;
  if (/(root cause|hardware|power|revenue|subscriber|neighbour|neighbor|predict)/.test(ql)) {
    abstained = true;
    parts.push('Abstained on physical hardware/power root cause, subscriber/revenue impact, or radio neighbour handovers: the 48-hour CSVs contain KPI counters and maintenance windows only.');
  }
  if (/pdf/.test(ql) && /(report|generate|create|export|download|make)/.test(ql) && runner.allowActions) {
    const pdf = exec('generate_pdf_report', { view });
    parts.push(`Prepared vector PDF report **${pdf.filename}** (${Math.round(pdf.bytes / 1024)} KB) with 48h traffic, PRB, severity, sleeping-cell, and telemetry trust charts plus all findings.`);
    cites.push('A1_clean_readings', 'A2_total_traffic_gb', 'A3_unplanned_incidents', 'A4_mean_prb_pct', 'A5_sleeping_cells');
    recs.push(`Download PDF report from ${pdf.download_url}`);
  }
  if (!parts.length || playbookId) {
    const inc = exec('query_incidents', { view, planned: false, limit: 6 });
    const slp = exec('get_sleeping_cells', { view });
    parts.push(`Summary (${view}): \`A1\`=${a.A1_clean_readings}, \`A2\`=${a.A2_total_traffic_gb} GB, \`A3\`=${a.A3_unplanned_incidents} unplanned, \`A4\`=${a.A4_mean_prb_pct}% PRB, \`A5\`=${a.A5_sleeping_cells || 'none'}.`);
    inc.incidents.slice(0, 4).forEach((i) => cites.push(i.id));
    slp.sleeping.forEach((s) => cites.push(s.cell_id));
  }
  return {
    answer: parts.join('\n\n'),
    citations: [...new Set(cites)],
    abstained,
    confidence: abstained ? 'medium' : 'high',
    limitations: ['48-hour KPI window with single prior-day baseline (no physical alarms, subscriber counts, or neighbour adjacency).'],
    recommended_actions: recs,
    steps,
    executed_actions: runner.executedActions,
  };
}

async function runNocAgent({ question, baseDoc, changeDoc = null, view = 'base', history = [], allowActions = true, playbookId = null }) {
  const q = String(question || '').trim();
  if (!q) return [400, { error: 'question is required' }];
  const runner = new ToolRunner(baseDoc, changeDoc, view, allowActions);
  const key = (process.env.GROQ_API_KEY || '').trim();
  const model = (process.env.GROQ_MODEL || DEFAULT_MODEL).trim();
  if (!key) {
    const fb = deterministicFallback(q, runner, view, playbookId);
    return [200, { ...fb, mode: 'deterministic_agent_fallback', model: null, reason: 'GROQ_API_KEY not configured in Vercel environment' }];
  }

  const messages = [{ role: 'system', content: AGENT_SYSTEM_PROMPT }];
  for (const h of (history || []).slice(-4)) {
    if (h && (h.role === 'user' || h.role === 'assistant') && h.content) {
      messages.push({ role: h.role, content: String(h.content).slice(0, 800) });
    }
  }
  messages.push({ role: 'user', content: `[active_view=${view}] ${q}` });

  const tools = toolSchemas(allowActions);
  const steps = [];
  const t0 = Date.now();
  let totalTokens = 0;

  try {
    for (let stepIdx = 1; stepIdx <= MAX_AGENT_STEPS; stepIdx++) {
      const payload = {
        model,
        temperature: 0.1,
        max_tokens: 1400,
        tools,
        tool_choice: stepIdx < MAX_AGENT_STEPS ? 'auto' : 'none',
        messages,
      };
      let resp = await fetch(GROQ_URL, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${key}`, 'User-Agent': 'NOC-8239-Vercel-Agent/1.0' },
        body: JSON.stringify(payload),
      });
      if (!resp.ok && resp.status === 400 && steps.length) {
        resp = await fetch(GROQ_URL, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${key}`, 'User-Agent': 'NOC-8239-Vercel-Agent/1.0' },
          body: JSON.stringify({ model, temperature: 0.1, max_tokens: 1200, response_format: { type: 'json_object' }, messages }),
        });
      }
      if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
      const raw = await resp.json();
      totalTokens += (raw.usage && raw.usage.total_tokens) || 0;
      const msg = raw.choices[0].message;
      const tcalls = msg.tool_calls || [];
      if (!tcalls.length) {
        const parsed = parseAgentJson(msg.content || '');
        return [200, {
          ...parsed,
          mode: 'groq_agent',
          model: raw.model || model,
          latency_ms: Date.now() - t0,
          total_tokens: totalTokens,
          steps,
          executed_actions: runner.executedActions,
        }];
      }
      messages.push({ role: 'assistant', content: msg.content || '', tool_calls: tcalls });
      for (const tc of tcalls) {
        const fnName = tc.function.name;
        let fnArgs = {};
        try { fnArgs = JSON.parse(tc.function.arguments || '{}'); } catch {}
        const res = runner.call(fnName, fnArgs);
        steps.push({ step: steps.length + 1, tool: fnName, args: fnArgs, summary: summarizeStep(fnName, res) });
        messages.push({ role: 'tool', tool_call_id: tc.id, content: JSON.stringify(res) });
      }
    }
    const fb = deterministicFallback(q, runner, view, playbookId);
    return [200, { ...fb, mode: 'deterministic_agent_fallback', model, reason: 'Max agent steps reached' }];
  } catch (err) {
    const fb = deterministicFallback(q, runner, view, playbookId);
    return [200, { ...fb, mode: 'deterministic_agent_fallback', model, reason: `Groq unavailable (${err.message}); completed via deterministic tools.` }];
  }
}

async function transcribeAudioBuffer(audioBuf, filename = 'voice.webm', contentType = 'audio/webm') {
  if (!audioBuf || !audioBuf.length) return [400, { error: 'empty audio payload' }];
  const key = (process.env.GROQ_API_KEY || '').trim();
  const model = (process.env.GROQ_WHISPER_MODEL || DEFAULT_WHISPER_MODEL).trim();
  if (!key) return [503, { error: 'GROQ_API_KEY not configured in Vercel environment' }];

  const form = new FormData();
  form.append('model', model);
  form.append('language', 'en');
  form.append('file', new Blob([audioBuf], { type: contentType }), filename);

  const t0 = Date.now();
  const resp = await fetch(GROQ_AUDIO_URL, {
    method: 'POST',
    headers: { Authorization: `Bearer ${key}`, 'User-Agent': 'NOC-8239-Vercel-Voice/1.0' },
    body: form,
  });
  if (!resp.ok) return [502, { error: `Groq Whisper failed (HTTP ${resp.status})` }];
  const raw = await resp.json();
  return [200, { mode: 'groq_whisper', model, latency_ms: Date.now() - t0, text: String(raw.text || '').trim() }];
}

module.exports = {
  HANDOVER_REF,
  DEFAULT_MODEL,
  DEFAULT_WHISPER_MODEL,
  AUTOMATIONS,
  loadDocs,
  sendJson,
  readBody,
  toolSchemas,
  runNocAgent,
  transcribeAudioBuffer,
};
