RECEIPT: DGP1.eyJ2IjoxLCJyIjoiMjMxMDU3IiwibiI6IkthcnRoaWsgSmFuYXJkaGFuIiwicyI6MTc5NzIyNjg0NjE1NiwiYSI6eyJhMSI6IjI3MjkwMyIsImEyIjoiNjgxMDkuMjgiLCJhMyI6IjIyIiwiYTQiOiI0Mi4xNCIsImE1IjoiTUgxNDUzLTMsTUg1Mjg4LTMsTUg2MTQ5LTEsTUg3MDkxLTIsTUg5OTcwLTIiLCJhNiI6IjY4MTEzLjEwIiwiYTciOiIxOCJ9LCJ0Ijp7ImExIjpbMzM3MDM4OCwzMzcwMzg4XSwiYTIiOlszMzc3MTM4LDMzNzcxMzhdLCJhMyI6WzMzODU5NTYsMzM4NTk1Nl0sImE0IjpbMzM5MzEyNSwzMzkzMTI1XSwiYTUiOlszNDA0MTk1LDM0MDQxOTVdLCJhNiI6WzUxODc5MjAsNTE4NzkyMF0sImE3IjpbNTE5NjI4MCw1MTk2MjgwXX0sImNyIjo0Mzk1MTQ1LCJnIjo1MjA1MTIyfQ.oak1xn

<div align="center">

# ☾ Night Shift Handover

**A streaming pipeline and a live NOC console for 48 hours of 5-minute counters from 480 mobile-network cells.**
What broke last night · how much traffic the network carried · which cells look healthy but carry nothing.

[![Live console](https://img.shields.io/badge/live%20console-night--shift--handover.vercel.app-000?logo=vercel)](https://night-shift-handover.vercel.app)
![Python](https://img.shields.io/badge/python-3.9%2B%20·%20stdlib%20only-3776ab?logo=python&logoColor=white)
![Dependencies](https://img.shields.io/badge/dependencies-none-2ea44f)
![Tests](https://img.shields.io/badge/tests-17%20passing-2ea44f)
![handover_ref](https://img.shields.io/badge/handover__ref-NOC--8239-9887ef)

[Answers](#-answers) · [Run it](#-run-it) · [Console](#-the-console) · [3D RAN Twin](#-3d-ran-digital-twin--telecom-uiux) · [AI Agent &amp; USP](#-additional-usp-features-groq-ai-agent--vector-pdf) · [Pipeline](#-the-pipeline) · [Rules](#-the-rules-as-implemented) · [Sleeping cells](#-sleeping-cells) · [Dictionary error](#-what-the-dictionary-gets-wrong) · [Change request](#-change-request) · [Rows/s](#-rows-per-second) · [What I cut](#-what-i-cut)

<img src="docs/overview-telecom.png" alt="Telecom Command Console: live RAN ticker, 3-sector RF radar, carrier band health, A1–A7 answers &amp; USP trust strip" width="900">

</div>

---

<!-- ARCH-OVERVIEW:START -->
## 🏗️ Architecture at a Glance

**Live console:** [night-shift-handover.vercel.app](https://night-shift-handover.vercel.app)

### Architecture diagram

```mermaid
flowchart LR
    CSV["kpi_5min.csv<br/>48 h · 480 cells"] --> RD["Reader<br/>crc32(site) % N routing<br/>+ 2 h watermark"]
    LATE["kpi_late.csv<br/>correction feed"] --> RD
    RD --> W1["Worker 1"] & W2["Worker 2"] & WN["Worker N"]
    W1 & W2 & WN --> MG["Merge + detect<br/>rules R1–R7 · incidents · sleeping cells"]
    MG --> Q["Telemetry trust<br/>MAD screening"]
    MG --> OUT[("out/results.json")]
    Q --> OUT
    OUT --> API["server.py / Vercel API"]
    API --> UI["NOC console<br/>HTML · CSS · JS · Three.js RAN twin"]
    API --> AG["Groq NOC copilot<br/>gpt-oss-120b + Whisper v3 turbo"]
    API --> PDF["Vector PDF handover report"]
    AG --> UI
```

### Basic workflow

1. The **reader** streams the 5-minute counter file one line at a time, routes each site to a worker by `crc32(site) % N`, and attaches a watermark (newest interval − 2 h) to every batch.
2. **Workers** (separate processes) de-duplicate rows, compute counter deltas, handle resets and gaps, and finalise each interval once the watermark passes it.
3. The **merge** step joins worker timelines, applies rules R1–R7, groups faults into incidents (P1–P4) and flags *sleeping cells* (healthy-looking cells that carry no traffic).
4. A **quality** pass gives every cell a telemetry-trust score (0–100) using coverage, duplicate conflicts, restarts and MAD outlier screening.
5. `server.py` (or the Vercel functions) serves the results to the **console**: answers, incident list, traffic charts and a 3D RAN digital twin.
6. Operators can ask the **Groq copilot** by text or voice (Whisper), run one-click shift automations, replay 6 fault-injection scenarios, and export a vector PDF handover.

### Tech stack

| Layer | Technologies |
|---|---|
| Pipeline | Python 3.9+ standard library only (`multiprocessing`, `csv`, `json`), no third-party packages |
| API | `http.server` (local), Vercel serverless functions (Node.js) |
| Frontend | Plain HTML, CSS, JavaScript, Three.js (3D RAN twin) |
| AI | Groq API: `openai/gpt-oss-120b` (copilot), `whisper-large-v3-turbo` (speech-to-text), Web Speech API (text-to-speech) |
| Reports | Pure-Python multi-page vector PDF writer |
| Testing | `unittest` (rules, worker invariance, replay) |
| Hosting | Vercel |

### Algorithms

| Algorithm | Purpose |
|---|---|
| **Hash partitioning** (`crc32 % N`) | Keeps each site on one worker so results do not depend on worker count |
| **Watermark-based stream finalisation** | Finalises an interval only when no late row can still arrive (bounded lateness of 2 h) |
| **Counter-delta with reset/gap handling** | Turns cumulative counters into per-interval traffic |
| **Median Absolute Deviation (MAD)** | Robust outlier screening on call-drop and other KPIs |
| **Deterministic signature grouping** | Clusters faults into incidents with fingerprints (a DBSCAN-style ML clustering is noted as future work once multi-week history exists) |
| **Fault-injection replay** | 6 synthetic scenarios that verify 0.0000 GB traffic-reconciliation error |

No trained ML model is used; the copilot calls a hosted LLM.
<!-- ARCH-OVERVIEW:END -->

## 📋 Answers

From this dataset, produced by `python3 -m pipeline.run`:

| | Question | Answer |
|---|---|---|
| **A1** | Clean readings (after R1) | **272903** |
| **A2** | Total traffic, GB (R3) | **68109.28** |
| **A3** | Unplanned incidents (R4–R6) | **22** over 48 h, plus 5 planned and 12 one-interval blips |
| **A4** | Mean PRB, % (R7) | **42.14** (33.51 if CHARLIE is left unscaled; [see the dictionary error](#-what-the-dictionary-gets-wrong)) |
| **A5** | Sleeping cells | **MH1453-3,MH5288-3,MH6149-1,MH7091-2,MH9970-2** |
| **A6** | Total traffic after the change, GB | **68113.10** ([change request](#-change-request): `kpi_late.csv` added) |
| **A7** | Unplanned incidents after the change | **18** (3 down intervals; −5 too short, +1 outage the late rows reveal) |

> [!NOTE]
> **Checked three ways.** A1–A7 come from the Python streaming pipeline. `tools/verify_pandas.py` recomputes A1–A4 and A6/A7 independently, loading the whole file into pandas the slow, obvious way. The in-browser engine (`tools/check_browser_engine.js`) reproduces every answer, incident, sleeping cell and status square exactly, before and after the change request. All three agree.

### What broke last night

The feed ends at 05:30 IST on 9 Dec, so "last night" is **8 Dec 18:00 → 9 Dec 06:00 IST**:

- **3 unplanned:** MH5256 (whole site, 90 min), MH5540-3 (60 min), MH3870-2 (60 min).
- **2 planned:** MH2612 and MH2414, both inside their approved windows.

The night before (7–8 Dec) was busier: 9 unplanned and 3 planned. The console shows both nights side by side. A3 counts the whole 48 h, as the rules define it.

---

## 🚀 Run it

Requires **Python 3.9+**. Nothing to install.

```bash
git clone https://github.com/karthikj30/Night-shift-handover_Karthik.git
```

```bash
cd Night-shift-handover_Karthik
```

```bash
python3 -m pipeline.run --workers 4
```

```bash
python3 -m pipeline.run --workers 4 --change-request
```

```bash
python3 server.py
```

Then open **http://localhost:8000**. The second command is the change request (A6/A7, written to `out/change/`). `server.py` runs both by itself if their output is missing (`--rerun` forces fresh runs; `--port` changes the port).

| Command | What it does |
|---|---|
| `python3 -m pipeline.run --workers 4` | stream `data/kpi_5min.csv` through 4 workers → `out/results.json` |
| `python3 -m pipeline.run --workers 4 --change-request` | the change request: `kpi_late.csv` as a correction feed + 3 down intervals → `out/change/` (A6/A7) |
| `python3 -m pipeline.run --late FILE --set KEY=VALUE` | the same pieces by hand: any late file, any `config.json` override |
| `python3 -m pipeline.run --workers 4 --rate 20000` | replay the file as a live feed at 20k rows/s; follow it on `GET /api/progress` |
| `python3 -m unittest -v` | rules R1–R7, worker invariance, trust profiles, evidence packs &amp; replay suite |
| `python3 -m pipeline.replay` | synthetic fault-injection verification (6 scenarios, reconciliation error &amp; F1) |
| `python3 -m pipeline.copilot --auto shift_handover_brief` | run an autonomous Groq NOC shift playbook (`--ask "..."` for interactive queries) |
| `python3 -m pipeline.report_pdf [--change-request]` | generate multi-page vector PDF report with embedded charts &amp; all findings |
| `python3 tools/bench.py --workers 1 4 --runs 5` | rows/s with 1 and 4 workers |
| `pip install pandas && python3 tools/verify_pandas.py [--change-request]` | independent recomputation of A1–A4 (or A6/A7) |
| `node tools/check_browser_engine.js [--change-request]` | checks that the in-browser engine matches the Python output exactly |

Input paths default to `data/`; override them with `--input --cells --maintenance --config --out`.

**Deployed copy:** https://night-shift-handover.vercel.app redeploys on every push to `main`. The build (`vercel.json` → `tools/export_static.py`) runs the same streaming pipeline and pre-renders every API document to `public/api/*.json`; each still carries `handover_ref`. Live replay, uploads and the Rules panel all work there too, because they run in the browser. Only **Re-run pipeline** (the Python one) needs `python3 server.py`.

---

## 🖥 The console

One page in plain HTML, CSS and JS. No build step, no framework, no login.

### Three data sources, one switch at the top

| Source | What happens |
|---|---|
| **📊 Pipeline results** | the document produced by the Python streaming pipeline, the measured one. **↻ Re-run pipeline** runs it again with the current `config.json`. |
| **● Live replay** | the bundled `kpi_5min.csv` is streamed into the browser **as a live feed** and split across **Web Workers** by site, with the same R1–R7 logic. Each panel updates as intervals close. A red line marks the feed edge on the map, incidents flash into the table, and a toast announces each new outage or sleeping cell. Speed ranges from 1 interval/s (5 min per second) to max; you can pause or stop. Tick **change request** to replay `kpi_late.csv` after the feed with the 3-interval rule. |
| **⬆ Your dataset** | drop your own `kpi_5min.csv` (and optionally `cells.csv`, `maintenance.csv` and a late file like `kpi_late.csv`). Headers are checked, the time window is read from the file, and unknown cells are added with vendor `UNKNOWN`. Everything runs locally: **files never leave the browser**. |

<img src="docs/live.png" alt="Live replay: the feed is half-way through 8 Dec, answers are provisional, toasts announce new incidents" width="900">

### Panels

- **Answers A1–A7.** A6/A7 sit in their own row with a *What changed* list: each incident added or removed and why. **Original rules ⇄ After change request** at the top switches every panel between the two Python runs.
- **A1–A5** come with context. During a live run they are marked *provisional*. After a run with changed rules, each tile shows its **difference from the reference**. **Copy answers** puts them on the clipboard for the submission form.
- **What broke.** Last night vs the night before (click a card to filter), an **Alert lifecycle & repeat-offender sites** strip, then the incident table: unplanned / planned / all filter, priority (`P1`–`P4`) filter, deterministic fingerprint (`whole_site_outage`, `late_revealed_outage`, etc.), handover triage (`New` / `Ack` / `Ticketed`), free-text search (`/`), IST ⇄ UTC, duration, cells down, and estimated GB not carried. Click a row to see the incident **cell by cell as 5-minute squares** with the maintenance window drawn in, its **Evidence Pack & Severity Breakdown** (downloadable as JSON), and a **Site topology →** drawer showing co-located sectors and cluster peers. Single-interval blips and maintenance outcomes are listed separately.
- **🤖 Groq NOC AI Agent, Voice Assistant &amp; Shift Automations.** Drawer in the header (`🤖 Copilot`) backed by `POST /api/agent/run`, `POST /api/agent/transcribe`, and `POST /api/agent/automations/run` (`pipeline/copilot.py`). Runs a multi-step tool-calling loop over canonical pipeline tools (`query_incidents`, `get_incident_evidence`, `get_sleeping_cells`, `get_telemetry_trust`, `get_site_topology`, `triage_incident`, `run_fault_injection_replay`, `generate_pdf_report`), shows its tool trace and executed actions, returns clickable record citations, and abstains on unobservable data (physical root cause, subscriber/revenue loss, neighbour adjacency). Supports **two-way voice** via Groq Whisper (`whisper-large-v3-turbo` with browser SpeechRecognition fallback) + Web Speech synthesis (`🔊 Auto-speak`), and includes three one-click shift automations (*Shift Handover Brief*, *Auto-Triage P1 &amp; Sleepers*, *Integrity &amp; Replay Watchdog*).
- **📄 Vector PDF Report &amp; Telecom UI/UX.** **📄 PDF Report** in the header (or asking the AI agent by text/voice) generates a multi-page pure-Python vector PDF (`pipeline/report_pdf.py`) with 48 h traffic, PRB, priority, sleeping-cell evidence, and telemetry trust charts plus all findings. Styled with `Space Grotesk` + `JetBrains Mono`, an animated RF tower beacon, and a live **RF Spectrum &amp; Carrier Health** ribbon (`700` / `1800` / `2300 MHz`).
- **Network map.** Every cell × every 5-minute interval, grouped by cluster, coloured up / partial / missing / decommissioned / blip / unplanned / planned / sleeping, with approved windows as dashed boxes. Hover for detail; click to open. Below it, a **time scrubber** (▶ play, ← →) shows every site as a 3-cell tile at that moment.
- **Traffic.** Network and per-vendor GB, hourly or per 5 min, with incident starts marked. **PRB by vendor** has a toggle that shows CHARLIE *as reported*, so the dictionary error is visible.
- **Sleeping-cell suspects.** One evidence card per cell: silent stretch, users &amp; call attempts now vs usual, cell trust score, siblings on the same tower, and a "this day vs the other day" chart with the silence shaded.
- **Data notes &amp; telemetry trust.** Every finding below, multi-KPI robust MAD screening on call-drop rates, this run's rows/s, duplicates, late rows, restarts, peak memory, a filterable **Per-Cell Telemetry Trust Profile** table (0–100 descriptive score), and an interactive **Verify fault-injection replay** button.
- **Handover note.** Ready-to-paste markdown for the next shift; copy or download it.
- **⚙ Rules.** Every rule threshold as a form. **Run with these rules** re-streams the feed and shows a **reference vs this run** table of A1–A5. That is how the change request (A6/A7) is answered in the UI.
- **Light and dark themes.** The page follows your OS setting on first visit; ☀/☾ in the header (or `l`) switches, and the choice is remembered. The map, charts and status colours are re-read from the theme, so both modes are drawn for their own background, not inverted.
- Keyboard: `←` `→` step, `space` play, `/` search, `t` time zone, `l` theme, `?` help, `Esc` close.

<img src="docs/map-light.png" alt="Network map in the light theme" width="900">

<img src="docs/sleeping.png" alt="Sleeping-cell cards with evidence and this-day vs other-day traffic" width="900">

---

## 🛸 3D RAN Digital Twin &amp; Telecom UI/UX

A zero-dependency interactive 3D engine (`console/ran3d.js`) renders the active dataset and `#slider` timeline cursor in real time using custom 3D perspective projection (drag to orbit, scroll to zoom, click any 3D tower/sector/bar to inspect) alongside bespoke telecom typography (`Syne`, `Space Grotesk`, `JetBrains Mono`), a scrolling `RAN TELEMETRY · NOC-8239` ticker, a sweeping 3-sector RF azimuth radar, and `700 / 1800 / 2300 MHz` carrier-band health ribbons.

### 1. 160-Site Hexagonal RAN Constellation
Extrudes all `160` sites (`480` directional cells) by cluster with 3-sector antenna crowns, pulsing fault beacons, animated S1/X2 backhaul packet arcs from the core aggregation node, and switchable elevation metrics (*Outage impact &amp; sleeping*, *Live status @ scrubber*, *Sleeping-cell spotlight*, *Telemetry trust deficit*).

<img src="docs/ran3d-clusters.png" alt="3D RAN Digital Twin: 160-site hexagonal constellation with P1 MH5256 beacon and S1/X2 backhaul arcs" width="900">

### 2. 3D Macro Cell Tower Mast Inspector (`0° / 120° / 240°` RF Cones)
Focuses on any tower (with one-click jump buttons for **⚡ Top P1 Mast** and **☾ Sleeping Mast**) to render a 3-legged lattice tower with volumetric 3D RF radiation cones and propagating wavefronts per sector. Clicking any RF sector opens its counter drawer directly.

<img src="docs/ran3d-mast.png" alt="3D Cell Tower Mast Inspector: MH5256 lattice tower with 700, 1800, and 2300 MHz volumetric RF cones" width="900">

### 3. 3D 48h Traffic, Vendor &amp; Fault Skyline
Projects all `48` hours across `ALPHA`, `BRAVO`, and `CHARLIE` depth lanes (`Z`), pairing carried traffic height with crimson incident spires and a translucent 3D laser plane synced to the timeline scrubber.

<img src="docs/ran3d-skyline.png" alt="3D 48h Traffic and Fault Skyline across ALPHA, BRAVO, and CHARLIE lanes" width="900">

---

## ✨ Additional USP Features, Groq AI Agent &amp; Vector PDF

### Incident Severity (`P1`–`P4`), Fingerprints, Evidence Packs &amp; Handover Triage
Incidents are ranked with explainable severity scores (`P1`–`P4`), deterministic fingerprints (`whole_site_outage`, `multi_cell_outage`, `single_cell_outage_with_reset`, `late_revealed_outage`), downloadable JSON evidence packs (`GET /api/incidents/<id>/evidence`), a 3-sector site topology drawer (`GET /api/topology/<site_id>`), alert lifecycle suppression stats, and shared triage states (`New` → `Ack` → `Ticketed` → `Escalated`) via `/api/triage`.

<img src="docs/incidents-evidence.png" alt="What broke panel with Incident Evidence Pack drawer, 5-min cell strips, severity breakdown and triage" width="900">

### Groq NOC AI Agent, Voice Assistant &amp; One-Click Shift Automations
Built into both local `server.py` (`pipeline/copilot.py`) and zero-dependency Vercel Serverless Functions (`api/_agent.js`, `api/copilot/status.js`, `api/agent/run.js`, `api/agent/automations/*.js`, `api/agent/transcribe.js`) using `GROQ_API_KEY`:
- **Multi-step tool-calling agent** (`openai/gpt-oss-120b` with deterministic local fallback when unconfigured) executing canonical lookups (`query_incidents`, `get_incident_evidence`, `get_sleeping_cells`, `get_telemetry_trust`, `get_site_topology`, `triage_incident`, `run_fault_injection_replay`, `generate_pdf_report`) with transparent tool traces, clickable citations, and strict abstention on unobservable claims.
- **Two-way Voice Assistant**: **🎤 Speak query** records microphone audio to `POST /api/agent/transcribe` (Groq `whisper-large-v3-turbo`, with Web Speech fallback) and **🔊 Auto-speak replies** reads answers aloud via Web Speech synthesis.
- **Three One-Click Shift Playbooks**: *Shift Handover Brief*, *Auto-Triage P1 &amp; Sleepers*, and *Integrity &amp; Replay Watchdog*.

<img src="docs/groq-agent-voice.png" alt="Groq NOC AI Agent drawer with Shift Automations, Whisper voice input, live gpt-oss-120b trace and clickable citations" width="900">

### Telemetry Trust Profiles, Multi-KPI MAD Screening &amp; Fault-Injection Replay
- **Per-Cell Telemetry Trust (`0–100`)**: Scores every cell using observed coverage vs expected intervals, KiB/value duplicate conflicts, unexpected restarts, and late-row rebuilds (`GET /api/quality/cells`), plus robust MAD screening on call-drop rates.
- **Fault-Injection Replay Suite (`pipeline/replay.py`)**: Runs `6` deterministic synthetic fault scenarios (`duplicate_kib_conflict`, `late_correction_feed`, `counter_reset_and_gap`, `site_overlap_partial_maint`, `sleeping_cell_vs_quiet_cell`, `charlie_fraction_prb`) verifying `0.0000 GB` traffic reconciliation error right from the UI (`▶ Verify fault-injection replay`) or `POST /api/replay`.

<img src="docs/telemetry-trust-replay.png" alt="Fault-injection replay verification (6/6 PASS) and Per-Cell Telemetry Trust Profile table" width="900">

### Pure-Python Multi-Page Vector PDF Report
Clicking **📄 PDF Report** in the header (or asking the Groq AI Agent to generate a PDF report) downloads a multi-page PDF 1.4 vector report (`pipeline/report_pdf.py` / `GET /api/report/pdf` / `GET /api/change/report/pdf`) containing A1–A7 summaries, 48h hourly traffic charts with unplanned markers, CHARLIE-rescaled PRB utilisation charts, priority &amp; trust bar charts, sleeping-cell comparisons, incident logs, maintenance audits, and dictionary findings.

<img src="docs/pdf-report.png" alt="Generated multi-page vector PDF report with 48h traffic, PRB utilisation and severity charts" width="900">

### API

Every JSON document includes **`"handover_ref": "NOC-8239"`**.

| GET | Returns |
|---|---|
| `/api/summary` | window, answers, summary, perf, config |
| `/api/answers` | A1–A7 (A6/A7 from the change-request run) |
| `/api/incidents?planned=false&site=MH3207&night=08-09 Dec` | incidents (+ blips), severity, priority score, fingerprint |
| `/api/incidents/<id>/evidence` | auditable incident evidence pack, baseline shortfall &amp; limitations |
| `/api/impact/summary` | estimated traffic shortfall proxy (outages + sleeping) &amp; priority mix |
| `/api/patterns` | deterministic incident fingerprint grouping, repeat-offender sites &amp; alert lifecycle |
| `/api/topology/<site_id>` | co-located cells on the site, sibling correlation &amp; cluster peer summary |
| `/api/copilot/status` | whether `GROQ_API_KEY` is configured on the server and available agent tools |
| `/api/triage` | persistent NOC incident triage log (`GET` / `POST`) synced between UI and agent |
| `/api/agent/automations` | available autonomous shift playbooks and recent execution history |
| `/api/report/pdf` | downloadable multi-page vector PDF report with embedded charts &amp; all findings |
| `/api/maintenance` | windows and what happened in them |
| `/api/sleeping` | suspects with evidence, near misses, method parameters |
| `/api/timeline` | status matrix for the map |
| `/api/traffic` | GB and PRB per interval per vendor |
| `/api/quality` | dictionary and data findings, counters, multi-KPI MAD screening |
| `/api/quality/cells?flag=low_coverage&limit=30` | per-cell 0–100 telemetry trust profiles &amp; component penalties |
| `/api/cells`, `/api/cell/<cell_id>` | cell metadata; one cell's full 48 h series + trust profile |
| `/api/handover` | handover note (markdown) |
| `/api/progress`, `/api/health`, `/api/results` | run progress, liveness, everything |
| `/api/change/...` | every endpoint above for the run after the change request, e.g. `/api/change/incidents` |
| **POST** `/api/rerun?workers=4` | re-run both pipelines with the current `config.json` |
| **POST** `/api/replay?workers=2` | run the 6-scenario synthetic fault-injection verification suite |
| **POST** `/api/agent/run` (or `/api/copilot/ask`) | run the multi-step tool-using Groq NOC AI Agent (`{"question": "...", "view": "base\|change"}`) |
| **POST** `/api/agent/automations/run` | execute an autonomous shift playbook (`{"playbook_id": "shift_handover_brief\|auto_triage_p1_and_sleepers\|integrity_watchdog"}`) |
| **POST** `/api/agent/transcribe` | transcribe recorded operator voice audio via Groq Whisper (`whisper-large-v3-turbo`) |

---

## ⚙ The pipeline

```mermaid
flowchart LR
    F[kpi_5min.csv<br/>278,401 rows] -->|one line at a time| R[Reader<br/>reads ts + cell_id only<br/>drops rows &gt; 2 h late R2<br/>routes by crc32 site % N]
    R -->|batches + watermark| W0[Worker 0]
    R -->|batches + watermark| W1[Worker 1]
    R -->|batches + watermark| Wn[Worker N-1]
    W0 & W1 & Wn -->|compact timelines| M[Merge + detect<br/>incidents R5/R6<br/>sleeping cells]
    M --> O[(out/results.json)]
    O --> S[server.py API] --> C[Console]
```

1. **Reader** (main process). It reads one line at a time and splits off only `ts` and `cell_id`; workers parse the rest. It tracks the newest interval seen. A row more than 2 h (24 intervals) behind that breaks the R2 promise, so it is counted and dropped (0 in this feed). Raw lines go to the worker that owns the site, in batches of 2,000. Each batch carries a **watermark**: newest interval minus 2 h. The queue is bounded, which gives backpressure.
2. **Workers** (separate processes). Each worker dedups open intervals as rows arrive (R1). Once the watermark passes an interval, no row can still arrive for it, so the worker **finalises** it in time order: counter delta (R3), down/up (R4), extend or close the cell's down run (R5), per-vendor PRB sums (R7). Only a compact per-cell timeline survives; raw rows are never kept.
3. **Partitioned by site, not cell.** The 3 cells of a tower live in the same worker, so site-level work stays local.
4. **Merge + detect.** This step does the network-wide work: merging overlapping runs into incidents, matching maintenance windows, finding sleeping cells, and building the status matrix.

**Memory:** peak **5,708 rows** buffered across all workers (2% of the file); worker peak RSS is about 31 MB.

---

## 📏 The rules as implemented

| Rule | Implementation | Test |
|---|---|---|
| **R1** | Per (cell, interval), keep the row with the highest `ingest_seq`, whatever order the copies arrive in. | `test_r1_…` |
| **R2** | Interval *t* is closed once a row for *t*+24 has been seen. Later rows for *t* are dropped and counted (`too_late`).  Change request: rows from a late file bypass this as a correction feed (see below). | `test_r2_…`, `test_change_request_…` |
| **R3** | Volume = reading − previous clean reading of that cell in time order. If lower, volume = reading (restart). First reading = 0. Missing rows in between don't matter: the next delta covers the gap. 1 GB = 10⁹ bytes. | `test_r3_…` |
| **R4** | Down only when `avail_sec == 0`. A partial `avail_sec` (1–299) is up. A missing row is "missing", never down. | `test_r4_r5_…` |
| **R5** | 2+ **consecutive** down intervals. A missing row breaks a run (a grey square is not an outage). Runs on one site that share an interval are merged, transitively. | `test_r5_…` |
| **R6** | Maintenance `start_ist/end_ist` are converted from IST (UTC+5:30). Planned only if [first down, last down] lies fully inside one window for that site. | `test_r6_…` |
| **R7** | Empty `prb_util` is left out. Vendors reporting a 0–1 fraction are scaled ×100. The mean is over all clean readings that have a value. | `test_r7_…` |

<details>
<summary><b>Brief checklist</b>: every line of the brief and where it is handled</summary>

| The brief asks for | Where |
|---|---|
| Read `kpi_5min.csv` row by row as a live feed, don't load it all | `pipeline/run.py` reader + watermark; peak 5,708 rows buffered; `--rate`; live replay in the console |
| More than one worker | `--workers N` processes partitioned by site; Web Workers in the browser |
| R1–R7 | see the table above; one unit test each |
| Picture 1: odometer counter | R3; 75 genuine restarts handled |
| Picture 2: squares, site overlap, planned window, single red ≠ incident, grey ≠ outage | the incident drawer draws this picture; 12 blips listed separately |
| Picture 3: available but no traffic when normally busy; quiet every day ≠ asleep | sleeping method compares with the same time on the other day |
| Console: incidents, map of all cells over time, sleeping suspects with evidence | "What broke", "Network map" + scrubber, "Sleeping-cell suspects" |
| No login screen | none |
| README: receipt on line 1, how to run, dictionary error, what was cut, rows/s with 1 & 4 workers | this file |
| Every JSON the API returns has `"handover_ref": "NOC-8239"` | `server.with_ref`, every static file, every browser-built document |
| Change request: late rows (> 2 h, R1 still applies) + 3 down intervals | correction feed in reader and workers; `--change-request`; A6/A7 |
| Public repo, commits every 30 min | git history |

</details>

---

## ☾ Sleeping cells

A cell is a suspect when, for **at least 6 consecutive intervals (30 min)**, all of these hold:

1. it reports itself available (`avail_sec > 0`, so it isn't down), **and**
2. it carried **0 bytes** with **0 connected users** (`rrc_conn`), **and**
3. at the same time of day on the other day (±1 slot), the same cell averaged **≥ 50 MB and ≥ 5 users** per interval. This is the "normally busy" test.

Missing rows neither break nor extend a silent stretch. A cell that is quiet at the same time every day fails test 3, so it is never flagged; many cells drop to 0 users overnight on both days, and none are. The baseline is symmetric (each day is compared with the other), so the method does not assume which day has the problem.

The result separates cleanly. The 5 suspects are silent for **32–59 intervals** (2.7–4.9 h) in slots where they usually serve 24–75 users. **No other cell has even 3** such intervals in a row. Their sibling cells on the same tower carried **0.96–1.05×** their usual traffic, so the area wasn't empty: that one cell stopped serving while still claiming to be up.

| Cell | Silent (IST, 8 Dec) | Minutes | Usual users | Usual GB in that window |
|---|---|---|---|---|
| MH5288-3 | 15:10–20:05 | 295 | 57.0 | 29.84 |
| MH1453-3 | 16:55–21:25 | 270 | 51.7 | 19.23 |
| MH6149-1 | 15:40–19:55 | 255 | 75.2 | 34.39 |
| MH9970-2 | 16:20–19:20 | 180 | 23.9 | 5.93 |
| MH7091-2 | 09:25–12:05 | 160 | 45.1 | 12.30 |

---

## ⚠ What the dictionary gets wrong

> [!IMPORTANT]
> **R7 says "PRB is a percentage, 0 to 100". For CHARLIE it is a 0–1 fraction.** The data wins.

| Vendor | Max `prb_util` | Mean | Reading |
|---|---|---|---|
| ALPHA | 99.5 | 42.18 | percent |
| BRAVO | 99.5 | 42.09 | percent |
| CHARLIE | **0.995** | **0.4215** | **fraction 0–1** |

CHARLIE has the same distribution as the others, divided by 100. The pipeline scales a vendor ×100 when it is listed in `config.json → prb_fraction_vendors`, or when auto-detect finds its maximum reading ≤ 1.0. Mean PRB is **42.14%**; taking the dictionary literally gives 33.51%. The console's PRB chart has an "as reported" toggle that shows the problem.

**Other things I checked, all consistent with the page:**

- **Duplicates.** 5,498 (cell, interval) pairs arrive twice. In 2,153 of them the copies disagree on `dl_bytes_total`, and the lower-`ingest_seq` copy is always about 1/1024 of the other (KiB, not bytes). R1 keeps the byte value. A first-copy-wins pipeline would create about 2,000 fake counter restarts.
- **Late rows.** The latest row is 115 min behind the newest seen, within R2's 2 h, so 0 are dropped.
- **Maintenance windows really are IST.** All 5 site outages that overlap a window fit fully inside it only after the −5:30 shift. Read as UTC, none would. 4 windows (MH7766, MH4282, MH3421, MH4594) saw no outage.
- **Decommissioned cells.** The 5 cells marked decommissioned send nothing after `decommissioned_at`. They are shown as decommissioned, not missing, and never counted as an outage.
- **Restarts.** 75 counter drops, all genuine: the readings after them keep climbing from the low value.
- **Missing readings.** 2,041 expected readings never arrived. They are grey on the map, never "down".

---

## 🔁 Change request

> **The request.** (1) *Late rows:* a collector was offline and has now sent what it held, in `kpi_late.csv`. These rows are more than 2 hours late; some fill gaps, some replace readings (R1 still applies). (2) *New rule:* an incident now needs **3** down intervals in a row, not 2.

| | Before | After | |
|---|---|---|---|
| **A6** total traffic, GB | 68109.28 | **68113.10** | +3.82 |
| **A7** unplanned incidents | 22 | **18** | −5 too short, +1 revealed |
| A1 clean readings | 272903 | 272981 | +78 gaps filled |

### How it is handled

The late rows break the pipeline's own promise: R2 drops anything more than 2 hours behind, and the workers have already closed those intervals. Loosening R2 for the whole feed would mean holding every interval open forever, so the late file is handled as a **correction feed** instead:

1. **Reader.** `kpi_late.csv` is streamed line by line *after* the main feed and routed to the same worker that owns the site. Batches are tagged `late`, so R2 doesn't drop them.
2. **Worker.** Each worker keeps the winning `ingest_seq` and counter reading per cell and interval (about 2 MB for the whole network, never raw rows).
   - A late row for an interval that is **still open** goes through the ordinary R1 merge. The 24 rows for the last 2 hours did this.
   - A late row for a **closed** interval is held; R1 among late copies is applied as they arrive.
3. **Rebuild.** At the end, every cell that received held rows is rebuilt from its kept readings plus the late ones, with R1 applied against what was kept (fill a gap, replace a lower `ingest_seq`, or lose to a higher one). The cell's old contribution is taken out of every total. R3 deltas, R4 status, R5 runs and R7 sums are recomputed in time order, so restarts, incidents and traffic all follow the corrected series. 6 cells were rebuilt.
4. **New rule.** `--set min_down_intervals=3`, a config value since day one; no code change.

**What the late rows changed.**

- **+1 incident: MH3944, whole site, 8 Dec 13:45–14:35 UTC (19:15–20:05 IST), 50 min.** The original feed had a gap there, then all three counters restarted. I had listed that as a "restart with no outage"; the held rows show the site was down the whole time.
- **−5 incidents:** MH5249, MH1189, MH8249, MH9863 and MH5696 were each down for exactly 2 intervals (10 min), which is now too short.
- **+3.82 GB:** +3.15 GB on MH3944, whose readings before the restart had been hidden by the gap, and +0.67 GB from 24 cells whose 23:55 reading the collector replaced with a later counter.

**Run it**

```bash
python3 -m pipeline.run --workers 4 --change-request
```

That is shorthand for `--late data/kpi_late.csv --set min_down_intervals=3 --out out/change`. Checks:

```bash
python3 tools/verify_pandas.py --change-request
```

```bash
node tools/check_browser_engine.js --change-request
```

The console shows both runs: **Original rules ⇄ After change request** at the top, A6/A7 tiles with the list of what changed, the **change request** tick box in live replay, a fourth drop zone for a late file in uploads, and **Load the change request** in ⚙ Rules. The unit test `test_change_request_late_rows_fill_gaps_and_replace_by_r1` covers fill, replace, ignore, the revealed outage and the 3-interval rule.

### Other rule changes

Every rule threshold lives in **`config.json`**, so most changes need no code change: edit the file, or pass `--set key=value` for one run, or use **⚙ Rules** in the console (it compares the original, the change-request run and your run side by side, and **Copy as JSON** gives the keys for `config.json`).

| Key | Default | Meaning |
|---|---|---|
| `late_tolerance_min` | 120 | R2 lateness promise (watermark) |
| `bytes_per_gb` | 1e9 | R3 unit (e.g. 1073741824 for GiB) |
| `down_when_avail_sec_at_most` | 0 | R4 threshold |
| `min_down_intervals` | 2 | R5 run length (3 after the change request) |
| `missing_row_breaks_run` | true | whether a grey square splits a run |
| `merge_overlapping_on_site` | true | R5 site merge |
| `maintenance_tz_offset_min` | 330 | window time zone (IST) |
| `maintenance_pad_before_min` / `_after_min` | 0 | grace periods around windows |
| `prb_fraction_vendors`, `prb_auto_detect_fraction` | ["CHARLIE"], true | R7 scaling |
| `night_start_hour_local`, `night_end_hour_local` | 18, 6 | what "last night" means |
| `sleeping.*` | see file | sleeping-cell thresholds |

---

## ⚡ Rows per second

**Python pipeline** (the measured one), from `python3 tools/bench.py`: 278,401 rows on a shared 4-vCPU cloud container. The time runs from the first line read until every worker has finished.

| Workers | First build (median of 5) | With the change-request bookkeeping (two sessions, medians of 5 and 7) |
|---|---|---|
| **1** | **303,302** rows/s | **169,480 – 227,475** rows/s |
| 2 | 427,355 | 302,330 |
| **4** | **592,770** rows/s | **413,836 – 504,564** rows/s |

This container's speed varies a lot between sessions. The unchanged first build, re-measured alongside the current code, gave 238,817 / 531,569. So most of the drop is the machine, and about 5% is the cost of keeping each reading's `ingest_seq` and counter for the correction feed. The number that holds across sessions is the speed-up: **4 workers ≈ 2.0–2.4× one worker**.

Scaling is sub-linear. With 4 workers on 4 CPUs, the single reader (reading lines, routing, pickling batches) becomes the bottleneck, and the reader plus 4 workers share 4 cores. Detection and output add about 0.7 s.

**In-browser engine** (an extra, not the graded pipeline): Chromium on the same machine, max-speed replay, 3 runs each. 1 Web Worker: 367k–413k rows/s; 4 Web Workers: 437k–507k rows/s.

---

## ✂ What I cut

- **No real arrival clock.** The feed has no arrival timestamp, so "late" is measured against the newest interval seen so far, the only clock the data offers.
- **Single reader.** Several readers on byte ranges would raise throughput, but they would break the "in the order they arrived" semantics the watermark relies on.
- **Two engines.** The live console runs a JavaScript twin of the Python engine, because a static deploy cannot run Python processes. Keeping two copies in step is a real cost; `tools/check_browser_engine.js` compares them field by field so drift is caught.
- **No geographic map.** `cells.csv` has no coordinates, so the "map" is a cell × time matrix plus a cluster/site tile view at a chosen instant.
- **Sleeping baseline** uses only the other day of the 48 h. With more history it should use a per-weekday median.
- **No database or auth**, by design; results are files in `out/`.

---

## 🗂 Layout

```
pipeline/run.py          reader, routing, watermark, output (CLI)
pipeline/worker.py       per-site worker: R1–R5, R7 sums, compact timelines
pipeline/detect.py       incidents (R5/R6), severity, evidence packs, sleeping cells, impact
pipeline/quality.py      per-cell telemetry trust profiles & multi-KPI MAD screening
pipeline/replay.py       controlled synthetic fault-injection verification suite
pipeline/copilot.py      evidence-grounded Groq AI NOC Agent, Whisper voice & shift automations
pipeline/report_pdf.py   pure-Python vector PDF report generator with embedded charts
pipeline/handover.py     markdown handover note
pipeline/common.py       config, reference data, time helpers
server.py                JSON API + console + bundled data (stdlib http.server)
console/                 index.html, app.js, ran3d.js, style.css
console/engine/          core.js (rules engine), worker.js (Web Worker), runner.js (live feed)
api/                     Vercel Node.js serverless endpoints for Groq Agent, Whisper, Automations & Triage
tests/test_rules.py      one test per rule + worker-count invariance
tests/test_usp_features.py  trust profiles, evidence packs, MAD screening, replay & API contract
tools/verify_pandas.py   independent recomputation of A1–A4
tools/check_browser_engine.js  browser engine vs Python, field by field
tools/bench.py           rows/s with 1/2/4 workers
tools/export_static.py   static + PDF build for Vercel
vercel.json              Vercel static rewrites + serverless function bundle config
config.json              every rule threshold
data/                    kpi_5min.csv, kpi_late.csv (change request), cells.csv, maintenance.csv
docs/                    console & 3D screenshots (overview-telecom, ran3d-*, incidents-evidence, groq-agent-voice, telemetry-trust-replay, pdf-report)
```
