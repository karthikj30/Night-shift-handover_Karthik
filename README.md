RECEIPT: <paste the receipt from the submission page here, on this line>

# Night Shift Handover

A streaming pipeline and a web console for 48 hours of 5-minute counters from 480 cells. It answers three questions: what broke last night, how much traffic the network carried, and which cells look healthy but carry nothing.

- **Pipeline**: Python 3 standard library. One reader streams `kpi_5min.csv` line by line and sends rows to N worker processes, partitioned by site. Memory stays at about 2 hours of rows.
- **Console**: one page in plain HTML and JS served by `server.py`, with a JSON API. There's no build step and no login.
- **No dependencies** for the pipeline, server, console or tests. pandas is only needed for the optional cross-check script.

## Answers (from this dataset)

| | Question | Answer |
|---|---|---|
| A1 | Clean readings (after R1) | **272903** |
| A2 | Total traffic, GB (R3) | **68109.28** |
| A3 | Unplanned incidents (R4–R6) | **22** over 48 h (plus 5 planned, 12 one-interval blips) |
| A4 | Mean PRB, % (R7) | **42.14** (33.51 if CHARLIE is left unscaled, see below) |
| A5 | Sleeping cells | **MH1453-3,MH5288-3,MH6149-1,MH7091-2,MH9970-2** |
| A6 | Total traffic after the change, GB | _pending: the change request has not been released yet_ |
| A7 | Unplanned incidents after the change | _pending_ |

**What broke last night.** The feed ends at 05:30 IST on 9 Dec, so "last night" is 8 Dec 18:00 → 9 Dec 06:00 IST:

- **3 unplanned**: MH5256 (whole site, 90 min), MH5540-3 (60 min), MH3870-2 (60 min).
- **2 planned**: MH2612 and MH2414, both inside their approved windows.

The night before (7–8 Dec) was busier: 9 unplanned and 3 planned. The console shows both nights side by side. The night hours are set in `config.json` (`night_start_hour_local`, `night_end_hour_local`). A3 counts the whole 48 h, as the rules define it.

**Live console:** https://night-shift-handover.vercel.app (read-only copy; API e.g. https://night-shift-handover.vercel.app/api/summary)

`tools/verify_pandas.py` recomputes A1–A4 independently with pandas, loading the whole file the slow, obvious way. All four match.

## How to run

Requires Python 3.9 or newer. Nothing to install.

```bash
git clone <this repo> && cd Night-shift-handover_Karthik
```

```bash
python3 -m pipeline.run --workers 4
```

```bash
python3 server.py
```

Then open http://localhost:8000. `server.py` runs the pipeline by itself if `out/results.json` is missing. `--rerun` forces a fresh run, and `--port` changes the port.

Other commands:

```bash
python3 -m unittest -v
```

```bash
python3 tools/bench.py --workers 1 4 --runs 5
```

```bash
pip install pandas && python3 tools/verify_pandas.py
```

```bash
python3 -m pipeline.run --workers 4 --rate 20000
```

The last one replays the file as a live feed at 20k rows/s. `out/progress.json` and `GET /api/progress` show how far it has got.

Input paths default to `data/`. Override them with `--input --cells --maintenance --config --out`.

## Deploy (Vercel)

Live at **https://night-shift-handover.vercel.app**. Every push to `main` redeploys it.

`vercel.json` builds a **read-only static copy**. The build runs `python3 tools/export_static.py`, which runs the same streaming pipeline and then pre-renders every API document into `public/api/*.json`, each still carrying `handover_ref`. Rewrites keep the URLs the same (`/api/summary`, `/api/cell/MH7091-2`, …). Serverless functions can't run a multi-process pipeline, so the deployed copy has no "Re-run pipeline" button and ignores query filters such as `?planned=false`. Run `python3 server.py` locally for the live version.

## Brief checklist

| The brief asks for | Where |
|---|---|
| Read `kpi_5min.csv` row by row as a live feed, don't load it all | `pipeline/run.py` reader: one line at a time, watermark; peak 5,708 rows buffered; `--rate` replays it live |
| More than one worker | `--workers N` processes, partitioned by site (`pipeline/worker.py`) |
| R1 duplicates, highest `ingest_seq` | worker dedup on open intervals; test `test_r1_…` |
| R2 rows ≤ 2 h late | reader drops anything later than newest − 2 h, exact per row; test `test_r2_…` |
| R3 running counter, restarts, first = 0, 1 GB = 10⁹ | worker `finalize`; test `test_r3_…` |
| R4 down only when `avail_sec` = 0, missing ≠ down | worker; grey "missing" on the map; test `test_r4_r5_…` |
| R5 ≥ 2 in a row; overlapping on one site = one | `detect.find_incidents`; test `test_r5_…` |
| R6 planned only if fully inside the site's window | IST → UTC conversion; test `test_r6_…` |
| R7 PRB 0–100, empty values left out | CHARLIE ×100 (dictionary finding); test `test_r7_…` |
| Picture 1: odometer counter | R3 as above, 75 restarts handled |
| Picture 2: squares, site overlap, planned window, single red ≠ incident, grey ≠ outage | incident drawer draws exactly this picture; 12 single blips listed separately |
| Picture 3: available but no traffic when normally busy; quiet every day ≠ asleep | sleeping-cell method compares with the same time on the other day |
| Console: incidents, map of all cells over time, sleeping suspects with evidence | `console/`: "What broke", "Network map" (+ time scrubber), "Sleeping-cell suspects" |
| No login screen | none |
| README: receipt on line 1, how to run, dictionary error, what was cut, rows/s 1 & 4 workers | this file |
| Every JSON the API returns has `"handover_ref": "NOC-8239"` | `server.with_ref`, also every static file |
| Commit at least every 30 min, public repo | git history; **the repository must be public** for submission |

## How the pipeline works

```
kpi_5min.csv ──line by line──► reader ──batches + watermark──► worker 0 … worker N-1 ──► merge ──► detect ──► out/results.json
                               │ reads only ts + cell_id                (owns whole sites)                    out/cell_series.json
                               │ drops rows > 2 h late (R2)
                               └ routes by crc32(site) % N
```

1. **Reader** (main process). It reads one line at a time and splits off only `ts` and `cell_id`. Workers parse the rest. It tracks the newest interval seen. A row more than 2 hours (24 intervals) behind that is later than R2 allows, so it's counted and dropped (this feed has 0). The raw line goes to the worker that owns the site, in batches of 2000. Each batch carries a **watermark**: newest interval minus 2 h.
2. **Workers** (separate processes). Each worker keeps open intervals in a dict and dedups them as rows arrive (R1, highest `ingest_seq` wins). Once the watermark passes an interval, no more rows can arrive for it, so the worker **finalises** it in time order:
   - volume from the running counter (R3)
   - down/up status (R4)
   - extending or closing the cell's down run (R5)
   - per-vendor PRB sums (R7)

   After that, only a compact per-cell timeline stays (one status byte plus volume, users, avail and PRB per interval). Raw rows are never kept. Peak buffered rows across all workers was **5,708** (2% of the file), and each worker's peak RSS is about 31 MB.
3. **Partitioning by site, not cell.** All 3 cells of a tower live in the same worker, so site-level work stays local and routing stays stable.
4. **Merge and detect** (main process). This step does the work that needs the whole network: merging overlapping runs into incidents, matching maintenance windows, finding sleeping cells, and building the status matrix for the map.

### The rules as implemented

| Rule | Implementation |
|---|---|
| R1 | Per (cell, interval) keep the row with the highest `ingest_seq`, whatever order the copies arrive in. |
| R2 | Interval *t* is closed once a row for *t*+24 has been seen. Rows for closed intervals are dropped and counted (`too_late`). |
| R3 | Volume = reading − previous clean reading of that cell in time order. If lower, volume = reading (restart). First reading = 0. Missing rows in between don't matter: the next delta covers the gap. 1 GB = 10⁹ bytes. |
| R4 | Down only when `avail_sec == 0`. A partial `avail_sec` (1–299) is up. A missing row is "missing", never down. |
| R5 | A run is 2+ **consecutive** down intervals. A missing row breaks a run, because the picture says a grey square is not an outage. Runs on the same site that share at least one interval are merged, transitively. Runs that only touch end to start are not merged. |
| R6 | Maintenance `start_ist/end_ist` are converted from IST (UTC+5:30). An incident is planned if [first down interval start, last down interval end] lies inside one window for its site. |
| R7 | Empty `prb_util` is left out. Vendors reporting a 0–1 fraction are scaled ×100 (see below). The mean is over all clean readings with a value. |

### Sleeping cells: method

A cell is a suspect when, for **at least 6 consecutive intervals (30 min)**, all of these hold:

- it reports itself available (`avail_sec > 0`, so it isn't down), and
- it carried **0 bytes** and had **0 connected users** (`rrc_conn`), and
- on the other day, at the same time of day (±1 slot), the same cell averaged ≥ 50 MB and ≥ 5 users per interval. This is the "normally busy" test.

Missing rows neither break nor extend a silent stretch. A cell that is quiet at the same time every day fails the "normally busy" test, so it's never flagged. Many cells go to 0 users overnight on both days, and none of them are flagged. The baseline is symmetric: each day is compared with the other, so the method doesn't assume which day has the problem.

The result separates cleanly. The 5 suspects have silent stretches of **32–59 intervals** (2.7–4.9 h) in slots where they usually serve 24–75 users. No other cell has even 3 such intervals in a row. As further evidence, the console shows each suspect's sibling cells on the same tower carrying **0.96–1.05×** their usual traffic. The area wasn't empty; that one cell stopped serving while still claiming to be up.

| Cell | Silent (IST, 8 Dec) | Minutes | Usual users | Usual GB in that window |
|---|---|---|---|---|
| MH5288-3 | 15:10–20:05 | 295 | 57.0 | 29.84 |
| MH1453-3 | 16:55–21:25 | 270 | 51.7 | 19.23 |
| MH6149-1 | 15:40–19:55 | 255 | 75.2 | 34.39 |
| MH9970-2 | 16:20–19:20 | 180 | 23.9 | 5.93 |
| MH7091-2 | 09:25–12:05 | 160 | 45.1 | 12.30 |

## What I found wrong in the dictionary (the data wins)

**R7 says "PRB is a percentage, 0 to 100". That's wrong for one vendor.** The per-vendor maximums over 48 h:

| Vendor | Max `prb_util` | Mean | Reading |
|---|---|---|---|
| ALPHA | 99.5 | 42.18 | percent |
| BRAVO | 99.5 | 42.09 | percent |
| CHARLIE | **0.995** | **0.4215** | **fraction 0–1** |

CHARLIE's numbers are the same distribution as the others divided by 100. The pipeline scales a vendor ×100 when it's listed in `config.json → prb_fraction_vendors` (CHARLIE), or when auto-detect finds its maximum reading ≤ 1.0. Mean PRB is **42.14%**; taking the dictionary literally would give 33.51%.

Other things I checked and found consistent with the page:

- **Duplicates.** 5,498 (cell, interval) pairs arrive twice. In 2,153 of them the copies disagree on `dl_bytes_total`, and the lower-`ingest_seq` copy is always ~1/1024 of the other (KiB, not bytes). R1 always keeps the byte value. A first-copy-wins pipeline would create about 2,000 fake counter restarts and inflate traffic badly.
- **Late rows.** The latest row is 115 min behind the newest row seen, so it stays within R2's 2 hours. 0 rows are dropped.
- **Maintenance windows really are IST.** All 5 site outages that overlap a window are fully inside it only after the −5:30 shift. Read as UTC, none would be. 4 windows (MH7766, MH4282, MH3421, MH4594) saw no outage.
- **Decommissioned cells.** The 5 cells marked decommissioned send no rows after their `decommissioned_at`. The map shows that as "decommissioned", not "missing", and it's never an outage.
- **Restarts.** There are 75 counter drops, all genuine: the following readings keep climbing from the low value. Most follow an outage. A few don't (for example, all 3 MH3944 cells at 14:50 UTC on 8 Dec).
- **Missing readings.** 2,041 expected readings never arrived. They're grey on the map.

## The console

`python3 server.py` → http://localhost:8000

- **Answer tiles** A1–A5, with context (traffic by vendor, PRB unscaled vs scaled).
- **Last night vs the night before.** Two cards with unplanned and planned counts and the sites affected; click one to filter the table.
- **What broke.** A table of incidents filterable by unplanned, planned or all, with free-text search. Times are in IST or UTC (toggle in the header), with duration, cells down and an estimate of the GB not carried (from the same cells' usual traffic at that time). Click a row to see the incident cell by cell as 5-minute squares, ±2 h around it, with the maintenance window drawn in. That's the same picture as the brief. It also lists single-interval blips, and the maintenance windows with whether work was actually seen.
- **Network map.** Every cell × every 5-minute interval on a canvas, grouped by cluster. The colours are up, partial, missing, decommissioned, blip, unplanned, planned and sleeping. Approved windows are dashed boxes. "Problem cells only" zooms in on affected sites, and "All 480 cells" shows everything. Hover shows details; click opens a cell or incident.
- **Time scrubber.** Play through the 48 h or use ← →. Every site is shown as a tile (3 cells each) at the selected moment, with live counts, network GB in that interval, and active incidents.
- **Traffic.** Network and per-vendor GB at hourly or 5-minute resolution, with unplanned incident starts marked; click to jump the map there. PRB by vendor has a toggle that shows CHARLIE "as reported", so the dictionary problem is visible.
- **Sleeping-cell cards.** Evidence numbers plus "this day vs the other day" traffic with the silent stretch shaded, and sibling behaviour. Near misses are listed too (none).
- **Data notes and pipeline.** Every finding above, plus the run's rows/s, duplicates, late rows, restarts and peak memory.
- **Handover note.** A ready-to-paste markdown summary for the next shift, with copy and download buttons.
- **Re-run pipeline** button, so a `config.json` edit can be shown live.

### API

Every JSON document includes `"handover_ref": "NOC-8239"`.

| GET | Returns |
|---|---|
| `/api/summary` | window, answers, summary, perf, config |
| `/api/answers` | A1–A5 |
| `/api/incidents?planned=false&site=MH3207` | incidents (+ blips) |
| `/api/maintenance` | windows and what happened in them |
| `/api/sleeping` | suspects with evidence, near misses, method parameters |
| `/api/timeline` | status matrix for the map |
| `/api/traffic` | GB and PRB per interval per vendor |
| `/api/quality` | dictionary and data findings, counters |
| `/api/cells`, `/api/cell/<cell_id>` | cell metadata; one cell's full 48 h series |
| `/api/handover` | handover note (markdown) |
| `/api/progress`, `/api/health`, `/api/results` | run progress, liveness, everything |
| **POST** `/api/rerun?workers=4` | re-run the pipeline with the current `config.json` |

## Configuration (for the change request)

Every rule threshold lives in `config.json`, so most change requests are a one-line edit followed by **Re-run pipeline**. No code changes are needed for these:

| Key | Default | Meaning |
|---|---|---|
| `late_tolerance_min` | 120 | R2 lateness promise (watermark) |
| `bytes_per_gb` | 1e9 | R3 unit (e.g. 1073741824 for GiB) |
| `down_when_avail_sec_at_most` | 0 | R4 threshold |
| `min_down_intervals` | 2 | R5 run length |
| `missing_row_breaks_run` | true | whether a grey square splits a run |
| `merge_overlapping_on_site` | true | R5 site merge |
| `maintenance_tz_offset_min` | 330 | IST |
| `maintenance_pad_before_min` / `_after_min` | 0 | widen windows (grace periods) |
| `prb_fraction_vendors`, `prb_auto_detect_fraction` | ["CHARLIE"], true | R7 scaling |
| `sleeping.*` | see file | sleeping-cell thresholds |

**Change request:** _not yet received. When it arrives I'll record here what changed, the commit, and A6/A7._

## Rows per second

From `python3 tools/bench.py`: median of 5 runs, 278,401 rows, on a 4-vCPU cloud container. The time covers the reader plus workers, from the first line read until every worker has finished.

| Workers | Rows / s | Ingest seconds |
|---|---|---|
| 1 | **303,302** | 0.918 |
| 2 | 427,355 | 0.651 |
| 4 | **592,770** | 0.470 |

Scaling is sub-linear. With 4 workers on 4 CPUs, the single reader process (line reading, routing, pickling batches) becomes the bottleneck, and the reader plus 4 workers share 4 cores. Detection and output take a further ~0.7 s.

## What I cut and what I'd do next

- **No real arrival clock.** The feed has no arrival timestamp, so "late" is measured against the newest interval seen so far, which is the only clock the data offers.
- **The console doesn't update during ingest.** It reads the finished result. `--rate` and `/api/progress` replay the feed live, but the map only refreshes when the run finishes. Next step: workers emit a snapshot each time the watermark moves.
- **Single reader.** A second level of parallelism (several readers on byte ranges) would raise throughput, but it would break the "in the order they arrived" semantics the watermark relies on, so I kept one reader.
- **No geographic map.** `cells.csv` has no coordinates, so the "map" is a cell × time matrix plus a cluster/site tile view at a chosen instant.
- **Sleeping-cell baseline.** It uses only the other day of the 48 h. With more history it should use a per-weekday median.
- **No database or persistence** beyond `out/*.json`, and no auth, by design.

## Layout

```
pipeline/run.py       reader, routing, watermark, output (CLI)
pipeline/worker.py    per-site worker: R1-R5, R7 sums, compact timelines
pipeline/detect.py    incidents (R5/R6), sleeping cells, PRB scaling, status matrix
pipeline/handover.py  markdown handover note
pipeline/common.py    config, reference data, time helpers
server.py             JSON API + static console (stdlib http.server)
console/              index.html, app.js, style.css
tests/test_rules.py   one test per rule on a hand-made feed + worker-count invariance
tools/verify_pandas.py  independent recomputation of A1-A4
tools/bench.py        rows/s with 1/2/4 workers
tools/export_static.py  static build of console + API for Vercel
vercel.json           Vercel build + /api rewrites
config.json           every rule threshold
data/                 kpi_5min.csv, cells.csv, maintenance.csv
```
