"""Plain-text handover note for the next shift, built from results.json."""


def handover_markdown(doc):
    a = doc["answers"]
    s = doc["summary"]
    w = doc["window"]
    unplanned = [i for i in doc["incidents"] if not i["planned"]]
    planned = [i for i in doc["incidents"] if i["planned"]]
    L = []
    L.append(f"# Night shift handover - {doc['handover_ref']}")
    L.append("")
    L.append(f"Feed window {w['start_utc']} to {w['end_utc']} (UTC). Times below are IST.")
    L.append("")
    L.append("## Headline")
    L.append(f"- {a['A3_unplanned_incidents']} unplanned incidents, {len(planned)} planned outages inside approved windows, "
             f"{s['down_blips']} single-interval blips (not incidents).")
    L.append(f"- Network carried {a['A2_total_traffic_gb']:,} GB; mean PRB {a['A4_mean_prb_pct']}%.")
    L.append(f"- Sleeping cells (up but carrying nothing when normally busy): {a['A5_sleeping_cells'] or 'none'}.")
    L.append(f"- {a['A1_clean_readings']:,} clean readings; {s['missing_readings']} expected readings never arrived.")
    L.append("")
    nights = s.get("nights", [])
    if nights:
        L.append("## By night (18:00-06:00 IST)")
        for nm in reversed(nights):
            inn = [i for i in doc["incidents"] if i.get("night") == nm]
            un = [i for i in inn if not i["planned"]]
            tag = " - last night" if nm == s.get("last_night") else ""
            L.append(f"- **{nm}{tag}**: {len(un)} unplanned ({', '.join(i['id'] + ' ' + i['site_id'] for i in un) or 'none'}); "
                     f"{len(inn) - len(un)} planned.")
        L.append("")
    L.append("## Unplanned incidents (all 48 h)")
    if not unplanned:
        L.append("None.")
    for i in sorted(unplanned, key=lambda x: (-x.get("priority_score", 0), -x["duration_min"], x["start_iv"])):
        scope = "whole site" if i["whole_site"] else ", ".join(i["cells"])
        sev = i.get("severity", "")
        tag = f"[{sev}] " if sev else ""
        L.append(f"- {tag}**{i['id']} {i['site_id']}** ({i['vendor']}, {i['cluster']}) {i['start_ist']} to {i['end_ist'][11:]} "
                 f"- {i['duration_min']} min, {scope}. Est. {i['est_traffic_lost_gb']} GB not carried.")
    L.append("")
    L.append("## Planned work")
    for m in doc["maintenance"]:
        L.append(f"- {m['ticket']} {m['site_id']} {m['activity']} ({m['start_ist']} to {m['end_ist'][11:]}): {m['outcome']}"
                 + (f" -> {', '.join(m['incidents'])}" if m["incidents"] else ""))
    L.append("")
    L.append("## Sleeping cells - please raise with field team")
    for c in doc["sleeping"]:
        L.append(f"- **{c['cell_id']}** ({c['vendor']} {c['band_mhz']} MHz) silent {c['start_ist']} to {c['end_ist'][11:]} "
                 f"({c['silent_minutes']} min). Reports avail {c['avg_avail_sec']}s/300 but 0 users and "
                 f"{c['traffic_gb']} GB; same time yesterday ~{c['usual_rrc_avg']} users and {c['usual_traffic_gb']} GB. "
                 f"Sibling cells carried {c['siblings_traffic_ratio']}x their usual traffic.")
    L.append("")
    L.append("## Data notes")
    cp = doc["quality"].get("cell_profiles", {}).get("summary")
    if cp:
        L.append(f"- Telemetry trust index: mean {cp['mean_score']}/100 (min {cp['min_score']}); {cp['cells_below_95']} cell(s) below 95, {cp['cells_with_kib_duplicates']} with KiB-scaled duplicate warnings.")
    for f in doc["quality"]["findings"]:
        L.append(f"- {f['title']}: {f['detail']}")
    return "\n".join(L) + "\n"
