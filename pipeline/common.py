"""Shared helpers: config, reference data and time maths.

Times inside the pipeline are integer interval indexes (0 .. N-1) counted
from config.start_utc in steps of config.interval_min. Strings are only
parsed once per distinct timestamp (there are 576), so this stays cheap.
"""
import csv
import json
import os
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_config(path=None):
    path = path or os.path.join(ROOT, "config.json")
    with open(path) as f:
        cfg = json.load(f)
    cfg["_start"] = parse_utc(cfg["start_utc"])
    return cfg


def parse_utc(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def iv_to_utc(cfg, iv):
    return cfg["_start"] + timedelta(minutes=cfg["interval_min"] * iv)


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class IntervalIndex:
    """Turns '2026-12-07T00:05:00Z' into 1, with a cache."""

    def __init__(self, cfg):
        self.start = cfg["_start"]
        self.step = cfg["interval_min"] * 60
        self.cache = {}

    def __call__(self, ts):
        v = self.cache.get(ts)
        if v is None:
            secs = (parse_utc(ts) - self.start).total_seconds()
            v = int(secs // self.step)
            self.cache[ts] = v
        return v


def site_of(cell_id):
    return cell_id[: cell_id.rfind("-")]


def load_cells(path):
    cells = {}
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            cells[r["cell_id"]] = {
                "cell_id": r["cell_id"],
                "site_id": r["site_id"],
                "cluster": r["cluster"],
                "vendor": r["vendor"],
                "band_mhz": int(r["band_mhz"]),
                "status": r["status"],
                "decommissioned_at": r["decommissioned_at"] or None,
            }
    return cells


def load_maintenance(path, cfg):
    """Maintenance windows are written in IST (UTC+5:30). Converted to UTC here."""
    off = timedelta(minutes=cfg["maintenance_tz_offset_min"])
    pad_b = timedelta(minutes=cfg.get("maintenance_pad_before_min", 0))
    pad_a = timedelta(minutes=cfg.get("maintenance_pad_after_min", 0))
    out = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            s = datetime.strptime(r["start_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc) - off
            e = datetime.strptime(r["end_ist"], "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc) - off
            out.append({
                "ticket": r["ticket"],
                "site_id": r["site_id"],
                "activity": r["activity"],
                "start_ist": r["start_ist"],
                "end_ist": r["end_ist"],
                "start_utc": s - pad_b,
                "end_utc": e + pad_a,
            })
    return out
