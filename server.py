"""Console + JSON API. Standard library only.

    python server.py            # runs the pipeline first if out/results.json is missing
    open http://localhost:8000

Every JSON document returned carries "handover_ref": "NOC-8239".
"""
import argparse
import json
import mimetypes
import os
import shutil
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
from pipeline.detect import HANDOVER_REF  # noqa: E402
from pipeline.handover import handover_markdown  # noqa: E402
from pipeline import run as pipeline_run  # noqa: E402

OUT = os.path.join(ROOT, "out")
CONSOLE = os.path.join(ROOT, "console")
DATA_FILES = ("kpi_5min.csv", "cells.csv", "maintenance.csv")


class State:
    lock = threading.Lock()
    doc = None
    series = None
    running = False
    error = None

    @classmethod
    def load(cls):
        with open(os.path.join(OUT, "results.json")) as f:
            doc = json.load(f)
        with open(os.path.join(OUT, "cell_series.json")) as f:
            series = json.load(f)["cells"]
        with cls.lock:
            cls.doc, cls.series = doc, series

    @classmethod
    def rerun(cls, workers=4):
        cls.running, cls.error = True, None
        try:
            pipeline_run.main(["--workers", str(workers), "--quiet"])
            cls.load()
        except BaseException as e:  # noqa: BLE001 - report anything to the console
            cls.error = repr(e)
        finally:
            cls.running = False


def with_ref(obj):
    out = {"handover_ref": HANDOVER_REF}
    out.update(obj)
    out["handover_ref"] = HANDOVER_REF
    return out


def api_get(d, series, p, q=None):
    """Every GET endpoint, as (status, document). Shared with tools/export_static.py."""
    q = q or {}
    if p == "/api/health":
        return 200, {"status": "ok", "generated_at": d["generated_at"], "mode": "live"}
    if p == "/api/results":
        return 200, d
    if p == "/api/summary":
        return 200, {k: d[k] for k in ("generated_at", "window", "answers", "summary", "perf", "config")}
    if p == "/api/answers":
        return 200, {"answers": d["answers"]}
    if p == "/api/incidents":
        inc = d["incidents"]
        if "planned" in q:
            want = q["planned"][0].lower() in ("1", "true", "yes")
            inc = [i for i in inc if i["planned"] == want]
        if "site" in q:
            inc = [i for i in inc if i["site_id"] == q["site"][0]]
        if "night" in q:
            inc = [i for i in inc if i.get("night") == q["night"][0]]
        return 200, {"count": len(inc), "incidents": inc, "blips": d["blips"],
                     "nights": d["summary"].get("nights"), "last_night": d["summary"].get("last_night")}
    if p == "/api/maintenance":
        return 200, {"maintenance": d["maintenance"]}
    if p == "/api/sleeping":
        return 200, {"count": len(d["sleeping"]), "sleeping": d["sleeping"],
                     "near_misses": d["sleeping_near_misses"], "method": d["config"]["sleeping"]}
    if p == "/api/timeline":
        return 200, {"window": d["window"], "timeline": d["timeline"], "cells": d["cells"],
                     "maintenance": d["maintenance"]}
    if p == "/api/traffic":
        return 200, {"window": d["window"], "traffic_gb_per_interval": d["traffic_gb_per_interval"],
                     "prb_pct_per_interval": d["prb_pct_per_interval"],
                     "by_vendor_gb": d["summary"]["traffic_by_vendor_gb"]}
    if p == "/api/quality":
        return 200, d["quality"]
    if p == "/api/cells":
        return 200, {"cells": d["cells"]}
    if p.startswith("/api/cell/"):
        cid = p.rsplit("/", 1)[-1]
        meta = next((c for c in d["cells"] if c["cell_id"] == cid), None)
        if meta is None:
            return 404, {"error": f"unknown cell {cid}"}
        row = d["timeline"]["rows"][d["timeline"]["cells"].index(cid)]
        return 200, {"cell": meta, "status": row, "series": series.get(cid),
                     "incidents": [i for i in d["incidents"] if cid in i["cells"]],
                     "sleeping": [s for s in d["sleeping"] if s["cell_id"] == cid]}
    if p == "/api/handover":
        return 200, {"format": "markdown", "text": handover_markdown(d)}
    if p == "/api/progress":
        try:
            with open(os.path.join(OUT, "progress.json")) as f:
                return 200, json.load(f)
        except OSError:
            return 200, {}
    return 404, {"error": "not found"}


class Handler(BaseHTTPRequestHandler):
    server_version = "NightShift/1.0"

    def log_message(self, fmt, *args):
        if os.environ.get("NS_LOG"):
            super().log_message(fmt, *args)

    def send_json(self, obj, code=200):
        body = json.dumps(with_ref(obj), separators=(",", ":")).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        u = urlparse(self.path)
        if u.path == "/api/rerun":
            if State.running:
                return self.send_json({"status": "already running"}, 409)
            q = parse_qs(u.query)
            workers = max(1, min(16, int(q.get("workers", ["4"])[0])))
            State.rerun(workers)
            if State.error:
                return self.send_json({"status": "error", "error": State.error}, 500)
            return self.send_json({"status": "ok", "perf": State.doc["perf"], "answers": State.doc["answers"]})
        self.send_json({"error": "not found"}, 404)

    def do_GET(self):
        u = urlparse(self.path)
        p = u.path
        q = parse_qs(u.query)
        if not p.startswith("/api/"):
            return self.static(p)
        d = State.doc
        if d is None:
            return self.send_json({"error": "no results yet", "running": State.running}, 503)
        code, obj = api_get(d, State.series, p, q)
        if p == "/api/health" or p == "/api/progress":
            obj["running"] = State.running
        return self.send_json(obj, code)

    def static(self, path):
        if path in ("", "/"):
            path = "/index.html"
        # The bundled dataset and config are served too, so the console can replay
        # the feed live in the browser. Only these exact files; nothing else under ROOT.
        extra = {f"/data/{n}": os.path.join(ROOT, "data", n) for n in DATA_FILES}
        extra["/config.json"] = os.path.join(ROOT, "config.json")
        if path in extra:
            full = extra[path]
        else:
            full = os.path.normpath(os.path.join(CONSOLE, path.lstrip("/")))
            if not full.startswith(CONSOLE + os.sep):
                full = ""
        if not full or not os.path.isfile(full):
            self.send_response(404)
            self.end_headers()
            return
        ctype = mimetypes.guess_type(full)[0] or "application/octet-stream"
        if full.endswith(".csv"):
            ctype = "text/csv; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(os.path.getsize(full)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        with open(full, "rb") as f:  # streamed in chunks, never read whole
            shutil.copyfileobj(f, self.wfile, 1 << 16)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=os.environ.get("HOST", "0.0.0.0"))
    ap.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--rerun", action="store_true", help="always run the pipeline at start-up")
    a = ap.parse_args()
    if a.rerun or not os.path.exists(os.path.join(OUT, "results.json")):
        print("running pipeline ...")
        State.rerun(a.workers)
        if State.error:
            raise SystemExit(State.error)
    else:
        State.load()
    print(f"console on http://localhost:{a.port}  (handover_ref {HANDOVER_REF})")
    ThreadingHTTPServer((a.host, a.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
