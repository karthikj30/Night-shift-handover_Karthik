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
from pipeline import copilot as pipeline_copilot  # noqa: E402
from pipeline.detect import HANDOVER_REF, build_site_topology  # noqa: E402
from pipeline.handover import handover_markdown  # noqa: E402
from pipeline import replay as pipeline_replay  # noqa: E402
from pipeline import report_pdf as pipeline_pdf  # noqa: E402
from pipeline import run as pipeline_run  # noqa: E402

ROOT_DOTENV = os.path.join(ROOT, ".env")
pipeline_copilot.load_dotenv(ROOT_DOTENV)

OUT = os.path.join(ROOT, "out")
CONSOLE = os.path.join(ROOT, "console")
DATA_FILES = ("kpi_5min.csv", "kpi_late.csv", "cells.csv", "maintenance.csv")
CHANGE = os.path.join(OUT, "change")   # the run after the change request (pipeline.run --change-request)


class State:
    lock = threading.Lock()
    doc = None
    series = None
    change = None          # (doc, series) after the change request, if it has been run
    running = False
    error = None

    @staticmethod
    def read(out):
        with open(os.path.join(out, "results.json")) as f:
            doc = json.load(f)
        with open(os.path.join(out, "cell_series.json")) as f:
            series = json.load(f)["cells"]
        return doc, series

    @classmethod
    def load(cls):
        doc, series = cls.read(OUT)
        change = cls.read(CHANGE) if os.path.exists(os.path.join(CHANGE, "results.json")) else None
        with cls.lock:
            cls.doc, cls.series, cls.change = doc, series, change

    @classmethod
    def rerun(cls, workers=4):
        cls.running, cls.error = True, None
        try:
            pipeline_run.main(["--workers", str(workers), "--quiet"])
            pipeline_run.main(["--workers", str(workers), "--quiet", "--change-request"])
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


def seven_answers(d, change):
    """A1-A5 from the original run, A6/A7 from the run after the change request."""
    a = dict(d["answers"])
    if change is not None:
        a["A6_total_traffic_gb"] = change["answers"]["A2_total_traffic_gb"]
        a["A7_unplanned_incidents"] = change["answers"]["A3_unplanned_incidents"]
    return a


def api_route(base, change, p, q=None):
    """/api/...        the original rules
       /api/change/... the same endpoints after the change request (late rows + 3 intervals)"""
    if p.startswith("/api/change/") or p == "/api/change":
        if change is None:
            return 404, {"error": "change-request run not available: python3 -m pipeline.run --change-request"}
        sub = "/api/" + p[len("/api/change/"):] if p != "/api/change" else "/api/answers"
        code, obj = api_get(change[0], change[1], sub, q)
        if sub == "/api/answers":
            obj = {"answers": change[0]["answers"], "change_request": change[0].get("change_request")}
        return code, obj
    code, obj = api_get(base[0], base[1], p, q)
    if p == "/api/answers":
        obj = {"answers": seven_answers(base[0], change[0] if change else None),
               "change_request": change[0].get("change_request") if change else None}
    if p == "/api/summary":
        obj = dict(obj, answers=seven_answers(base[0], change[0] if change else None))
    return code, obj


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
        if "severity" in q:
            inc = [i for i in inc if i.get("severity") == q["severity"][0]]
        return 200, {"count": len(inc), "incidents": inc, "blips": d["blips"],
                     "nights": d["summary"].get("nights"), "last_night": d["summary"].get("last_night")}
    if p.startswith("/api/incidents/") and p.endswith("/evidence"):
        parts = p.split("/")
        iid = parts[3] if len(parts) == 5 else ""
        inc = next((i for i in d["incidents"] if i["id"] == iid), None)
        if inc is None:
            return 404, {"error": f"unknown incident {iid}"}
        return 200, {
            "incident_id": inc["id"],
            "site_id": inc["site_id"],
            "severity": inc.get("severity"),
            "priority_score": inc.get("priority_score"),
            "fingerprint": inc.get("fingerprint"),
            "severity_components": inc.get("severity_components"),
            "planned": inc["planned"],
            "ticket": inc["ticket"],
            "start_utc": inc["start_utc"],
            "end_utc": inc["end_utc"],
            "duration_min": inc["duration_min"],
            "affected_cells": inc["cells"],
            "runs": inc["runs"],
            "evidence_pack": inc.get("evidence_pack"),
        }
    if p == "/api/impact/summary":
        return 200, d.get("impact", {})
    if p == "/api/patterns":
        return 200, {"incident_patterns": d.get("incident_patterns"), "alert_lifecycle": d.get("alert_lifecycle")}
    if p.startswith("/api/topology/"):
        sid = p.rsplit("/", 1)[-1]
        topo = build_site_topology(d, sid)
        if topo is None:
            return 404, {"error": f"unknown site {sid}"}
        return 200, topo
    if p == "/api/copilot/status":
        return 200, {
            "configured": bool(os.environ.get("GROQ_API_KEY")),
            "model": os.environ.get("GROQ_MODEL", pipeline_copilot.DEFAULT_MODEL),
            "whisper_model": os.environ.get("GROQ_WHISPER_MODEL", pipeline_copilot.DEFAULT_WHISPER_MODEL),
            "tools": [t["function"]["name"] for t in pipeline_copilot._tool_schemas(allow_actions=True)],
        }
    if p == "/api/triage":
        return 200, pipeline_copilot.load_triage_store()
    if p == "/api/agent/automations":
        return 200, {
            "playbooks": [
                {k: v for k, v in pb.items() if k != "prompt"}
                for pb in pipeline_copilot.AUTOMATIONS.values()
            ],
            "recent_runs": pipeline_copilot.load_automation_runs(),
        }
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
    if p == "/api/quality/cells":
        cp = d["quality"].get("cell_profiles", {"weights": {}, "summary": {}, "cells": []})
        cells_list = cp["cells"]
        if "flag" in q and q["flag"][0]:
            want_flag = q["flag"][0]
            cells_list = [c for c in cells_list if want_flag in c.get("flags", [])]
        if "limit" in q:
            try:
                cells_list = cells_list[:max(1, int(q["limit"][0]))]
            except ValueError:
                pass
        return 200, {"weights": cp["weights"], "summary": cp["summary"], "count": len(cells_list), "cells": cells_list}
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
        if u.path == "/api/replay":
            q = parse_qs(u.query)
            workers = max(1, min(4, int(q.get("workers", ["2"])[0])))
            report = pipeline_replay.run_replay_suite(workers=workers)
            return self.send_json(report, 200 if report["all_passed"] else 500)
        if u.path in ("/api/copilot/ask", "/api/agent/run"):
            if State.doc is None:
                return self.send_json({"error": "no results yet"}, 503)
            try:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
            except (ValueError, UnicodeDecodeError):
                return self.send_json({"error": "invalid JSON request body"}, 400)
            question = body.get("question", "")
            view = body.get("view", "base")
            user_key = body.get("api_key")
            history = body.get("history")
            allow_actions = bool(body.get("allow_actions", True))
            change_doc = State.change[0] if State.change else None
            code, obj = pipeline_copilot.run_noc_agent(
                question, State.doc, change_doc, view=view, history=history,
                allow_actions=allow_actions, api_key=user_key,
            )
            return self.send_json(obj, code)
        if u.path == "/api/agent/automations/run":
            if State.doc is None:
                return self.send_json({"error": "no results yet"}, 503)
            try:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
            except (ValueError, UnicodeDecodeError):
                return self.send_json({"error": "invalid JSON request body"}, 400)
            playbook_id = body.get("playbook_id", "shift_handover_brief")
            view = body.get("view", "base")
            user_key = body.get("api_key")
            change_doc = State.change[0] if State.change else None
            code, obj = pipeline_copilot.run_automation(
                playbook_id, State.doc, change_doc, view=view, api_key=user_key,
            )
            return self.send_json(obj, code)
        if u.path == "/api/triage":
            try:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
                store = pipeline_copilot.set_triage_item(
                    str(body.get("key", "")),
                    str(body.get("status", "new")),
                    str(body.get("note", "")),
                    actor=str(body.get("actor", "operator")),
                )
                return self.send_json(store, 200)
            except (ValueError, UnicodeDecodeError) as exc:
                return self.send_json({"error": str(exc)}, 400)
        if u.path == "/api/agent/transcribe":
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 10 * 1024 * 1024:
                return self.send_json({"error": "audio payload must be 1 byte .. 10 MB"}, 400)
            audio_bytes = self.rfile.read(length)
            ctype = (self.headers.get("Content-Type") or "audio/webm").split(";")[0].strip().lower()
            ext_map = {"audio/wav": "wav", "audio/x-wav": "wav", "audio/webm": "webm", "audio/ogg": "ogg", "audio/mp4": "m4a", "audio/mpeg": "mp3"}
            ext = ext_map.get(ctype, "webm")
            code, obj = pipeline_copilot.transcribe_audio(audio_bytes, filename=f"voice.{ext}", content_type=ctype)
            return self.send_json(obj, code)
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
        if p in ("/api/report/pdf", "/api/change/report/pdf"):
            is_chg = p.startswith("/api/change/")
            if is_chg and State.change is None:
                return self.send_json({"error": "change-request run not available"}, 404)
            chg_doc = State.change[0] if State.change else None
            pdf_bytes = pipeline_pdf.generate_pdf_bytes(d, chg_doc, view="change" if is_chg else "base")
            fname = f"{HANDOVER_REF}-report{'-change' if is_chg else ''}.pdf"
            self.send_response(200)
            self.send_header("Content-Type", "application/pdf")
            self.send_header("Content-Disposition", f'attachment; filename="{fname}"')
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(pdf_bytes)))
            self.end_headers()
            self.wfile.write(pdf_bytes)
            return
        code, obj = api_route((d, State.series), State.change, p, q)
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
    if a.rerun or not os.path.exists(os.path.join(OUT, "results.json")) or not os.path.exists(os.path.join(CHANGE, "results.json")):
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
