"""Build a static, read-only copy of the console + API into public/ (used by
the Vercel deploy). Every API document is pre-rendered as JSON and still
carries "handover_ref". vercel.json rewrites /api/<name> -> /api/<name>.json.

Two runs are exported: the original rules under /api/..., and the run after
the change request (kpi_late.csv + 3 down intervals) under /api/change/....

    python3 tools/export_static.py [--workers 4]
"""
import argparse
import json
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from pipeline import report_pdf as pipeline_pdf  # noqa: E402
from pipeline import run as pipeline_run  # noqa: E402
from server import CHANGE, OUT, State, api_route, with_ref  # noqa: E402

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--out", default=os.path.join(ROOT, "public"))
    a = ap.parse_args()

    pipeline_run.main(["--workers", str(a.workers)])
    pipeline_run.main(["--workers", str(a.workers), "--change-request"])
    base, change = State.read(OUT), State.read(CHANGE)

    shutil.rmtree(a.out, ignore_errors=True)
    shutil.copytree(os.path.join(ROOT, "console"), a.out)
    for sub in ("api/cell", "api/change/cell", "api/quality", "api/change/quality",
                "api/impact", "api/change/impact", "data"):
        os.makedirs(os.path.join(a.out, sub))
    # bundled feeds + config, so the deployed console can replay them live in the browser
    for n in ("kpi_5min.csv", "kpi_late.csv", "cells.csv", "maintenance.csv"):
        shutil.copy(os.path.join(ROOT, "data", n), os.path.join(a.out, "data", n))
    shutil.copy(os.path.join(ROOT, "config.json"), os.path.join(a.out, "config.json"))

    def write(path, obj):
        full = os.path.join(a.out, path.lstrip("/") + ".json")
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w") as f:
            json.dump(with_ref(obj), f, separators=(",", ":"))

    NAMES = ("results", "summary", "answers", "incidents", "maintenance", "sleeping", "timeline",
             "traffic", "quality", "quality/cells", "impact/summary", "patterns", "cells", "handover", "progress", "health")
    for prefix in ("/api", "/api/change"):
        doc = base[0] if prefix == "/api" else change[0]
        for name in NAMES:
            code, obj = api_route(base, change, f"{prefix}/{name}")
            assert code == 200, (prefix, name)
            if name == "health":
                obj["mode"] = "static"
            write(f"{prefix}/{name}", obj)
        for c in doc["timeline"]["cells"]:
            write(f"{prefix}/cell/{c}", api_route(base, change, f"{prefix}/cell/{c}")[1])
        for inc in doc["incidents"]:
            write(f"{prefix}/incidents/{inc['id']}/evidence", api_route(base, change, f"{prefix}/incidents/{inc['id']}/evidence")[1])
        for sid in sorted({c["site_id"] for c in doc["cells"]}):
            write(f"{prefix}/topology/{sid}", api_route(base, change, f"{prefix}/topology/{sid}")[1])
    write("/api/change", api_route(base, change, "/api/change")[1])
    for view, out_rel in (("base", "api/report.pdf"), ("change", "api/change/report.pdf")):
        pdf_bytes = pipeline_pdf.generate_pdf_bytes(base[0], change[0], view=view)
        with open(os.path.join(a.out, out_rel), "wb") as pf:
            pf.write(pdf_bytes)
    print(f"static site -> {a.out} ({len(base[0]['timeline']['cells'])} cell documents per run)")


if __name__ == "__main__":
    main()
