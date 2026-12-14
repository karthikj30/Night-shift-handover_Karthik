"""Build a static, read-only copy of the console + API into public/ (used by
the Vercel deploy). Every API document is pre-rendered as JSON and still
carries "handover_ref". vercel.json rewrites /api/<name> -> /api/<name>.json.

    python3 tools/export_static.py [--workers 4]
"""
import argparse
import json
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from pipeline import run as pipeline_run  # noqa: E402
from server import api_get, with_ref  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--workers", type=int, default=4)
ap.add_argument("--out", default=os.path.join(ROOT, "public"))
a = ap.parse_args()

pipeline_run.main(["--workers", str(a.workers)])
with open(os.path.join(ROOT, "out", "results.json")) as f:
    doc = json.load(f)
with open(os.path.join(ROOT, "out", "cell_series.json")) as f:
    series = json.load(f)["cells"]

shutil.rmtree(a.out, ignore_errors=True)
shutil.copytree(os.path.join(ROOT, "console"), a.out)
os.makedirs(os.path.join(a.out, "api", "cell"))
# bundled feed + config, so the deployed console can replay the feed live in the browser
os.makedirs(os.path.join(a.out, "data"))
for n in ("kpi_5min.csv", "cells.csv", "maintenance.csv"):
    shutil.copy(os.path.join(ROOT, "data", n), os.path.join(a.out, "data", n))
shutil.copy(os.path.join(ROOT, "config.json"), os.path.join(a.out, "config.json"))


def write(path, obj):
    with open(os.path.join(a.out, path.lstrip("/") + ".json"), "w") as f:
        json.dump(with_ref(obj), f, separators=(",", ":"))


for name in ("results", "summary", "answers", "incidents", "maintenance", "sleeping", "timeline",
             "traffic", "quality", "cells", "handover", "progress", "health"):
    code, obj = api_get(doc, series, f"/api/{name}")
    assert code == 200, name
    if name == "health":
        obj["mode"] = "static"
    write(f"/api/{name}", obj)
for c in doc["timeline"]["cells"]:
    write(f"/api/cell/{c}", api_get(doc, series, f"/api/cell/{c}")[1])
print(f"static site -> {a.out} ({len(doc['timeline']['cells'])} cell documents)")
