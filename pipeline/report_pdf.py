"""Pure-Python PDF 1.4 vector report generator with embedded charts & all findings.

Zero external dependencies: writes valid PDF 1.4 vector graphics (paths, axes,
multi-series line charts, bar charts, shaded windows, tables, and pagination)
directly from canonical results.json (base + optional change-request run).

Usage:
    python -m pipeline.report_pdf [--change-request] [--out out/NOC-8239-report.pdf]
"""
import argparse
import json
import math
import os

from .common import ROOT
from .detect import HANDOVER_REF

PAGE_W = 595.28   # A4 portrait points
PAGE_H = 841.89
MARGIN_L = 42.0
MARGIN_R = 42.0
CONTENT_W = PAGE_W - MARGIN_L - MARGIN_R
TOP_Y = PAGE_H - 54.0
BOTTOM_Y = 46.0

C_NAVY = (0.09, 0.13, 0.22)
C_INK = (0.12, 0.13, 0.16)
C_MUTED = (0.40, 0.43, 0.48)
C_BORDER = (0.83, 0.85, 0.89)
C_BG_SOFT = (0.96, 0.97, 0.99)
C_ALPHA = (0.15, 0.49, 0.88)
C_BRAVO = (0.91, 0.40, 0.14)
C_CHARLIE = (0.00, 0.66, 0.53)
C_CRIT = (0.86, 0.24, 0.24)
C_SERIOUS = (0.94, 0.54, 0.35)
C_WARN = (0.82, 0.55, 0.04)
C_SLEEP = (0.45, 0.33, 0.86)
C_GOOD = (0.05, 0.62, 0.15)
C_WHITE = (1.0, 1.0, 1.0)

VENDOR_COL = {"ALPHA": C_ALPHA, "BRAVO": C_BRAVO, "CHARLIE": C_CHARLIE}


def _pdf_safe(text):
    """Map Unicode punctuation to WinAnsi/ASCII-safe text and escape PDF string literals."""
    s = str(text if text is not None else "")
    repl = {
        "\u2014": "-", "\u2013": "-", "\u2212": "-", "\u2192": "->", "\u21c4": "<->",
        "\u2018": "'", "\u2019": "'", "\u201c": '"', "\u201d": '"', "\u2022": "*",
        "\u00d7": "x", "\u2265": ">=", "\u2264": "<=", "\u202f": " ", "\u00a0": " ",
        "\u263e": "*", "\u26a0": "!",
    }
    for k, v in repl.items():
        s = s.replace(k, v)
    s = s.encode("ascii", "replace").decode("ascii")
    return s.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _wrap(text, max_chars):
    words = str(text or "").split()
    lines, cur = [], ""
    for w in words:
        if not cur:
            cur = w
        elif len(cur) + 1 + len(w) <= max_chars:
            cur += " " + w
        else:
            lines.append(cur)
            cur = w
    if cur:
        lines.append(cur)
    return lines or [""]


class _PdfCanvas:
    def __init__(self, doc_title):
        self.doc_title = doc_title
        self.pages = []
        self.ops = []
        self.y = TOP_Y
        self.new_page(first=True)

    def new_page(self, first=False):
        if self.ops:
            self.pages.append("\n".join(self.ops))
        self.ops = []
        # Header band on every page
        if first:
            self._rect(0, PAGE_H - 76, PAGE_W, 76, fill=C_NAVY)
            self._text(MARGIN_L, PAGE_H - 32, f"NIGHT SHIFT HANDOVER REPORT  |  {HANDOVER_REF}", 15, C_WHITE, bold=True)
            self._text(MARGIN_L, PAGE_H - 50, self.doc_title, 9.5, (0.78, 0.83, 0.92))
            self._text(MARGIN_L, PAGE_H - 64, "Counter-Aware Telemetry, Outage Correlation, Sleeping Cells & Integrity Audit", 8.5, (0.64, 0.71, 0.84))
            self.y = PAGE_H - 96
        else:
            self._rect(0, PAGE_H - 36, PAGE_W, 36, fill=C_NAVY)
            self._text(MARGIN_L, PAGE_H - 23, f"Night Shift Handover  |  {HANDOVER_REF}  |  {self.doc_title}", 9, C_WHITE, bold=True)
            self.y = PAGE_H - 54

    def ensure(self, height):
        if self.y - height < BOTTOM_Y:
            self.new_page(first=False)

    def _rgb(self, col, stroke=False):
        r, g, b = col
        return f"{r:.3f} {g:.3f} {b:.3f} {'RG' if stroke else 'rg'}"

    def _rect(self, x, y, w, h, fill=None, stroke=None, lw=0.6):
        parts = ["q"]
        if stroke:
            parts.append(f"{lw:.2f} w")
            parts.append(self._rgb(stroke, stroke=True))
        if fill:
            parts.append(self._rgb(fill, stroke=False))
        parts.append(f"{x:.2f} {y:.2f} {w:.2f} {h:.2f} re")
        if fill and stroke:
            parts.append("B")
        elif fill:
            parts.append("f")
        else:
            parts.append("S")
        parts.append("Q")
        self.ops.append(" ".join(parts))

    def _line(self, x1, y1, x2, y2, col=C_BORDER, lw=0.6, dash=None):
        parts = ["q", f"{lw:.2f} w", self._rgb(col, stroke=True)]
        if dash:
            parts.append(f"[{dash}] 0 d")
        parts.append(f"{x1:.2f} {y1:.2f} m {x2:.2f} {y2:.2f} l S Q")
        self.ops.append(" ".join(parts))

    def _polyline(self, pts, col, lw=1.3, dash=None):
        if len(pts) < 2:
            return
        parts = ["q", f"{lw:.2f} w", "1 J 1 j", self._rgb(col, stroke=True)]
        if dash:
            parts.append(f"[{dash}] 0 d")
        parts.append(f"{pts[0][0]:.2f} {pts[0][1]:.2f} m")
        for x, y in pts[1:]:
            parts.append(f"{x:.2f} {y:.2f} l")
        parts.append("S Q")
        self.ops.append(" ".join(parts))

    def _text(self, x, y, txt, size=9.5, col=C_INK, bold=False, mono=False, right=False):
        font = "F3" if mono else ("F2" if bold else "F1")
        safe = _pdf_safe(txt)
        tx = x
        if right:
            tx = max(MARGIN_L, x - len(safe) * size * 0.52)
        self.ops.append(f"BT /{font} {size:.1f} Tf {self._rgb(col)} {tx:.2f} {y:.2f} Td ({safe}) Tj ET")

    def section(self, title):
        self.ensure(34)
        self.y -= 8
        self._rect(MARGIN_L, self.y - 16, CONTENT_W, 19, fill=C_BG_SOFT, stroke=C_BORDER, lw=0.5)
        self._rect(MARGIN_L, self.y - 16, 3.5, 19, fill=C_ALPHA)
        self._text(MARGIN_L + 10, self.y - 10, title, 10.5, C_NAVY, bold=True)
        self.y -= 26

    def paragraph(self, text, size=8.8, col=C_INK, max_chars=96, indent=0):
        for line in _wrap(text, max_chars):
            self.ensure(size + 4)
            self._text(MARGIN_L + indent, self.y, line, size, col)
            self.y -= (size + 3.5)

    def bullet(self, title, detail, max_chars=92):
        lines = _wrap(f"{title}: {detail}" if title else detail, max_chars)
        self.ensure(len(lines) * 12 + 4)
        self._rect(MARGIN_L + 2, self.y + 1.5, 3.5, 3.5, fill=C_ALPHA)
        for idx, line in enumerate(lines):
            self._text(MARGIN_L + 11, self.y, line, 8.5, C_INK, bold=(idx == 0 and bool(title)))
            self.y -= 11.5
        self.y -= 2

    def table(self, headers, rows, widths, aligns=None, size=7.8):
        aligns = aligns or ["l"] * len(headers)
        row_h = 14.5
        self.ensure(row_h * 2 + 8)

        def draw_head():
            self._rect(MARGIN_L, self.y - row_h + 3, CONTENT_W, row_h, fill=C_NAVY)
            cx = MARGIN_L + 4
            for h, w, al in zip(headers, widths, aligns):
                tx = cx + w - 8 if al == "r" else cx
                self._text(tx, self.y - row_h + 6.5, h, size, C_WHITE, bold=True, right=(al == "r"))
                cx += w
            self.y -= row_h

        draw_head()
        for idx, r in enumerate(rows):
            if self.y - row_h < BOTTOM_Y:
                self.new_page(first=False)
                draw_head()
            if idx % 2 == 1:
                self._rect(MARGIN_L, self.y - row_h + 3, CONTENT_W, row_h, fill=C_BG_SOFT)
            self._line(MARGIN_L, self.y - row_h + 3, MARGIN_L + CONTENT_W, self.y - row_h + 3, C_BORDER, 0.35)
            cx = MARGIN_L + 4
            for val, w, al in zip(r, widths, aligns):
                max_c = max(4, int(w / (size * 0.52)))
                s = str(val if val is not None else "-")
                if len(s) > max_c:
                    s = s[: max_c - 2] + ".."
                tx = cx + w - 8 if al == "r" else cx
                self._text(tx, self.y - row_h + 6.5, s, size, C_INK, right=(al == "r"))
                cx += w
            self.y -= row_h
        self.y -= 6

    def line_chart(self, title, series, x_labels, y_unit="", height=125, bands=None, markers=None):
        """Draw a multi-series vector line chart directly in PDF."""
        self.ensure(height + 42)
        self._text(MARGIN_L, self.y, title, 9.2, C_NAVY, bold=True)
        # Legend on right
        lx = MARGIN_L + CONTENT_W
        for name, col, _, dash in reversed(series):
            lx -= (len(name) * 4.8 + 18)
            self._line(lx, self.y + 3, lx + 11, self.y + 3, col, 1.8, dash=dash)
            self._text(lx + 14, self.y, name, 7.5, C_MUTED)
        self.y -= 10

        x0 = MARGIN_L + 36
        w = CONTENT_W - 44
        y_top = self.y
        y_bot = y_top - height
        self._rect(x0, y_bot, w, height, fill=C_WHITE, stroke=C_BORDER, lw=0.6)

        vals = [v for _, _, arr, _ in series for v in arr if v is not None]
        ymax = max(vals) if vals else 1.0
        if ymax <= 0:
            ymax = 1.0
        ymax *= 1.08

        n = max((len(arr) for _, _, arr, _ in series), default=1)
        px = lambda i: x0 + ((i + 0.5) / max(1, n)) * w
        py = lambda v: y_bot + (max(0.0, v) / ymax) * height

        # Optional shaded bands
        for bs, be, bcol in (bands or []):
            bx0 = x0 + (bs / max(1, n)) * w
            bw = max(2.0, ((be - bs + 1) / max(1, n)) * w)
            self._rect(bx0, y_bot, bw, height, fill=bcol)

        # Horizontal gridlines
        for k in range(5):
            gv = ymax * k / 4.0
            gy = y_bot + (k / 4.0) * height
            self._line(x0, gy, x0 + w, gy, C_BORDER, 0.4)
            lbl = f"{gv:.0f}" if ymax >= 10 else f"{gv:.1f}"
            self._text(x0 - 4, gy - 2.5, lbl + y_unit, 7.0, C_MUTED, right=True)

        # Incident vertical markers
        for mi, mcol in (markers or []):
            mx = px(mi)
            self._line(mx, y_bot, mx, y_bot + 7, mcol, 1.3)

        # Series polylines
        for _, col, arr, dash in series:
            seg = []
            for i, v in enumerate(arr):
                if v is None:
                    if len(seg) >= 2:
                        self._polyline(seg, col, lw=1.3, dash=dash)
                    seg = []
                else:
                    seg.append((px(i), py(v)))
            if len(seg) >= 2:
                self._polyline(seg, col, lw=1.3, dash=dash)

        # X labels
        for idx, lbl in x_labels:
            self._text(px(idx) - len(lbl) * 1.8, y_bot - 10, lbl, 7.0, C_MUTED)

        self.y = y_bot - 18

    def bar_chart(self, title, items, unit="", height=105):
        """Draw a horizontal or vertical bar chart for categorical comparisons."""
        self.ensure(height + 34)
        self._text(MARGIN_L, self.y, title, 9.2, C_NAVY, bold=True)
        self.y -= 10
        x0 = MARGIN_L + 6
        w = CONTENT_W - 12
        y_top = self.y
        y_bot = y_top - height
        self._rect(x0, y_bot, w, height, fill=C_BG_SOFT, stroke=C_BORDER, lw=0.5)

        if not items:
            self._text(x0 + 12, y_bot + height / 2, "No items", 8, C_MUTED)
            self.y = y_bot - 14
            return

        vmax = max((v for _, v, _ in items), default=1.0)
        if vmax <= 0:
            vmax = 1.0
        slot_w = w / len(items)
        bar_w = min(38.0, slot_w * 0.58)
        for i, (lbl, val, col) in enumerate(items):
            bx = x0 + i * slot_w + (slot_w - bar_w) / 2.0
            bh = max(2.0, (val / vmax) * (height - 26))
            self._rect(bx, y_bot + 14, bar_w, bh, fill=col)
            vtxt = f"{val:.2f}{unit}" if isinstance(val, float) and val < 100 else f"{val:.1f}{unit}" if isinstance(val, float) else f"{val}{unit}"
            self._text(bx + bar_w / 2 - len(vtxt) * 1.7, y_bot + 16 + bh, vtxt, 7.2, C_INK, bold=True)
            short_lbl = lbl[:13]
            self._text(bx + bar_w / 2 - len(short_lbl) * 1.7, y_bot + 4, short_lbl, 6.8, C_MUTED)
        self.y = y_bot - 14

    def build(self):
        if self.ops:
            self.pages.append("\n".join(self.ops))
        total = len(self.pages)
        for idx in range(total):
            pnum = idx + 1
            foot = (
                f"BT /F1 7.5 Tf {self._rgb(C_MUTED)} {MARGIN_L:.2f} 20.00 Td "
                f"({_pdf_safe(f'NOC-8239 | Canonical Telemetry & Evidence Report | Page {pnum} of {total}')}) Tj ET"
            )
            self.pages[idx] = self.pages[idx] + "\n" + foot

        objs = []

        def add_obj(body):
            objs.append(body)
            return len(objs)

        f1 = add_obj("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>")
        f2 = add_obj("<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>")
        f3 = add_obj("<< /Type /Font /Subtype /Type1 /BaseFont /Courier >>")
        pages_id = add_obj("")  # placeholder

        page_ids = []
        for stream_txt in self.pages:
            stream_bytes = stream_txt.encode("latin-1", "replace")
            cid = add_obj(f"<< /Length {len(stream_bytes)} >>\nstream\n{stream_txt}\nendstream")
            pid = add_obj(
                f"<< /Type /Page /Parent {pages_id} 0 R /MediaBox [0 0 {PAGE_W:.2f} {PAGE_H:.2f}] "
                f"/Resources << /Font << /F1 {f1} 0 R /F2 {f2} 0 R /F3 {f3} 0 R >> >> /Contents {cid} 0 R >>"
            )
            page_ids.append(pid)

        kids = " ".join(f"{pid} 0 R" for pid in page_ids)
        objs[pages_id - 1] = f"<< /Type /Pages /Kids [{kids}] /Count {len(page_ids)} >>"
        cat_id = add_obj(f"<< /Type /Catalog /Pages {pages_id} 0 R >>")

        out = bytearray(b"%PDF-1.4\n")
        offsets = [0]
        for idx, body in enumerate(objs, 1):
            offsets.append(len(out))
            out.extend(f"{idx} 0 obj\n{body}\nendobj\n".encode("latin-1", "replace"))
        xref_pos = len(out)
        out.extend(f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode("ascii"))
        for off in offsets[1:]:
            out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
        out.extend(
            f"trailer\n<< /Size {len(objs) + 1} /Root {cat_id} 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii")
        )
        return bytes(out)


def _hourly_agg(arr, step=12, mode="sum"):
    out = []
    for i in range(0, len(arr), step):
        part = [x for x in arr[i:i + step] if x is not None]
        if not part:
            out.append(None)
        elif mode == "mean":
            out.append(sum(part) / len(part))
        else:
            out.append(sum(part))
    return out


def generate_pdf_bytes(doc, change_doc=None, view="base"):
    """Render a multi-page PDF report with vector charts & every finding."""
    active = change_doc if (view == "change" and change_doc is not None) else doc
    a = active["answers"]
    s = active["summary"]
    w = active["window"]
    imp = active.get("impact") or {}
    cp = (active.get("quality") or {}).get("cell_profiles") or {}
    cp_sum = cp.get("summary") or {}
    lc = active.get("alert_lifecycle") or {}
    pat = active.get("incident_patterns") or {}

    title = (
        f"Window {w['start_utc']} to {w['end_utc']} ({'After Change Request' if view == 'change' and change_doc else 'Original Rules'})"
    )
    pdf = _PdfCanvas(title)

    # 1. Executive KPIs & Answers A1-A7
    pdf.section("1. Executive Summary & Graded Answers (A1-A7)")
    kpis = [
        ("A1 Clean Readings", f"{doc['answers']['A1_clean_readings']:,}", f"{s['missing_readings']} missing"),
        ("A2 Traffic (GB)", f"{doc['answers']['A2_total_traffic_gb']:,}", "48h R3 counter"),
        ("A3 Unplanned", str(doc["answers"]["A3_unplanned_incidents"]), f"+{s['incidents_planned']} planned"),
        ("A4 Mean PRB (%)", f"{doc['answers']['A4_mean_prb_pct']:.2f}%", f"{s.get('prb_mean_unscaled_pct')}% raw"),
        ("A5 Sleeping", str(len(doc["sleeping"])), "cells silent"),
    ]
    cw = (CONTENT_W - 16) / 5.0
    pdf.ensure(48)
    for i, (k, v, sub) in enumerate(kpis):
        bx = MARGIN_L + i * (cw + 4)
        pdf._rect(bx, pdf.y - 36, cw, 40, fill=C_BG_SOFT, stroke=C_BORDER, lw=0.6)
        pdf._rect(bx, pdf.y + 2, cw, 2.5, fill=C_ALPHA)
        pdf._text(bx + 6, pdf.y - 8, k, 7.2, C_MUTED, bold=True)
        pdf._text(bx + 6, pdf.y - 22, v, 11.0, C_NAVY, bold=True)
        pdf._text(bx + 6, pdf.y - 32, sub, 6.8, C_MUTED)
    pdf.y -= 46

    pdf.paragraph(f"Sleeping Cell IDs (A5): {doc['answers']['A5_sleeping_cells'] or 'none'}", size=8.5, col=C_SLEEP)
    if change_doc is not None:
        ca = change_doc["answers"]
        cr = change_doc.get("change_request") or {}
        pdf.paragraph(
            f"Change Request (A6/A7): After ingesting kpi_late.csv ({cr.get('late_rows', 0)} late rows: "
            f"{cr.get('late_filled', 0)} filled, {cr.get('late_replaced', 0)} replaced) and raising min_down_intervals to "
            f"{change_doc['config']['min_down_intervals']}, A6 Total Traffic = {ca['A2_total_traffic_gb']:,.2f} GB "
            f"and A7 Unplanned Incidents = {ca['A3_unplanned_incidents']} (MH3944 outage revealed; 5 short 10-min runs dropped).",
            size=8.4,
        )
    if imp:
        pdf.paragraph(
            f"Impact & Trust Summary: Est. unplanned baseline shortfall proxy = {imp.get('total_unplanned_shortfall_gb', 0):.2f} GB "
            f"({imp.get('unplanned_est_traffic_lost_gb', 0):.2f} GB outages + {imp.get('sleeping_est_traffic_lost_gb', 0):.2f} GB sleeping; "
            f"single prior-day baseline proxy, not measured subscriber loss). Mean Telemetry Trust = {cp_sum.get('mean_score', 0)}/100 "
            f"(min {cp_sum.get('min_score', 0)}, {cp_sum.get('cells_low_coverage', 0)} low-coverage cells).",
            size=8.4,
        )

    # 2. 48h Traffic & PRB Vector Charts
    pdf.section("2. Network Traffic & PRB Utilisation Charts (48 Hours)")
    vendors = sorted(active.get("traffic_gb_per_interval", {}).keys())
    if vendors:
        tr_per = {v: _hourly_agg(active["traffic_gb_per_interval"][v], 12, "sum") for v in vendors}
        nh = len(next(iter(tr_per.values())))
        tot_h = [sum((tr_per[v][i] or 0.0) for v in vendors) for i in range(nh)]
        tr_series = [("All Cells", C_INK, tot_h, None)] + [
            (v, VENDOR_COL.get(v, C_MUTED), tr_per[v], None) for v in vendors
        ]
        xticks = [(0, "7 Dec 00:00Z"), (12, "12:00Z"), (24, "8 Dec 00:00Z"), (36, "12:00Z"), (47, "23:00Z")]
        xticks = [(i, lbl) for i, lbl in xticks if i < nh]
        inc_marks = [(int(i["start_iv"] // 12), C_CRIT) for i in active["incidents"] if not i["planned"]]
        pdf.line_chart("Hourly Traffic Carried (GB/h) with Unplanned Incident Markers", tr_series, xticks, y_unit=" GB", height=118, markers=inc_marks)

        prb_series = [
            (v, VENDOR_COL.get(v, C_MUTED), _hourly_agg(active["prb_pct_per_interval"][v], 12, "mean"), None)
            for v in vendors
        ]
        pdf.line_chart("Mean PRB Utilisation by Vendor (%) - CHARLIE Rescaled x100 per Data", prb_series, xticks, y_unit="%", height=102)

    # 3. Priority, Vendor & Telemetry Trust Bar Charts
    pdf.section("3. Outage Priority Breakdown & Lowest-Trust Cells")
    sb = imp.get("severity_breakdown") or {}
    sev_items = [
        ("P1 Critical", sb.get("P1", 0), C_CRIT),
        ("P2 High", sb.get("P2", 0), C_SERIOUS),
        ("P3 Medium", sb.get("P3", 0), C_WARN),
        ("P4 Low", sb.get("P4", 0), C_MUTED),
        ("Planned", s.get("incidents_planned", 0), C_ALPHA),
        ("Blips (suppr)", s.get("down_blips", 0), C_SLEEP),
    ]
    pdf.bar_chart("Incident Severity & Noise Suppression Counts", sev_items, height=96)

    low_cells = (cp.get("cells") or [])[:8]
    if low_cells:
        trust_items = [(c["cell_id"], c["quality_score"], C_CRIT if c["quality_score"] < 80 else C_WARN) for c in low_cells]
        pdf.bar_chart("Lowest Telemetry Trust Scores (0-100 Descriptive Integrity Index)", trust_items, unit="", height=96)

    # 4. Incidents & Maintenance Findings
    pdf.section("4. What Broke: Unplanned & Planned Incidents")
    if lc:
        pdf.paragraph(f"Alert Lifecycle: {lc.get('noise_reduction_note', '')}", size=8.3)
    inc_rows = [
        [
            i["id"], i.get("severity", "-"), i["site_id"], i["vendor"],
            f"{i['start_ist'][5:]}->{i['end_ist'][11:]}", f"{i['duration_min']}m",
            "all 3" if i["whole_site"] else str(len(i["cells"])),
            i.get("fingerprint", "-").replace("_", " "),
            f"{i['est_traffic_lost_gb']:.2f}",
        ]
        for i in active["incidents"]
    ]
    pdf.table(
        ["ID", "Sev", "Site", "Vendor", "IST Window", "Dur", "Cells", "Fingerprint", "GB Lost"],
        inc_rows,
        [44, 34, 48, 44, 96, 32, 34, 134, 45],
        aligns=["l", "l", "l", "l", "l", "r", "r", "l", "r"],
        size=7.4,
    )

    pdf.section("5. Approved Maintenance Windows")
    mw_rows = [
        [m["ticket"], m["site_id"], m["activity"], f"{m['start_ist'][5:]}->{m['end_ist'][11:]}", m["outcome"]]
        for m in active["maintenance"]
    ]
    pdf.table(["Ticket", "Site", "Activity", "IST Window", "Outcome"], mw_rows, [62, 52, 130, 108, 159], size=7.6)

    # 6. Sleeping Cells & Evidence Curves
    pdf.section("6. Sleeping-Cell Suspects & Day-vs-Other-Day Evidence")
    sl_rows = [
        [
            x["cell_id"], x["vendor"], f"{x['start_ist'][5:]}->{x['end_ist'][11:]}",
            f"{x['silent_minutes']}m", f"{x['avg_avail_sec']}s",
            f"{x['traffic_gb']}/{x['usual_traffic_gb']}", f"{x['rrc_total']}/{x['usual_rrc_avg']}",
            f"{x.get('siblings_traffic_ratio', '-')}x", f"{x.get('cell_quality_score', '-')}",
        ]
        for x in active["sleeping"]
    ]
    pdf.table(
        ["Cell", "Vendor", "Silent IST", "Dur", "Avail", "GB Now/Usual", "Users Now/Avg", "Siblings", "Trust"],
        sl_rows,
        [58, 44, 96, 32, 38, 68, 66, 48, 61],
        aligns=["l", "l", "l", "r", "r", "r", "r", "r", "r"],
        size=7.4,
    )

    for sl in active["sleeping"]:
        today_mb = sl.get("series_today_mb") or []
        usual_mb = sl.get("series_usual_mb") or []
        if today_mb and usual_mb:
            # Downsample 288 5-min points to 48 30-min points for crisp chart readability
            t_30 = _hourly_agg(today_mb, 6, "mean")
            u_30 = _hourly_agg(usual_mb, 6, "mean")
            b_s = max(0, (sl["start_iv"] - sl["day_start_iv"]) // 6)
            b_e = min(len(t_30) - 1, (sl["end_iv"] - sl["day_start_iv"]) // 6)
            s_ticks = [(0, "00:00Z"), (12, "06:00Z"), (24, "12:00Z"), (36, "18:00Z"), (47, "23:30Z")]
            pdf.line_chart(
                f"Sleeping Evidence: {sl['cell_id']} ({sl['vendor']} {sl['band_mhz']} MHz) - Silent {sl['silent_minutes']} min",
                [("This Day (MB/5m)", C_ALPHA, t_30, None), ("Other Day Baseline", C_MUTED, u_30, "3 2")],
                s_ticks, y_unit="MB", height=84,
                bands=[(b_s, b_e, (0.94, 0.92, 0.99))],
            )

    # 7. Data Quality Findings & Dictionary Discrepancy
    pdf.section("7. Data Quality Findings, Dictionary Error & Limitations")
    for f in (active.get("quality") or {}).get("findings", []):
        pdf.bullet(f["title"], f["detail"])
    mk = (active.get("quality") or {}).get("multi_kpi")
    if mk:
        pdf.bullet("Multi-KPI Robust Screening (call_drop_rate_pct)", mk.get("note", ""))
    rep_sites = (pat.get("repeat_offender_sites") or [])[:6]
    if rep_sites:
        pdf.bullet(
            "Repeat / Multi-Event Sites",
            ", ".join(f"{r['site_id']} ({r['unplanned_incidents']} inc, {r['blips']} blips)" for r in rep_sites),
        )
    pdf.bullet(
        "Dataset Boundaries & Caveats",
        "48h window provides a single comparison day (low baseline confidence). cells.csv lacks coordinates, radio neighbour adjacency, subscriber/revenue tables, and hardware alarm logs.",
    )

    return pdf.build()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--change-request", action="store_true", help="Generate report for out/change/results.json")
    ap.add_argument("--out", default=None, help="Output PDF path")
    args = ap.parse_args(argv)

    base_path = os.path.join(ROOT, "out", "results.json")
    chg_path = os.path.join(ROOT, "out", "change", "results.json")
    if not os.path.isfile(base_path):
        raise SystemExit("out/results.json not found; run python -m pipeline.run first")
    with open(base_path, encoding="utf-8") as f:
        base_doc = json.load(f)
    change_doc = json.load(open(chg_path, encoding="utf-8")) if os.path.isfile(chg_path) else None

    view = "change" if args.change_request else "base"
    out_path = args.out or os.path.join(ROOT, "out", f"{HANDOVER_REF}-report{'-change' if args.change_request else ''}.pdf")
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    pdf_bytes = generate_pdf_bytes(base_doc, change_doc, view=view)
    with open(out_path, "wb") as f:
        f.write(pdf_bytes)
    print(f"PDF report -> {out_path} ({len(pdf_bytes):,} bytes)")
    return out_path


if __name__ == "__main__":
    main()
