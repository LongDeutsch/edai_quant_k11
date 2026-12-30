#!/usr/bin/env python3
"""Render Trivy JSON vulnerability report (HIGH/MEDIUM) into a self-contained HTML artifact."""

from __future__ import annotations

import argparse
import datetime as dt
import html
import json
from pathlib import Path


def render_html(data: dict, image_ref: str, service: str) -> str:
    rows: list[str] = []
    counts = {"CRITICAL": 0, "HIGH": 0, "MEDIUM": 0, "LOW": 0, "UNKNOWN": 0}

    for result in data.get("Results") or []:
        target = result.get("Target", "")
        for vuln in result.get("Vulnerabilities") or []:
            sev = str(vuln.get("Severity", "UNKNOWN")).upper()
            counts[sev] = counts.get(sev, 0) + 1
            pkg = html.escape(str(vuln.get("PkgName", "")))
            vid = html.escape(str(vuln.get("VulnerabilityID", "")))
            installed = html.escape(str(vuln.get("InstalledVersion", "")))
            fixed = html.escape(str(vuln.get("FixedVersion", "") or "n/a"))
            title = html.escape(str(vuln.get("Title", "") or vuln.get("Description", ""))[:180])
            badge_cls = sev.lower()
            rows.append(
                f"<tr><td>{html.escape(target)}</td><td><code>{pkg}</code></td>"
                f"<td><code>{vid}</code></td><td><span class='badge {badge_cls}'>{sev}</span></td>"
                f"<td>{installed}</td><td>{fixed}</td><td>{title}</td></tr>"
            )

    table_body = (
        "\n".join(rows)
        if rows
        else "<tr><td colspan='7' style='text-align:center;color:#15803d;font-weight:600;'>"
        "No HIGH/MEDIUM fixable vulnerabilities found.</td></tr>"
    )
    now_utc = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Trivy HIGH/MEDIUM Report — {html.escape(service)}</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 24px; color: #0f172a; background: #f8fafc; }}
  h1 {{ margin-bottom: 4px; }}
  .meta {{ color: #475569; font-size: 14px; margin-bottom: 16px; }}
  .summary {{ display: flex; gap: 12px; margin-bottom: 18px; }}
  .card {{ background: #fff; border: 1px solid #e2e8f0; border-radius: 8px; padding: 10px 16px; }}
  table {{ width: 100%; border-collapse: collapse; background: #fff; border: 1px solid #e2e8f0; font-size: 13px; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid #e2e8f0; text-align: left; vertical-align: top; }}
  th {{ background: #f1f5f9; font-weight: 600; }}
  .badge {{ padding: 2px 7px; border-radius: 4px; font-weight: 600; font-size: 11px; color: #fff; }}
  .badge.critical {{ background: #b91c1c; }}
  .badge.high {{ background: #ea580c; }}
  .badge.medium {{ background: #ca8a04; }}
  .badge.low {{ background: #2563eb; }}
  .badge.unknown {{ background: #64748b; }}
</style>
</head>
<body>
  <h1>Trivy Advisory Report (HIGH / MEDIUM) — {html.escape(service)}</h1>
  <div class="meta">Image: <code>{html.escape(image_ref)}</code> &middot; Generated: {now_utc}</div>
  <div class="summary">
    <div class="card"><strong>HIGH:</strong> {counts['HIGH']}</div>
    <div class="card"><strong>MEDIUM:</strong> {counts['MEDIUM']}</div>
    <div class="card"><strong>Total Listed:</strong> {len(rows)}</div>
  </div>
  <table>
    <thead>
      <tr><th>Target</th><th>Package</th><th>CVE</th><th>Severity</th><th>Installed</th><th>Fixed</th><th>Title</th></tr>
    </thead>
    <tbody>
      {table_body}
    </tbody>
  </table>
</body>
</html>
"""


def main() -> int:
    parser = argparse.ArgumentParser(description="Render Trivy JSON to HTML report.")
    parser.add_argument("--input-json", required=True, type=Path)
    parser.add_argument("--output-html", required=True, type=Path)
    parser.add_argument("--image-ref", required=True)
    parser.add_argument("--service", required=True)
    args = parser.parse_args()

    raw = args.input_json.read_text(encoding="utf-8") if args.input_json.exists() else "{}"
    data = json.loads(raw) if raw.strip() else {}
    args.output_html.parent.mkdir(parents=True, exist_ok=True)
    args.output_html.write_text(render_html(data, args.image_ref, args.service), encoding="utf-8")
    print(f"[OK] Wrote Trivy advisory HTML report: {args.output_html}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
