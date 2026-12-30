#!/usr/bin/env python3
"""Parse and validate time-bounded Trivy CVE waivers.

Format per non-comment line:
    CVE-YYYY-NNNNN  YYYY-MM-DD  # optional justification

Behavior:
  - Fails fast (exit 1) if any line has invalid syntax or an expired date
    (expiry_date < current UTC date).
  - Writes active unexpired CVE IDs (one per line) to --output-ignorefile when
    at least one active waiver exists; removes stale output file otherwise.
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
import sys
from pathlib import Path

WAIVER_RE = re.compile(r"^(CVE-\d{4}-\d{4,})\s+(\d{4}-\d{2}-\d{2})$")


def parse_waivers(
    waiver_file: Path, today: dt.date | None = None
) -> tuple[list[tuple[str, dt.date]], list[str]]:
    """Return (active_waivers, errors) from a waiver registry file."""
    current_date = today or dt.datetime.now(dt.timezone.utc).date()
    active: list[tuple[str, dt.date]] = []
    errors: list[str] = []

    if not waiver_file.exists():
        return active, errors

    for lineno, raw_line in enumerate(waiver_file.read_text(encoding="utf-8").splitlines(), start=1):
        code_part = raw_line.split("#", 1)[0].strip()
        if not code_part:
            continue

        match = WAIVER_RE.match(code_part)
        if not match:
            errors.append(
                f"{waiver_file}:{lineno}: invalid waiver format '{code_part}' "
                "(expected 'CVE-YYYY-NNNNN YYYY-MM-DD # reason')"
            )
            continue

        cve_id, expiry_str = match.group(1), match.group(2)
        try:
            expiry = dt.date.fromisoformat(expiry_str)
        except ValueError:
            errors.append(f"{waiver_file}:{lineno}: invalid ISO date '{expiry_str}' for {cve_id}")
            continue

        if expiry < current_date:
            errors.append(
                f"{waiver_file}:{lineno}: EXPIRED waiver for {cve_id} "
                f"(expired {expiry.isoformat()}, today UTC is {current_date.isoformat()}). "
                "Patch the image or renew with documented justification."
            )
            continue

        active.append((cve_id, expiry))

    return active, errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate time-bounded Trivy CVE waivers.")
    parser.add_argument("--waiver-file", required=True, type=Path)
    parser.add_argument("--output-ignorefile", required=True, type=Path)
    parser.add_argument(
        "--today",
        default=None,
        help="Override UTC date (YYYY-MM-DD) for deterministic testing.",
    )
    args = parser.parse_args()

    today = dt.date.fromisoformat(args.today) if args.today else None
    active, errors = parse_waivers(args.waiver_file, today=today)

    if errors:
        for err in errors:
            print(f"[ERROR] {err}", file=sys.stderr)
        return 1

    if active:
        args.output_ignorefile.parent.mkdir(parents=True, exist_ok=True)
        content = "\n".join(cve for cve, _ in active) + "\n"
        args.output_ignorefile.write_text(content, encoding="utf-8")
        summary = ", ".join(f"{cve} (until {exp.isoformat()})" for cve, exp in active)
        print(f"[WARN] Active Trivy waivers applied ({len(active)}): {summary}")
    else:
        if args.output_ignorefile.exists():
            args.output_ignorefile.unlink()
        print(f"[OK] Zero active Trivy waivers in {args.waiver_file} (strict CRITICAL enforcement).")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
