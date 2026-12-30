"""Unit tests for Phase 2 Jenkins CI & Build Gate helper scripts."""

from __future__ import annotations

import datetime as dt
import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = ROOT / "infra" / "jenkins" / "scripts"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


detect_changes = _load_module("detect_changes", SCRIPTS_DIR / "detect_changes.py")
trivy_waivers = _load_module("trivy_waivers", SCRIPTS_DIR / "trivy_waivers.py")
render_trivy_html = _load_module("render_trivy_html", SCRIPTS_DIR / "render_trivy_html.py")


def test_detect_changes_main_builds_all_5_and_pushes():
    plan = detect_changes.evaluate_plan(
        branch_name="main",
        change_id="",
        tag_name="",
        changed_files=["docs/CI_CD_RUNBOOK.md"],
        force_build_all=False,
        force_full_ci=False,
        git_sha="a" * 40,
        git_short_sha="aaaaaaa",
    )
    assert plan["PIPELINE_MODE"] == "main_build_push"
    assert plan["PUSH_IMAGES"] is True
    assert plan["RUN_RETAG"] is False
    assert plan["RUN_FULL_TEST_GATE"] is True
    assert plan["BUILD_SERVICES"] == [
        "feature-api",
        "chatbot-ui",
        "mcp-features",
        "quant-retrieval",
        "quant-inference",
    ]


def test_detect_changes_pr_never_pushes_and_scopes_to_changed_copy_paths():
    plan = detect_changes.evaluate_plan(
        branch_name="PR-42",
        change_id="42",
        tag_name="",
        changed_files=["infra/docker/Dockerfile.dashboard"],
        force_build_all=False,
        force_full_ci=False,
        git_sha="b" * 40,
        git_short_sha="bbbbbbb",
    )
    assert plan["PIPELINE_MODE"] == "pr_dry_run"
    assert plan["PUSH_IMAGES"] is False
    assert plan["RUN_RETAG"] is False
    assert plan["RUN_FULL_TEST_GATE"] is False
    assert plan["BUILD_SERVICES"] == ["chatbot-ui"]


def test_detect_changes_pr_pyproject_forces_all_5_still_no_push():
    plan = detect_changes.evaluate_plan(
        branch_name="PR-99",
        change_id="99",
        tag_name="",
        changed_files=["pyproject.toml"],
        force_build_all=False,
        force_full_ci=False,
        git_sha="c" * 40,
        git_short_sha="ccccccc",
    )
    assert plan["PIPELINE_MODE"] == "pr_dry_run"
    assert plan["PUSH_IMAGES"] is False
    assert len(plan["BUILD_SERVICES"]) == 5


def test_detect_changes_pr_docs_only_skips_image_builds():
    plan = detect_changes.evaluate_plan(
        branch_name="PR-7",
        change_id="7",
        tag_name="",
        changed_files=["docs/CI_CD_RUNBOOK.md", "infra/docker/Dockerfile.flink"],
        force_build_all=False,
        force_full_ci=False,
        git_sha="d" * 40,
        git_short_sha="ddddddd",
    )
    assert plan["PUSH_IMAGES"] is False
    assert plan["BUILD_SERVICES"] == []


def test_detect_changes_release_tag_is_retag_only_zero_rebuilds():
    plan = detect_changes.evaluate_plan(
        branch_name="v0.1.0",
        change_id="",
        tag_name="v0.1.0",
        changed_files=["src/quant_edai/serving/api_feature_fetch.py"],
        force_build_all=True,
        force_full_ci=False,
        git_sha="e" * 40,
        git_short_sha="eeeeeee",
    )
    assert plan["PIPELINE_MODE"] == "retag_only"
    assert plan["IS_RELEASE_TAG"] is True
    assert plan["RUN_RETAG"] is True
    assert plan["PUSH_IMAGES"] is False
    assert plan["BUILD_SERVICES"] == []
    assert plan["RELEASE_TAG"] == "v0.1.0"


def test_trivy_waivers_default_file_is_valid_and_empty():
    waiver_file = ROOT / "infra" / "jenkins" / "trivy-waivers.txt"
    active, errors = trivy_waivers.parse_waivers(waiver_file, today=dt.date(2026, 12, 30))
    assert errors == []
    assert active == []


def test_trivy_waivers_accepts_active_and_rejects_expired(tmp_path: Path):
    active_file = tmp_path / "active.txt"
    active_file.write_text(
        "# comment\nCVE-2026-12345  2027-01-15  # upstream patch pending\n",
        encoding="utf-8",
    )
    active, errors = trivy_waivers.parse_waivers(active_file, today=dt.date(2026, 12, 30))
    assert errors == []
    assert active == [("CVE-2026-12345", dt.date(2027, 1, 15))]

    expired_file = tmp_path / "expired.txt"
    expired_file.write_text(
        "CVE-2025-99999  2026-12-01  # stale waiver\n",
        encoding="utf-8",
    )
    active_exp, errors_exp = trivy_waivers.parse_waivers(expired_file, today=dt.date(2026, 12, 30))
    assert active_exp == []
    assert len(errors_exp) == 1
    assert "EXPIRED" in errors_exp[0]


def test_render_trivy_html_renders_counts_and_escapes(tmp_path: Path):
    sample = {
        "Results": [
            {
                "Target": "python-pkg",
                "Vulnerabilities": [
                    {
                        "PkgName": "urllib3",
                        "VulnerabilityID": "CVE-2026-00001",
                        "Severity": "HIGH",
                        "InstalledVersion": "2.0.0",
                        "FixedVersion": "2.0.7",
                        "Title": "Sample <script>alert(1)</script> advisory",
                    }
                ],
            }
        ]
    }
    html_out = render_trivy_html.render_html(sample, "repo/feature-api:abc1234", "feature-api")
    assert "HIGH:</strong> 1" in html_out
    assert "CVE-2026-00001" in html_out
    assert "&lt;script&gt;" in html_out
    assert "<script>" not in html_out

    empty_html = render_trivy_html.render_html({}, "repo/feature-api:abc1234", "feature-api")
    assert "No HIGH/MEDIUM fixable vulnerabilities found." in empty_html
    assert json.dumps(sample)  # sanity
