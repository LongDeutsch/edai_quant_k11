#!/usr/bin/env python3
"""Stage 1 Change Detection & Pipeline Mode Classifier for Quant EDAI Jenkins CI/CD.

Implements exact real-COPY change detection rules from `rubic/plan_cd_jenkins.md` (§1.2 & §4.2):
  - 5 cloud services ONLY (never builds Dockerfile.flink or Dockerfile.generator):
      feature-api, chatbot-ui, mcp-features, quant-retrieval, quant-inference
  - Main branch OR pyproject.toml change OR FORCE_BUILD_ALL=true -> builds ALL 5 images sequentially.
  - Release Git tag v*.*.* -> Retag-Only mode (0 Docker rebuilds, server-side GAR retag).
  - Pull Request / feature branch -> Dry-run build/scan changed images ONLY, NEVER pushes to GAR.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

ALL_CLOUD_SERVICES = [
    "feature-api",
    "chatbot-ui",
    "mcp-features",
    "quant-retrieval",
    "quant-inference",
]

SEMVER_TAG_RE = re.compile(r"^v\d+\.\d+\.\d+([-.+][0-9A-Za-z.]+)?$")

# Real COPY paths verified against infra/docker/Dockerfile.{serving,dashboard,mcp,retrieval,kserve}
CHANGE_RULES: dict[str, list[str]] = {
    "CHANGED_SERVING": [
        "src/*",
        "src/**",
        "configs/feast/*",
        "configs/feast/**",
        "infra/docker/Dockerfile.serving",
    ],
    "CHANGED_DASHBOARD": [
        "src/quant_edai/observability/*",
        "src/quant_edai/observability/**",
        "src/quant_edai/serving/dashboard/*",
        "src/quant_edai/serving/dashboard/**",
        "infra/docker/Dockerfile.dashboard",
    ],
    "CHANGED_MCP": [
        "src/quant_edai/mcp_server/*",
        "src/quant_edai/mcp_server/**",
        "src/quant_edai/research_agent/*",
        "src/quant_edai/research_agent/**",
        "src/quant_edai/observability/*",
        "src/quant_edai/observability/**",
        "infra/docker/Dockerfile.mcp",
        "infra/helm/mcp-features/*",
        "infra/helm/mcp-features/**",
    ],
    "CHANGED_RETRIEVAL": [
        "src/quant_edai/rag/*",
        "src/quant_edai/rag/**",
        "src/quant_edai/research_agent/*",
        "src/quant_edai/research_agent/**",
        "infra/docker/Dockerfile.retrieval",
    ],
    "CHANGED_INFERENCE": [
        "src/*",
        "src/**",
        "models/*",
        "models/**",
        "pyproject.toml",
        "infra/docker/Dockerfile.kserve",
    ],
    "CHANGED_STACK_C_CONFIG": [
        "configs/llm/*",
        "configs/llm/**",
        "infra/k8s/gke/*",
        "infra/k8s/gke/**",
    ],
    "CHANGED_OBS": [
        "infra/k8s/gke/observability/*",
        "infra/k8s/gke/observability/**",
    ],
}

FLAG_TO_SERVICE = [
    ("CHANGED_SERVING", "feature-api"),
    ("CHANGED_DASHBOARD", "chatbot-ui"),
    ("CHANGED_MCP", "mcp-features"),
    ("CHANGED_RETRIEVAL", "quant-retrieval"),
    ("CHANGED_INFERENCE", "quant-inference"),
]


def _run_git(args: list[str]) -> str:
    res = subprocess.run(["git", *args], capture_output=True, text=True, check=False)
    if res.returncode != 0:
        return ""
    return res.stdout.strip()


def _matches_any(file_path: str, patterns: list[str]) -> bool:
    norm = file_path.strip().lstrip("./")
    for pat in patterns:
        if pat.endswith("/**"):
            prefix = pat[:-3]
            if norm == prefix or norm.startswith(prefix + "/"):
                return True
        elif fnmatch.fnmatch(norm, pat):
            return True
    return False


def detect_changed_files(change_id: str, change_target: str) -> list[str]:
    """Compute changed files relative to PR base or previous commit."""
    candidates: list[list[str]] = []
    if change_id and change_target:
        candidates.append(["diff", "--name-only", f"origin/{change_target}...HEAD"])
        candidates.append(["diff", "--name-only", f"{change_target}...HEAD"])
    candidates.append(["diff", "--name-only", "HEAD~1", "HEAD"])
    candidates.append(["diff-tree", "--no-commit-id", "--name-only", "-r", "HEAD"])

    for cmd in candidates:
        out = _run_git(cmd)
        if out:
            return sorted({line.strip() for line in out.splitlines() if line.strip()})
    return []


def evaluate_plan(
    *,
    branch_name: str,
    change_id: str,
    tag_name: str,
    changed_files: list[str],
    force_build_all: bool,
    force_full_ci: bool,
    git_sha: str,
    git_short_sha: str,
) -> dict[str, object]:
    effective_tag = tag_name.strip()
    if not effective_tag and SEMVER_TAG_RE.match(branch_name.strip()):
        effective_tag = branch_name.strip()

    is_release_tag = bool(effective_tag and SEMVER_TAG_RE.match(effective_tag))
    is_pr = bool(change_id.strip())
    is_main = (branch_name.strip() == "main") and not is_pr and not is_release_tag

    flags: dict[str, bool] = {}
    for flag_name, patterns in CHANGE_RULES.items():
        flags[flag_name] = any(_matches_any(f, patterns) for f in changed_files)

    pyproject_changed = any(f.strip().lstrip("./") == "pyproject.toml" for f in changed_files)

    if is_release_tag:
        pipeline_mode = "retag_only"
        build_services: list[str] = []
        push_images = False
        run_retag = True
        run_full_test_gate = bool(force_full_ci)
    elif is_main:
        pipeline_mode = "main_build_push"
        build_services = list(ALL_CLOUD_SERVICES)
        push_images = True
        run_retag = False
        run_full_test_gate = True
    else:
        pipeline_mode = "pr_dry_run" if is_pr else "branch_dry_run"
        if force_build_all or pyproject_changed:
            build_services = list(ALL_CLOUD_SERVICES)
        else:
            build_services = [svc for flag, svc in FLAG_TO_SERVICE if flags[flag]]
        # Security invariant: PRs and non-main branches NEVER push to Artifact Registry
        push_images = False
        run_retag = False
        run_full_test_gate = bool(force_full_ci)

    return {
        "GIT_SHA": git_sha,
        "IMAGE_TAG": git_short_sha,
        "BRANCH_NAME": branch_name,
        "CHANGE_ID": change_id,
        "RELEASE_TAG": effective_tag if is_release_tag else "",
        "PIPELINE_MODE": pipeline_mode,
        "IS_MAIN": is_main,
        "IS_PR": is_pr,
        "IS_RELEASE_TAG": is_release_tag,
        "PYPROJECT_CHANGED": pyproject_changed,
        "PUSH_IMAGES": push_images,
        "RUN_RETAG": run_retag,
        "RUN_FULL_TEST_GATE": run_full_test_gate,
        "BUILD_SERVICES": build_services,
        "CHANGED_FILES_COUNT": len(changed_files),
        "CHANGED_FILES": changed_files,
        **flags,
    }


def _bool_str(val: bool) -> str:
    return "1" if val else "0"


def main() -> int:
    parser = argparse.ArgumentParser(description="Quant EDAI Stage 1 change detection.")
    parser.add_argument("--branch", default=os.environ.get("BRANCH_NAME", ""))
    parser.add_argument("--change-id", default=os.environ.get("CHANGE_ID", ""))
    parser.add_argument("--change-target", default=os.environ.get("CHANGE_TARGET", "main"))
    parser.add_argument("--tag-name", default=os.environ.get("TAG_NAME", ""))
    parser.add_argument(
        "--force-build-all",
        default=os.environ.get("FORCE_BUILD_ALL", "false"),
    )
    parser.add_argument(
        "--force-full-ci",
        default=os.environ.get("FORCE_FULL_CI", "false"),
    )
    parser.add_argument(
        "--changed-files-file",
        type=Path,
        default=None,
        help="Optional newline-delimited list of changed files (for offline unit tests).",
    )
    parser.add_argument("--git-sha", default="")
    parser.add_argument("--git-short-sha", default="")
    parser.add_argument("--output-env", type=Path, required=True)
    parser.add_argument("--output-json", type=Path, required=True)
    args = parser.parse_args()

    git_sha = args.git_sha or _run_git(["rev-parse", "HEAD"]) or "0000000000000000000000000000000000000000"
    git_short_sha = args.git_short_sha or _run_git(["rev-parse", "--short=7", "HEAD"]) or git_sha[:7]

    if args.changed_files_file is not None:
        changed_files = [
            line.strip()
            for line in args.changed_files_file.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
    else:
        changed_files = detect_changed_files(args.change_id, args.change_target)

    force_build_all = str(args.force_build_all).strip().lower() in {"1", "true", "yes"}
    force_full_ci = str(args.force_full_ci).strip().lower() in {"1", "true", "yes"}

    plan = evaluate_plan(
        branch_name=args.branch,
        change_id=args.change_id,
        tag_name=args.tag_name,
        changed_files=changed_files,
        force_build_all=force_build_all,
        force_full_ci=force_full_ci,
        git_sha=git_sha,
        git_short_sha=git_short_sha,
    )

    args.output_json.parent.mkdir(parents=True, exist_ok=True)
    args.output_json.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")

    env_lines = [
        f"GIT_SHA={shlex.quote(str(plan['GIT_SHA']))}",
        f"IMAGE_TAG={shlex.quote(str(plan['IMAGE_TAG']))}",
        f"RELEASE_TAG={shlex.quote(str(plan['RELEASE_TAG']))}",
        f"PIPELINE_MODE={shlex.quote(str(plan['PIPELINE_MODE']))}",
        f"IS_MAIN={_bool_str(bool(plan['IS_MAIN']))}",
        f"IS_PR={_bool_str(bool(plan['IS_PR']))}",
        f"IS_RELEASE_TAG={_bool_str(bool(plan['IS_RELEASE_TAG']))}",
        f"PUSH_IMAGES={_bool_str(bool(plan['PUSH_IMAGES']))}",
        f"RUN_RETAG={_bool_str(bool(plan['RUN_RETAG']))}",
        f"RUN_FULL_TEST_GATE={_bool_str(bool(plan['RUN_FULL_TEST_GATE']))}",
        f"BUILD_SERVICES={shlex.quote(' '.join(plan['BUILD_SERVICES']))}",  # type: ignore[arg-type]
    ]
    for flag_name in CHANGE_RULES:
        env_lines.append(f"{flag_name}={_bool_str(bool(plan[flag_name]))}")

    args.output_env.parent.mkdir(parents=True, exist_ok=True)
    args.output_env.write_text("\n".join(env_lines) + "\n", encoding="utf-8")

    print(f"==> Pipeline Mode      : {plan['PIPELINE_MODE']}")
    print(f"==> Image Tag (SHA)    : {plan['IMAGE_TAG']} ({plan['GIT_SHA']})")
    print(f"==> Release Tag        : {plan['RELEASE_TAG'] or 'none'}")
    print(f"==> Changed Files      : {plan['CHANGED_FILES_COUNT']}")
    print(f"==> Run Full Test Gate : {plan['RUN_FULL_TEST_GATE']}")
    print(f"==> Push to GAR        : {plan['PUSH_IMAGES']}")
    print(f"==> Build Services     : {' '.join(plan['BUILD_SERVICES']) or '(none)'}")  # type: ignore[arg-type]
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
