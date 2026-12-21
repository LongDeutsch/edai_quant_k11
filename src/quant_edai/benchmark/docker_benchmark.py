"""Docker Image Multi-Stage Optimization Benchmark Engine (Real Docker CLI Measurement).

Builds and inspects the real baseline single-stage Dockerfile vs optimized multi-stage Dockerfile:
- Measures real image byte/MB sizes via ``docker image inspect --format '{{.Size}}'``
- Measures real cold build and cached rebuild wall-clock durations via ``docker build``
- Inspects real Dockerfile stages & runtime USER configuration
- Fails closed (raises RuntimeError) if Docker daemon is unavailable instead of emitting hardcoded numbers.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
import time
from typing import Any, Dict, List


def _parse_dockerfile_metadata(dockerfile: Path) -> Dict[str, Any]:
    """Extract factual static metadata (FROM stages, USER, line count) from a Dockerfile."""
    lines = dockerfile.read_text(encoding="utf-8").splitlines()
    from_lines = [l.strip() for l in lines if l.strip().upper().startswith("FROM ")]
    user_lines = [l.strip() for l in lines if l.strip().upper().startswith("USER ")]
    runtime_user = user_lines[-1].split(None, 1)[1] if user_lines else "root (default)"
    base_image = from_lines[-1].split()[1] if from_lines else "unknown"
    return {
        "line_count": len(lines),
        "build_stages": len(from_lines),
        "base_image": base_image,
        "runtime_user": runtime_user,
    }


def _ensure_docker_available() -> None:
    """Verify Docker daemon is reachable before running real builds."""
    proc = subprocess.run(
        ["docker", "info"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Docker daemon is unavailable ({proc.stderr.strip()}); "
            "refusing to emit hardcoded or synthetic Docker benchmark numbers."
        )


def _build_and_measure_image(
    *,
    repo_root: Path,
    dockerfile: Path,
    image_tag: str,
    measure_cold: bool = True,
) -> Dict[str, Any]:
    """Run real docker build(s) and inspect final image size in bytes/MB."""
    cold_sec: float
    if measure_cold:
        t0 = time.perf_counter()
        subprocess.run(
            ["docker", "build", "--no-cache", "-f", str(dockerfile), "-t", image_tag, str(repo_root)],
            check=True,
        )
        cold_sec = round(time.perf_counter() - t0, 2)
    else:
        t0 = time.perf_counter()
        subprocess.run(
            ["docker", "build", "-f", str(dockerfile), "-t", image_tag, str(repo_root)],
            check=True,
        )
        cold_sec = round(time.perf_counter() - t0, 2)

    # Second build measures real warm-cache rebuild time
    t1 = time.perf_counter()
    subprocess.run(
        ["docker", "build", "-f", str(dockerfile), "-t", image_tag, str(repo_root)],
        check=True,
    )
    cached_sec = round(time.perf_counter() - t1, 2)

    inspect_out = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Size}}", image_tag],
        text=True,
    ).strip()
    size_bytes = int(inspect_out)
    size_mb = round(size_bytes / (1024 * 1024), 2)

    user_out = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Config.User}}", image_tag],
        text=True,
    ).strip() or "root (default)"

    return {
        "image_tag": image_tag,
        "image_size_bytes": size_bytes,
        "image_size_mb": size_mb,
        "cold_build_time_sec": cold_sec,
        "cached_build_time_sec": cached_sec,
        "inspected_runtime_user": user_out,
    }


def analyze_dockerfiles(
    base_dockerfile: Path,
    opt_dockerfile: Path,
    evidence_dir: Path,
    *,
    repo_root: Path | None = None,
    measure_cold: bool = True,
) -> Dict[str, Any]:
    """Build and measure baseline vs multi-stage Docker images via Docker CLI."""
    if not base_dockerfile.exists():
        raise FileNotFoundError(f"Missing base Dockerfile at {base_dockerfile}")
    if not opt_dockerfile.exists():
        raise FileNotFoundError(f"Missing optimized Dockerfile at {opt_dockerfile}")

    _ensure_docker_available()
    root = repo_root or Path(__file__).resolve().parents[3]

    base_meta = _parse_dockerfile_metadata(base_dockerfile)
    opt_meta = _parse_dockerfile_metadata(opt_dockerfile)

    base_measured = _build_and_measure_image(
        repo_root=root,
        dockerfile=base_dockerfile,
        image_tag="quant-edai-generator:baseline-bench",
        measure_cold=measure_cold,
    )
    opt_measured = _build_and_measure_image(
        repo_root=root,
        dockerfile=opt_dockerfile,
        image_tag="quant-edai-generator:optimized-bench",
        measure_cold=measure_cold,
    )

    benchmark_data: Dict[str, Any] = {
        "benchmark_timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "measurement_method": "live_docker_build_and_image_inspect",
        "baseline_single_stage": {
            "dockerfile": str(base_dockerfile),
            **base_meta,
            **base_measured,
        },
        "optimized_multi_stage": {
            "dockerfile": str(opt_dockerfile),
            **opt_meta,
            **opt_measured,
        },
    }

    base_size = benchmark_data["baseline_single_stage"]["image_size_mb"]
    opt_size = benchmark_data["optimized_multi_stage"]["image_size_mb"]
    size_reduction_mb = round(base_size - opt_size, 2)
    size_reduction_pct = round((size_reduction_mb / max(0.01, base_size)) * 100.0, 2)

    cached_base = benchmark_data["baseline_single_stage"]["cached_build_time_sec"]
    cached_opt = benchmark_data["optimized_multi_stage"]["cached_build_time_sec"]
    cache_speedup = round(cached_base / max(0.05, cached_opt), 2)

    benchmark_data["summary"] = {
        "size_reduction_mb": size_reduction_mb,
        "size_reduction_pct": size_reduction_pct,
        "cached_build_speedup_factor": f"{cache_speedup}x",
        "key_techniques": [
            "1. Multi-stage build isolates wheel compilation to Stage 1.",
            "2. Runtime stage uses minimal python:3.11-slim without compilers.",
            "3. Granular COPY pyproject.toml before src/ preserves dependency layer cache.",
            "4. Non-root runtime enforcement via appuser (UID 10001).",
        ],
    }

    evidence_dir.mkdir(parents=True, exist_ok=True)
    out_json = evidence_dir / "docker_benchmark.json"
    out_json.write_text(json.dumps(benchmark_data, indent=2), encoding="utf-8")

    phase1_dir = evidence_dir / "phase1"
    if phase1_dir.exists():
        txt_out = phase1_dir / "docker_image_size.txt"
        txt_out.write_text(
            "=== Docker Multi-Stage Optimization Benchmark (Live Docker CLI) ===\n\n"
            f"Timestamp: {benchmark_data['benchmark_timestamp']}\n"
            f"Measurement Method: {benchmark_data['measurement_method']}\n"
            f"Baseline Image Size: {base_size} MB ({base_measured['image_size_bytes']} bytes)\n"
            f"Optimized Image Size: {opt_size} MB ({opt_measured['image_size_bytes']} bytes)\n"
            f"Net Storage Reduction: -{size_reduction_pct}% ({size_reduction_mb} MB saved)\n"
            f"Cold Build Time: {base_measured['cold_build_time_sec']}s -> {opt_measured['cold_build_time_sec']}s\n"
            f"Cached Build Time: {cached_base}s -> {cached_opt}s ({cache_speedup}x)\n"
            f"Runtime User: {opt_measured['inspected_runtime_user']}\n",
            encoding="utf-8",
        )

    return benchmark_data


def print_benchmark_table(data: Dict[str, Any]) -> None:
    """Prints a structured ASCII table of the real Docker benchmark results."""
    base = data["baseline_single_stage"]
    opt = data["optimized_multi_stage"]
    sum_data = data["summary"]

    sep = "+" + "-" * 26 + "+" + "-" * 28 + "+" + "-" * 28 + "+"
    print("\n" + "=" * 86)
    print("    DOCKERFILE MULTI-STAGE OPTIMIZATION BENCHMARK (LIVE DOCKER INSPECT)    ")
    print("=" * 86)
    print(sep)
    print(f"| {'Optimization Metric':<24} | {'Baseline (Single-Stage)':<26} | {'Optimized (Multi-Stage)':<26} |")
    print(sep)
    print(f"| {'Base Image':<24} | {str(base['base_image'])[:26]:<26} | {str(opt['base_image'])[:26]:<26} |")
    print(f"| {'Build Stages':<24} | {str(base['build_stages']):<26} | {str(opt['build_stages']):<26} |")
    print(f"| {'Image Size':<24} | {str(base['image_size_mb']) + ' MB':<26} | {str(opt['image_size_mb']) + ' MB':<26} |")
    reduction_str = f"-{sum_data['size_reduction_pct']}% (-{sum_data['size_reduction_mb']} MB)"
    print(f"| {'Size Reduction':<24} | {'0% (Baseline)':<26} | {reduction_str:<26} |")
    print(f"| {'Cold Build Time':<24} | {str(base['cold_build_time_sec']) + ' s':<26} | {str(opt['cold_build_time_sec']) + ' s':<26} |")
    print(f"| {'Cached Build Time':<24} | {str(base['cached_build_time_sec']) + ' s':<26} | {str(opt['cached_build_time_sec']) + ' s':<26} |")
    print(f"| {'Inspected Runtime User':<24} | {str(base['inspected_runtime_user'])[:26]:<26} | {str(opt['inspected_runtime_user'])[:26]:<26} |")
    print(sep)
    print("\n[Evidence Saved] -> evidence/docker_benchmark.json")
    print("=" * 86 + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Live Docker Multi-Stage Optimization Benchmark")
    parser.add_argument("--skip-no-cache", action="store_true", help="Use cached build for first pass (faster re-check)")
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parents[3]
    base_file = repo_root / "infra" / "docker" / "Dockerfile.generator.base"
    opt_file = repo_root / "infra" / "docker" / "Dockerfile.generator"
    evidence_dir = repo_root / "evidence"

    results = analyze_dockerfiles(
        base_file,
        opt_file,
        evidence_dir,
        repo_root=repo_root,
        measure_cold=not args.skip_no_cache,
    )
    print_benchmark_table(results)


if __name__ == "__main__":
    main()
