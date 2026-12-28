"""Self-contained Local Locust SLA Runner for Feature Fetch Web API.

Starts `quant_edai.serving.api_feature_fetch` on a local port, verifies live Redis
connectivity (seeding sample tickers if Redis is reachable but empty, or failing
closed unless --allow-mock is explicitly passed), executes Locust headless load
test, exports HTML + CSV SLA reports, and shuts down the API cleanly.
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

from quant_edai.ml.feast.feast_manager import FeastFeatureStoreManager

SEED_TICKERS = ["AAPL", "MSFT", "NVDA", "GOOGL", "AMZN"]


def _seed_redis_if_needed(mgr: FeastFeatureStoreManager) -> bool:
    """Return True if live Redis is reachable; seed default tickers if missing."""
    if not mgr.ping_redis(True):
        return False
    redis_client = mgr.get_redis_client()
    existing = mgr.get_online_features([{"ticker_symbol": t} for t in SEED_TICKERS], require_redis=True)
    missing = [
        r["ticker_symbol"]
        for r in existing.get("records", [])
        if r.get("status") == "NOT_FOUND"
    ]
    if missing and redis_client is not None:
        now = "2026-12-25T09:00:00+00:00"
        for sym in missing:
            mapping = {
                "ticker_symbol": sym,
                "close_price": "185.50",
                "sma_20": "182.10",
                "sma_50": "176.40",
                "sma_ratio_20_50": "1.0323",
                "rsi_14d": "57.80",
                "macd_12_26": "1.20",
                "macd_signal_9": "0.95",
                "macd_histogram": "0.25",
                "rolling_volatility_30d": "0.19",
                "intraday_return_1d": "0.0085",
                "rolling_vwap_5m": "185.30",
                "rolling_volatility_5m": "0.0035",
                "intraday_vwap_spread": "0.0011",
                "last_updated": now,
            }
            redis_client.hset(f"fv_ticker_technical_indicators:{sym}", mapping=mapping)
            if mgr.dataset_id:
                redis_client.hset(f"fv_ticker_technical_indicators:{mgr.dataset_id}:{sym}", mapping=mapping)
    return True


def _wait_for_health(url: str, timeout_s: float = 15.0) -> bool:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return True
        except Exception:
            time.sleep(0.25)
    return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Run local Locust SLA benchmark against FeatureFetchAPI")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8099)
    parser.add_argument("--users", type=int, default=30)
    parser.add_argument("--spawn-rate", type=int, default=5)
    parser.add_argument("--run-time", default="20s")
    parser.add_argument("--html", default="evidence/verification/locust_sla_report.html")
    parser.add_argument("--csv-prefix", default="evidence/verification/locust_sla")
    args = parser.parse_args()

    out_html = Path(args.html)
    out_html.parent.mkdir(parents=True, exist_ok=True)

    mgr = FeastFeatureStoreManager()
    redis_live = _seed_redis_if_needed(mgr)
    print(f"[Locust SLA] Live Redis reachable: {redis_live}")
    if not redis_live:
        print(
            "[Locust SLA] ERROR: Local Redis (127.0.0.1:6379) is not reachable. "
            "Start Redis (e.g. `docker compose -f infra/docker-compose.yml up -d redis`) and re-run.",
            file=sys.stderr,
        )
        return 1

    env = os.environ.copy()
    env["PYTHONPATH"] = "src"
    server_cmd = [
        sys.executable,
        "-m",
        "quant_edai.serving.api_feature_fetch",
        "--host",
        args.host,
        "--port",
        str(args.port),
    ]
    server_proc = subprocess.Popen(
        server_cmd,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        base_url = f"http://{args.host}:{args.port}"
        if not _wait_for_health(f"{base_url}/health", timeout_s=15.0):
            print("[Locust SLA] ERROR: FeatureFetchAPI failed to become healthy.", file=sys.stderr)
            return 1

        locust_bin = str(Path(sys.executable).parent / "locust")
        locust_cmd = [
            locust_bin,
            "-f",
            "tests/performance/locustfile.py",
            "--host",
            base_url,
            "--headless",
            "-u",
            str(args.users),
            "-r",
            str(args.spawn_rate),
            "-t",
            args.run_time,
            "--html",
            str(out_html),
            "--csv",
            args.csv_prefix,
        ]
        print(f"[Locust SLA] Executing: {' '.join(locust_cmd)}")
        result = subprocess.run(locust_cmd, env=env)
        print(f"[Locust SLA] Report saved to: {out_html}")
        return result.returncode
    finally:
        server_proc.send_signal(signal.SIGTERM)
        try:
            server_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            server_proc.kill()


if __name__ == "__main__":
    raise SystemExit(main())
