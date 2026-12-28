"""Locust Load Test Suite for Quant EDAI Feature Fetch Web API.

Covers Rubric EDAI-2 R32 (Local Testing):
  Load test the Web API (`quant_edai.serving.api_feature_fetch`) to measure
  throughput (req/s), latency percentiles (p50/p95/p99), and error rate,
  exporting an HTML SLA report (`evidence/verification/locust_sla_report.html`).

Usage:
  1. Start API server:
     PYTHONPATH=src .venv/bin/python -m quant_edai.serving.api_feature_fetch --host 127.0.0.1 --port 8000
  2. Run headless SLA benchmark:
     .venv/bin/locust -f tests/performance/locustfile.py --host http://127.0.0.1:8000 \
       --headless -u 30 -r 5 -t 30s --html evidence/verification/locust_sla_report.html
"""

from __future__ import annotations

import os
import random

from locust import HttpUser, between, task

DEFAULT_TICKERS = [
    t.strip().upper()
    for t in os.getenv("LOCUST_TICKERS", "AAPL,MSFT,NVDA,GOOGL,AMZN").split(",")
    if t.strip()
]


class FeatureFetchApiUser(HttpUser):
    """Simulated quant inference client hitting the async Feature Fetch API."""

    wait_time = between(0.05, 0.20)

    def _auth_headers(self) -> dict[str, str]:
        api_key = os.getenv("FEATURE_API_KEY", "").strip()
        return {"X-API-Key": api_key} if api_key else {}

    @task(5)
    def get_single_ticker_features(self) -> None:
        """Fetch online features for a single random ticker."""
        ticker = random.choice(DEFAULT_TICKERS)
        with self.client.get(
            f"/v1/features/{ticker}",
            headers=self._auth_headers(),
            name="/v1/features/[ticker]",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                body = resp.json()
                if body.get("status") == "SUCCESS" and body.get("ticker_symbol") == ticker:
                    resp.success()
                else:
                    resp.failure(f"Unexpected payload for {ticker}: {body}")
            else:
                resp.failure(f"HTTP {resp.status_code}: {resp.text[:120]}")

    @task(3)
    def post_batch_features(self) -> None:
        """Fetch a concurrent batch of 3-5 tickers."""
        k = min(len(DEFAULT_TICKERS), random.randint(3, 5))
        batch = random.sample(DEFAULT_TICKERS, k=k)
        with self.client.post(
            "/v1/features/batch",
            headers=self._auth_headers(),
            json={"tickers": batch},
            name="/v1/features/batch",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                body = resp.json()
                if body.get("status") == "SUCCESS" and body.get("total_requested") == len(batch):
                    resp.success()
                else:
                    resp.failure(f"Unexpected batch payload: {body}")
            else:
                resp.failure(f"HTTP {resp.status_code}: {resp.text[:120]}")

    @task(2)
    def get_health_readiness(self) -> None:
        """Simulate Kubernetes readiness probes alongside live traffic."""
        with self.client.get(
            "/health",
            name="/health",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200 and resp.json().get("status") == "HEALTHY":
                resp.success()
            else:
                resp.failure(f"Readiness failed: HTTP {resp.status_code}")
