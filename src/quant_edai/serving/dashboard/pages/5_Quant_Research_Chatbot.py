"""Page 5: Quant Research Chatbot (wrapper around standalone cloud chatbot_app)."""

from __future__ import annotations

import os
from pathlib import Path

import streamlit as st

from quant_edai.serving.dashboard.chatbot_app import render_chatbot_page

# Local Streamlit defaults. Cloud Deployment injects GKE DNS + gpt-4o-mini via env,
# so setdefault never overrides values already provided by the runtime.
os.environ.setdefault("AGENTGATEWAY_URL", "http://127.0.0.1:3000/v1")
os.environ.setdefault("FEATURE_API_URL", "http://127.0.0.1:8000")
os.environ.setdefault("LLM_ROUTE_NAME", "qwen2.5:7b")


def _load_dotenv_keys() -> None:
    """Fill GATEWAY_API_KEY / FEATURE_API_KEY from repo .env when Streamlit has no env."""
    env_path = Path(__file__).resolve().parents[5] / ".env"
    if not env_path.is_file():
        return
    wanted = {"GATEWAY_API_KEY", "FEATURE_API_KEY"}
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if key in wanted and not os.getenv(key, "").strip():
            os.environ[key] = value.strip().strip('"').strip("'")


_load_dotenv_keys()

st.set_page_config(
    page_title="Quant Research Chatbot",
    page_icon="💬",
    layout="wide",
)

render_chatbot_page()
