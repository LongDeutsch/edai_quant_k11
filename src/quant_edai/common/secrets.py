"""Centralized credential & configuration loader (reads .env / environment variables).

Eliminates hardcoded passwords across Python modules while remaining compatible with:
- Local development via gitignored root ``.env`` file (see ``.env.example``)
- Docker Compose ``--env-file .env`` environment injection
- Kubernetes / HashiCorp Vault secret injection via pod environment variables
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional, Tuple

_DOTENV_LOADED = False


def _ensure_dotenv_loaded() -> None:
    """Load repository root .env once without overwriting existing process env vars."""
    global _DOTENV_LOADED
    if _DOTENV_LOADED:
        return
    _DOTENV_LOADED = True

    repo_root = Path(__file__).resolve().parents[3]
    env_path = repo_root / ".env"
    if not env_path.exists():
        return

    try:
        import dotenv

        dotenv.load_dotenv(env_path, override=False)
        return
    except ImportError:
        pass

    # Minimal fallback parser when python-dotenv is not installed
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val
    except Exception:
        pass


def get_env_secret(
    *keys: str,
    required: bool = False,
    default: Optional[str] = None,
) -> Optional[str]:
    """Return the first non-empty environment variable among ``keys``."""
    _ensure_dotenv_loaded()
    for key in keys:
        val = os.environ.get(key)
        if val is not None and val.strip() != "":
            return val.strip()
    if required:
        raise RuntimeError(
            f"Missing required secret environment variable (checked: {', '.join(keys)}). "
            "Configure it in .env (copy from .env.example) or inject via Vault/Secret."
        )
    return default


def get_minio_credentials(required: bool = False) -> Tuple[Optional[str], Optional[str]]:
    """Return (access_key, secret_key) for MinIO / S3A from environment."""
    access = get_env_secret("MINIO_ACCESS_KEY", "MINIO_ROOT_USER", "AWS_ACCESS_KEY_ID", required=required)
    secret = get_env_secret("MINIO_SECRET_KEY", "MINIO_ROOT_PASSWORD", "AWS_SECRET_ACCESS_KEY", required=required)
    return access, secret


def get_clickhouse_credentials(required: bool = False) -> Tuple[str, str]:
    """Return (user, password) for ClickHouse HTTP/Native clients from environment."""
    user = get_env_secret("CLICKHOUSE_USER", default="quant") or "quant"
    password = get_env_secret("CLICKHOUSE_PASSWORD", required=required, default="") or ""
    return user, password


def get_postgres_url(required: bool = False) -> Optional[str]:
    """Return PostgreSQL connection URI built from DATABASE_URL or POSTGRES_* env vars."""
    direct = get_env_secret("DATABASE_URL")
    if direct:
        return direct
    host = get_env_secret("POSTGRES_HOST", default="localhost") or "localhost"
    port = get_env_secret("POSTGRES_PORT", default="5432") or "5432"
    user = get_env_secret("POSTGRES_USER", default="quant") or "quant"
    db = get_env_secret("POSTGRES_DB", default="quant_db") or "quant_db"
    password = get_env_secret("POSTGRES_PASSWORD", required=required)
    if not password:
        return None
    return f"postgresql://{user}:{password}@{host}:{port}/{db}"
