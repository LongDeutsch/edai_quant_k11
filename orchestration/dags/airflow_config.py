"""Shared Airflow configuration helpers for Quant EDAI DAGs.

Resolution order (highest priority first):
1. ``dag_run.conf`` (per-run override)
2. Airflow ``Variable`` / ``Connection`` (centralized orchestrator config)
3. Process environment variables (``os.environ``)
4. Explicit default argument (never hardcoded secrets)
"""

from __future__ import annotations

import logging
import os
from typing import Any, Optional, Tuple

logger = logging.getLogger("AirflowConfig")


def get_airflow_variable(key: str, default: Any = None) -> Any:
    """Safely fetch an Airflow Variable when running inside an Airflow runtime."""
    try:
        from airflow.models import Variable

        val = Variable.get(key, default_var=None)
        if val is not None and str(val).strip() != "":
            return val
    except Exception:
        # Outside Airflow or metadata DB unavailable (e.g. unit tests / standalone CLI)
        pass
    return default


def get_dag_param(kwargs: dict, key: str, default: Any = None) -> Any:
    """Extract runtime parameter: dag_run.conf -> Airflow Variable -> os.environ -> default."""
    dag_run = kwargs.get("dag_run")
    if dag_run and getattr(dag_run, "conf", None) and key in dag_run.conf:
        val = dag_run.conf[key]
        if val is not None and str(val).strip() != "":
            return val

    var_val = get_airflow_variable(key, default=None)
    if var_val is not None:
        return var_val

    env_val = os.environ.get(key)
    if env_val is not None and str(env_val).strip() != "":
        return env_val

    return default


def get_connection_credentials(
    conn_id: str,
    *,
    env_user_keys: Tuple[str, ...] = (),
    env_pass_keys: Tuple[str, ...] = (),
    env_host_keys: Tuple[str, ...] = (),
    default_host: Optional[str] = None,
) -> dict[str, Optional[str]]:
    """Read service credentials from an Airflow Connection with env fallback.

    Never returns hardcoded default passwords.
    """
    host: Optional[str] = None
    login: Optional[str] = None
    password: Optional[str] = None
    port: Optional[int] = None

    try:
        from airflow.hooks.base import BaseHook

        conn = BaseHook.get_connection(conn_id)
        if conn is not None:
            host = conn.host or None
            login = conn.login or None
            password = conn.password or None
            port = conn.port or None
            extra = conn.extra_dejson or {}
            if not host and extra.get("endpoint_url"):
                host = str(extra["endpoint_url"])
    except Exception:
        pass

    if not host:
        for k in env_host_keys:
            v = get_airflow_variable(k) or os.environ.get(k)
            if v:
                host = str(v)
                break
    if not host:
        host = default_host

    if not login:
        for k in env_user_keys:
            v = get_airflow_variable(k) or os.environ.get(k)
            if v:
                login = str(v)
                break

    if not password:
        for k in env_pass_keys:
            v = get_airflow_variable(k) or os.environ.get(k)
            if v:
                password = str(v)
                break

    return {
        "host": host,
        "port": str(port) if port is not None else None,
        "login": login,
        "password": password,
    }


def get_minio_credentials(kwargs: Optional[dict] = None) -> dict[str, str]:
    """Resolve MinIO endpoint and S3 access/secret keys via Airflow Connection or env.

    Raises RuntimeError if credentials are missing so callers never fall back to
    mismatched hardcoded credentials.
    """
    kw = kwargs or {}
    creds = get_connection_credentials(
        "minio_default",
        env_user_keys=("MINIO_ACCESS_KEY", "MINIO_ROOT_USER", "AWS_ACCESS_KEY_ID"),
        env_pass_keys=("MINIO_SECRET_KEY", "MINIO_ROOT_PASSWORD", "AWS_SECRET_ACCESS_KEY"),
        env_host_keys=("MINIO_ENDPOINT",),
        default_host="http://minio:9000",
    )

    endpoint = (
        get_dag_param(kw, "MINIO_ENDPOINT", None)
        or creds["host"]
        or "http://minio:9000"
    )
    if creds["port"] and ":" not in endpoint.split("://")[-1]:
        endpoint = f"{endpoint}:{creds['port']}"
    if not endpoint.startswith(("http://", "https://")):
        endpoint = f"http://{endpoint}"

    access_key = get_dag_param(kw, "MINIO_ACCESS_KEY", None) or creds["login"]
    secret_key = get_dag_param(kw, "MINIO_SECRET_KEY", None) or creds["password"]

    if not access_key or not secret_key:
        raise RuntimeError(
            "MinIO credentials missing: configure Airflow Connection 'minio_default' "
            "or set MINIO_ACCESS_KEY/MINIO_SECRET_KEY (or MINIO_ROOT_USER/MINIO_ROOT_PASSWORD)."
        )

    return {
        "endpoint": endpoint,
        "access_key": str(access_key),
        "secret_key": str(secret_key),
    }
