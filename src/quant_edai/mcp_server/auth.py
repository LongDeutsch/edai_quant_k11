"""Pure ASGI API-key authentication middleware for Quant EDAI MCP SSE Server.

Designed specifically for streaming SSE transports (avoids Starlette BaseHTTPMiddleware
buffering issues). Enforces ``MCP_API_KEY`` via ``X-API-Key`` or ``Authorization: Bearer``
using constant-time comparison (``hmac.compare_digest``). Health probe endpoints remain
exempt so Kubernetes liveness/readiness probes succeed without credentials.
"""

from __future__ import annotations

import hmac
import json
import os
from typing import Any, Awaitable, Callable, Iterable, Optional

HEALTH_EXEMPT_PATHS = frozenset({"/health", "/health/live", "/health/ready", "/metrics"})


def extract_api_key_from_headers(headers: Iterable[tuple[bytes, bytes]]) -> str:
    """Extract API key from raw ASGI headers (X-API-Key takes precedence over Bearer)."""
    x_api_key = ""
    bearer = ""
    for raw_name, raw_val in headers:
        name = raw_name.decode("latin1").lower()
        val = raw_val.decode("latin1").strip()
        if name == "x-api-key" and val:
            x_api_key = val
        elif name == "authorization" and val.lower().startswith("bearer "):
            bearer = val[7:].strip()
    return x_api_key or bearer


class MCPApiKeyMiddleware:
    """Pure ASGI middleware enforcing MCP_API_KEY on SSE & message endpoints."""

    def __init__(
        self,
        app: Callable[..., Awaitable[Any]],
        api_key: Optional[str] = None,
    ) -> None:
        self.app = app
        self._explicit_api_key = api_key

    def _expected_key(self) -> str:
        if self._explicit_api_key is not None:
            return self._explicit_api_key.strip()
        return os.environ.get("MCP_API_KEY", "").strip()

    async def __call__(self, scope: dict, receive: Callable, send: Callable) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path", "")
        expected = self._expected_key()
        if not expected or path in HEALTH_EXEMPT_PATHS:
            await self.app(scope, receive, send)
            return

        provided = extract_api_key_from_headers(scope.get("headers", []))
        if not provided or not hmac.compare_digest(provided, expected):
            body = json.dumps({"detail": "Invalid or missing MCP API key"}).encode("utf-8")
            await send(
                {
                    "type": "http.response.start",
                    "status": 401,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode("ascii")),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body})
            return

        await self.app(scope, receive, send)
