"""Unit-test isolation fixtures (never leak local .env auth secrets into unit tests)."""

import pytest


@pytest.fixture(autouse=True)
def isolate_feature_api_key_for_unit_tests(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear ambient FEATURE_API_KEY loaded from local .env.

    Auth behavior is explicitly verified in ``tests/unit/test_feature_api_auth.py``
    using ``monkeypatch.setenv("FEATURE_API_KEY", ...)``.
    """
    monkeypatch.delenv("FEATURE_API_KEY", raising=False)
