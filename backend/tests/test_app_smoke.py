"""Smoke tests for the slimmed backend: only auth and the Claude session API remain."""
from fastapi.testclient import TestClient

from app.main import app


def _paths() -> set[str]:
    return set(app.openapi()["paths"])


def test_only_auth_and_claude_routes_are_mounted():
    api = {p for p in _paths() if p.startswith("/api/") and not p.startswith(("/api/docs", "/api/redoc", "/api/openapi"))}
    assert api, "no API routes mounted"
    stray = {p for p in api if not p.startswith(("/api/auth/", "/api/claude/"))}
    assert not stray, f"unexpected routes: {sorted(stray)}"
    assert "/api/claude/sessions" in api
    assert "/api/auth/config" in api


def test_health():
    with TestClient(app) as c:
        assert c.get("/health").json() == {"status": "healthy"}


def test_auth_config_is_cognito(monkeypatch):
    monkeypatch.setenv("LOOM_COGNITO_USER_POOL_ID", "us-east-1_example")
    with TestClient(app) as c:
        body = c.get("/api/auth/config").json()
    assert body["provider_type"] == "cognito"
    assert body["user_pool_id"] == "us-east-1_example"


def test_claude_api_requires_a_token(monkeypatch):
    # Without the local-dev bypass, a request with no bearer token is refused.
    monkeypatch.delenv("LOOM_ALLOW_UNAUTHENTICATED_LOCAL_DEV", raising=False)
    monkeypatch.setattr("app.dependencies.auth._is_loopback_request", lambda request: False)
    with TestClient(app) as c:
        r = c.get("/api/claude/sessions")
    assert r.status_code in (401, 403)
