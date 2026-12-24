"""Shared fixtures, and the suite's isolation boundary against local state.

Tests that don't care about auth semantics rely on the local-dev bypass in
app.dependencies.auth being active. That bypass requires an explicit opt-in
(LOOM_ALLOW_UNAUTHENTICATED_LOCAL_DEV) plus a loopback client, and
``_default_auth_bypass`` supplies both. Tests that exercise the bypass
mechanics directly override that fixture with a no-op.
"""
import ipaddress
import socket

import pytest


@pytest.fixture(autouse=True)
def _default_auth_bypass(monkeypatch):
    monkeypatch.setenv("LOOM_ALLOW_UNAUTHENTICATED_LOCAL_DEV", "true")
    monkeypatch.setattr("app.dependencies.auth._is_loopback_request", lambda request: True)
    yield


@pytest.fixture(autouse=True)
def _no_outbound_network(monkeypatch):
    """Deny outbound network, so a new test can't silently add egress.

    Resolving a numeric literal is still allowed: the SSRF tests check their
    guard by handing it addresses like 169.254.169.254 or 127.0.0.1, and
    getaddrinfo parses those without touching DNS. Only hostname lookups and
    connection attempts — the operations that actually leave the machine — are
    refused.

    socket.socket itself is deliberately left alone. asyncio's selector event
    loop builds its self-pipe with socketpair(), so denying it breaks every
    TestClient request instead of catching real egress.
    """
    real_getaddrinfo = socket.getaddrinfo

    def guarded_getaddrinfo(host, *args, **kwargs):
        try:
            ipaddress.ip_address(host)
        except ValueError:
            raise RuntimeError(
                f"Test attempted to resolve hostname {host!r}. The suite is "
                "offline by design — mock the call or stub socket.getaddrinfo."
            ) from None
        return real_getaddrinfo(host, *args, **kwargs)

    def denied_connection(address, *args, **kwargs):
        raise RuntimeError(
            f"Test attempted to open a connection to {address!r}. The suite is "
            "offline by design — mock the client instead."
        )

    monkeypatch.setattr(socket, "getaddrinfo", guarded_getaddrinfo)
    monkeypatch.setattr(socket, "create_connection", denied_connection)
    yield
