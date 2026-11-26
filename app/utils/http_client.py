"""Shared loop-bound httpx.AsyncClient pool for connectors.

Each connector previously created a brand-new httpx.AsyncClient inside fetch(),
which loaded CA certificates and initialized an SSLContext on the event loop
and forced fresh DNS/TCP/TLS handshakes on every single request. Reusing a
shared client per (event loop, follow_redirects) eliminates that overhead and
enables HTTP keep-alive across searches and refreshes.

When tests monkeypatch ``httpx.AsyncClient``, ``use_http_client`` transparently
delegates to the patched factory so mock transports continue to work unaltered.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator

import httpx

_REAL_ASYNC_CLIENT = httpx.AsyncClient

_clients: dict[tuple[asyncio.AbstractEventLoop, bool], httpx.AsyncClient] = {}
_locks: dict[asyncio.AbstractEventLoop, asyncio.Lock] = {}


def _lock_for(loop: asyncio.AbstractEventLoop) -> asyncio.Lock:
    lock = _locks.get(loop)
    if lock is None:
        # Prune closed loops so long-lived test runners don't accumulate entries.
        for dead in [lp for lp in list(_locks) if lp.is_closed()]:
            _locks.pop(dead, None)
        lock = _locks[loop] = asyncio.Lock()
    return lock


async def _get_shared_client(*, follow_redirects: bool) -> httpx.AsyncClient:
    loop = asyncio.get_running_loop()
    key = (loop, follow_redirects)
    client = _clients.get(key)
    if client is not None and not client.is_closed:
        return client

    async with _lock_for(loop):
        client = _clients.get(key)
        if client is not None and not client.is_closed:
            return client
        # Drop stale entries from closed event loops.
        for dead_key in [k for k in list(_clients) if k[0].is_closed()]:
            _clients.pop(dead_key, None)
        client = _REAL_ASYNC_CLIENT(
            timeout=httpx.Timeout(12.0, connect=4.0, read=8.0),
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=30, keepalive_expiry=60.0),
            follow_redirects=follow_redirects,
        )
        _clients[key] = client
        return client


@asynccontextmanager
async def use_http_client(
    *,
    timeout: float | httpx.Timeout = 15.0,
    follow_redirects: bool = False,
) -> AsyncIterator[httpx.AsyncClient]:
    """Yield either a test-patched AsyncClient or the shared pooled client."""
    if is_http_client_patched():
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=follow_redirects) as patched:
            yield patched
        return

    yield await _get_shared_client(follow_redirects=follow_redirects)


def is_http_client_patched() -> bool:
    return httpx.AsyncClient is not _REAL_ASYNC_CLIENT


async def close_http_clients() -> None:
    """Close all shared HTTP clients on application shutdown."""
    for key in list(_clients):
        client = _clients.pop(key, None)
        if client is not None and not client.is_closed:
            try:
                await client.aclose()
            except Exception:
                pass
    _locks.clear()
