"""Простой лимит запросов по IP (на процесс gunicorn). Защита от ботов и флуда форм."""
from __future__ import annotations

import threading
import time
from functools import wraps

from flask import abort, has_app_context, request


_lock = threading.Lock()
_hits: dict[str, list[float]] = {}

# Waitress is loopback-only behind local Caddy; only trust forwarded headers from that proxy.
_TRUSTED_PROXY_REMOTES = frozenset({"127.0.0.1", "::1", "::ffff:127.0.0.1"})


def _is_loopback(ip: str | None) -> bool:
    if not ip:
        return False
    value = ip.strip().lower()
    return value in _TRUSTED_PROXY_REMOTES or value.startswith("127.")


def client_ip() -> str:
    """Real client IP behind local Caddy (X-Forwarded-For / X-Real-IP from loopback only)."""
    remote = (request.remote_addr or "").strip() or "unknown"
    # ProxyFix may already have rewritten REMOTE_ADDR to the client.
    if remote != "unknown" and not _is_loopback(remote):
        return remote
    if remote in _TRUSTED_PROXY_REMOTES or _is_loopback(remote):
        xff = (request.headers.get("X-Forwarded-For") or "").strip()
        if xff:
            candidate = xff.split(",")[0].strip()
            if candidate:
                return candidate
        xri = (request.headers.get("X-Real-IP") or "").strip()
        if xri:
            return xri
    return remote


def _prune(now: float, window: float) -> None:
    if len(_hits) < 5000:
        return
    stale = [k for k, ts in _hits.items() if not ts or now - ts[-1] > window]
    for k in stale:
        _hits.pop(k, None)


def check_rate_limit(scope: str, max_requests: int, window_seconds: int) -> bool:
    """True если лимит ещё не исчерпан и запрос учтён."""
    if not has_app_context():
        return True
    now = time.time()
    key = f'{scope}:{client_ip()}'
    with _lock:
        _prune(now, window_seconds)
        bucket = [t for t in _hits.get(key, []) if now - t < window_seconds]
        if len(bucket) >= max_requests:
            return False
        bucket.append(now)
        _hits[key] = bucket
    return True


def rate_limit(scope: str, max_requests: int, window_seconds: int):
    """Декоратор: не более max_requests за window_seconds с одного IP."""

    def decorator(view):
        @wraps(view)
        def wrapped(*args, **kwargs):
            if not check_rate_limit(scope, max_requests, window_seconds):
                abort(429)
            return view(*args, **kwargs)

        return wrapped

    return decorator