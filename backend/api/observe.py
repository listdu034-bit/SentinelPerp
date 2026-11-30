"""In-process API counters and the pure-ASGI slow-request log.

BaseHTTPMiddleware is intentionally not used: it buffers response bodies and
breaks streaming responses and WebSocket upgrades.
"""

import time
from collections import deque

import structlog

log = structlog.get_logger(__name__)
SLOW_HISTORY = 20
WS_REASONS = (
    "pong_timeout",
    "client_disconnect",
    "auth_expired",
    "auth_unavailable",
    "producer_error",
    "server_shutdown",
)


class ApiMetrics:
    """Process-local request counters. A restart clears them."""

    def __init__(self):
        self.requests_total = 0
        self.slow_total = 0
        self.slow_requests = deque(maxlen=SLOW_HISTORY)
        self.ws_closed = dict.fromkeys(WS_REASONS, 0)
        self.ws_reconnecting_sent = 0
        self.redis_error_logged_at = float("-inf")

    def record_request(self, entry, slow):
        self.requests_total += 1
        if slow:
            self.slow_total += 1
            self.slow_requests.append(entry)

    def record_ws_closed(self, reason):
        self.ws_closed[reason] = self.ws_closed.get(reason, 0) + 1

    def snapshot(self):
        return {
            "requests_total": self.requests_total,
            "slow_total": self.slow_total,
            "slow_requests": list(self.slow_requests),
            "ws_closed": dict(self.ws_closed),
            "ws_reconnecting_sent": self.ws_reconnecting_sent,
        }

    def reset(self):
        self.__init__()


METRICS = ApiMetrics()


def _threshold(scope):
    try:
        value = scope["app"].state.settings.api_slow_request_seconds
    except (AttributeError, KeyError, TypeError):
        return 2.0
    return value


def _path(scope):
    route = scope.get("route")
    template = getattr(route, "path", None)
    if isinstance(template, str) and template:
        return template
    return scope.get("path") or ""


def _query(scope):
    raw = scope.get("query_string") or b""
    if isinstance(raw, bytes):
        text = raw.decode("latin-1", "replace")
    else:
        text = str(raw)
    return text[:200]


def _pool(scope):
    """asyncpg's size and idle counts are in-memory holder scans."""
    try:
        pool = scope["app"].state.database.pool
        size = pool.get_size()
        idle = pool.get_idle_size()
    except (AttributeError, KeyError, TypeError):
        return None, None
    if isinstance(size, int) and isinstance(idle, int):
        return size, idle
    return None, None


class SlowRequestMiddleware:
    """Time each HTTP request until the last response body chunk."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        # The server invokes the app once request headers have been received.
        # Stop at the final body message so streaming responses stay unbuffered.
        started = time.perf_counter()
        status = None
        finished = None

        async def send_wrapper(message):
            nonlocal status, finished
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)
            if message["type"] == "http.response.body" and not message.get(
                "more_body", False
            ):
                finished = time.perf_counter()

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            end = finished if finished is not None else time.perf_counter()
            duration = end - started
            pool_size, pool_idle = _pool(scope)
            entry = {
                "method": scope.get("method") or "",
                "path": _path(scope),
                "status": status,
                "duration_seconds": duration,
                "query": _query(scope),
                "pool_size": pool_size,
                "pool_idle": pool_idle,
            }
            slow = duration >= _threshold(scope)
            if slow:
                log.info("api_slow_request", **entry)
            if isinstance(status, int):
                METRICS.record_request(entry, slow)
            else:
                METRICS.requests_total += 1
