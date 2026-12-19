"""Structured JSON logging with async-safe context binding and log-noise controls."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from time import monotonic
from typing import Any

import structlog

QUIET_APSCHEDULER_LOGGERS: tuple[str, ...] = (
    "apscheduler",
    "apscheduler.scheduler",
    "apscheduler.executors.default",
)

COLLECTOR_STATUS_LOG_INTERVAL_SECONDS = 60.0

_LIVE_AUTO_BOT_PATH_RE = re.compile(r"^/api/exchanges/[^/]+/bot/live-auto$")
_ACCESS_MSG_RE = re.compile(r'"([A-Z]+)\s+(\S+)\s+HTTP/[^"]+"\s+(\d{3})\b')

_STATUS_TOP_KEYS: tuple[str, ...] = (
    "owner",
    "owner_holder",
    "symbols_state",
    "symbols_count",
    "instruments",
    "open_connections",
    "connections",
    "feed_episodes_written",
    "feed_episode_write_failures",
    "feed_episodes_dropped",
    "trade_publish_dropped",
    "trade_publish_failures",
)
_STATUS_NESTED_KEYS: tuple[str, ...] = (
    "feed_connections",
    "write_backpressure",
    "book_rest",
    "discovery",
    "long_short",
    "mark_index_candles",
    "trade_dedup",
)
_MEANINGFUL_KEY_TOKENS: tuple[str, ...] = (
    "state",
    "status",
    "error",
    "fail",
    "drop",
    "reconnect",
    "stall",
    "pause",
    "timeout",
    "open",
    "connected",
    "owner",
    "degraded",
    "expired",
)
_VOLATILE_KEY_TOKENS: tuple[str, ...] = (
    "time",
    "_at",
    "seconds",
    "latency",
    "lag",
    "last_",
)


def is_polling_access_path(raw_path: str) -> bool:
    """Return True if raw_path (with optional query string) is a noisy polling path."""
    path = raw_path.split("?", 1)[0]
    if path in ("/api/desk", "/api/v1/market", "/health"):
        return True
    if path.startswith(("/api/desk/live/", "/api/desk/chart/", "/api/picks/")):
        return True
    if path == "/api/status" or path.startswith("/api/status/"):
        return True
    if path == "/api/v1/status" or path.startswith("/api/v1/status/"):
        return True
    return bool(_LIVE_AUTO_BOT_PATH_RE.match(path))


def _extract_access_fields(record: logging.LogRecord) -> tuple[str, str, int] | None:
    args = record.args
    if isinstance(args, tuple) and len(args) >= 5:
        method = args[1]
        raw_path = args[2]
        status = args[4]
        if isinstance(method, str) and isinstance(raw_path, str):
            try:
                return method.upper(), raw_path, int(status)
            except (TypeError, ValueError):
                return None
    msg = record.getMessage()
    match = _ACCESS_MSG_RE.search(msg)
    if not match:
        return None
    return match.group(1).upper(), match.group(2), int(match.group(3))


class PollingAccessLogFilter(logging.Filter):
    """Drop routine 2xx/304 GET polling lines from uvicorn.access; keep errors."""

    def filter(self, record: logging.LogRecord) -> bool:
        parsed = _extract_access_fields(record)
        if parsed is None:
            return True
        method, raw_path, status = parsed
        if method != "GET":
            return True
        if not (200 <= status < 300 or status == 304):
            return True
        return not is_polling_access_path(raw_path)


def _freeze_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        items: list[tuple[str, Any]] = []
        for k in sorted(value):
            kl = str(k).lower()
            if any(tok in kl for tok in _VOLATILE_KEY_TOKENS):
                continue
            if any(tok in kl for tok in _MEANINGFUL_KEY_TOKENS):
                items.append((str(k), _freeze_value(value[k])))
        return tuple(items)
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_value(v) for v in value)
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def extract_status_signature(status: Mapping[str, Any]) -> tuple[Any, ...]:
    """Extract state/error/reconnect fields whose change triggers immediate logging."""
    sig: list[tuple[str, Any]] = []
    for key in _STATUS_TOP_KEYS:
        if key in status:
            sig.append((key, status[key]))
    for key in _STATUS_NESTED_KEYS:
        if key in status:
            sig.append((key, _freeze_value(status[key])))
    return tuple(sig)


class StatusLogThrottle:
    """Log collector status dicts at most every interval_seconds, or on state change."""

    def __init__(
        self, interval_seconds: float = COLLECTOR_STATUS_LOG_INTERVAL_SECONDS
    ) -> None:
        self.interval_seconds = interval_seconds
        self._last_logged_at: float | None = None
        self._last_signature: tuple[Any, ...] | None = None

    def should_log(
        self, status: Mapping[str, Any], *, now: float | None = None
    ) -> bool:
        ts = monotonic() if now is None else now
        sig = extract_status_signature(status)
        if (
            self._last_logged_at is None
            or sig != self._last_signature
            or (ts - self._last_logged_at) >= self.interval_seconds
        ):
            self._last_logged_at = ts
            self._last_signature = sig
            return True
        return False


def configure_logging(level: str = "INFO") -> None:
    """Configure standard logging and UTC ISO timestamps on stdout."""
    logging.basicConfig(level=level.upper(), format="%(message)s", force=True)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )


def configure_api_logging(level: str = "INFO") -> None:
    """Configure API logging: quiet APScheduler INFO chatter & GET polling access."""
    configure_logging(level)
    for name in QUIET_APSCHEDULER_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
    access_logger = logging.getLogger("uvicorn.access")
    if not any(isinstance(f, PollingAccessLogFilter) for f in access_logger.filters):
        access_logger.addFilter(PollingAccessLogFilter())
