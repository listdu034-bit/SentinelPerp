"""Public response types; numeric market values serialize as JSON numbers."""

import json
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class EventResponse(BaseModel):
    time: datetime
    symbol: str
    exchange: str = "OKX"


class TradeResponse(EventResponse):
    trade_id: str
    trade_count: int
    price: float
    quantity: float
    side: Literal["buy", "sell"]
    receipt_timestamp: datetime


class CandleResponse(EventResponse):
    interval: str
    open: float
    high: float
    low: float
    close: float
    volume: float


class FundingRateResponse(EventResponse):
    funding_rate: float
    next_funding_time: datetime | None = None


class OpenInterestResponse(EventResponse):
    open_interest: float


class LiquidationResponse(EventResponse):
    liquidation_id: str
    side: Literal["buy", "sell"]
    price: float
    quantity: float


class QualityLogResponse(EventResponse):
    event_id: UUID
    data_type: str
    issue_type: str
    severity: Literal["warning", "error"]
    details: dict[str, Any]

    @field_validator("details", mode="before")
    @classmethod
    def decode_details(cls, value):
        return json.loads(value) if isinstance(value, str) else value


class InstrumentResponse(EventResponse):
    """Active instrument catalog; time is catalog refresh time."""


class SystemStatusResponse(BaseModel):
    time: datetime
    collection: dict[str, dict[str, Any]]
    redis: dict[str, Any]
    database: dict[str, Any]
    quality_score: float | None
    quality_window: str = "24h"
    collector: dict[str, Any] = {}


class MarkIndexPriceResponse(EventResponse):
    mark_price: float
    index_price: float | None
    mark_timestamp: datetime
    index_timestamp: datetime | None
    receipt_timestamp: datetime


class PipelineWindow(BaseModel):
    start: datetime
    end: datetime
    minutes: int = 60


class PipelineMinute(BaseModel):
    time: datetime
    rows: int
    non_valid: dict[str, int]


class PipelineHour(BaseModel):
    hour: datetime
    rows: int | None = None
    expected_rows: int | None
    provisional: int | None = None
    non_valid: dict[str, int] | None = None


class BookProcessLoop(BaseModel):
    process_cpu_percent: float | None = None
    lag_p95_seconds: float | None = None
    lag_max_seconds: float | None = None


class BookProcess(BaseModel):
    mode: Literal["inline", "separate"]
    heartbeat_age_seconds: float | None = None
    owner: bool | None = None
    symbols_state: Literal["ok", "waiting_symbols", "symbols_stale"] | None = None
    loop: BookProcessLoop | None = None


class TradeShardStatus(BaseModel):
    shard_index: int
    event_loop: Literal["asyncio", "uvloop"] | None = None
    heartbeat_age_seconds: float | None = None
    stale: bool
    owner: bool | None = None
    symbols_state: str | None = None
    symbols_count: int | None = None
    loop: BookProcessLoop | None = None
    write: dict[str, int | bool | None] | None = None
    below_max_inserted: int | None = None
    last_trade: float | None = None


class PipelineCollector(BaseModel):
    trade_ingest_mode: Literal["legacy", "batch"] | None = None
    trade_process: Literal["inline", "separate"] | None = None
    trade_shards: list[TradeShardStatus] | None = None
    collection_modes: dict | None = None
    event_loop: Literal["asyncio", "uvloop"] | None = None
    heartbeat_age_seconds: float | None = None
    instruments: int | None = None
    streams: dict[str, float | None] | None = None
    write: dict[str, int | float | bool | None] | None = None
    loop: dict[str, float | None] | None = None
    book_rest: dict[str, int | float | None] | None = None
    book_process: BookProcess | None = None
    mark_index: dict[str, int | float | None] | None = None
    long_short: dict[str, int | float | None] | None = None
    completeness: dict[str, int | float | None] | None = None
    liquidation_ws_replays: dict[str, int] | None = None
    feed_connections: list[dict] | None = None
    datasets: dict[str, dict[str, Any]] | None = None
    features: dict[str, Any] | None = None
    last_error: str | None = None
    last_error_at: str | None = None


class ApiSlowRequest(BaseModel):
    method: str
    path: str
    status: int
    duration_seconds: float
    query: str = ""
    pool_size: int | None = None
    pool_idle: int | None = None


class ApiStatus(BaseModel):
    """In-process API counters. Not cached; filled on each status read."""

    requests_total: int = 0
    slow_total: int = 0
    slow_requests: list[ApiSlowRequest] = Field(default_factory=list)
    ws_closed: dict[str, int] = Field(default_factory=dict)
    ws_reconnecting_sent: int = 0


class PipelineStatusResponse(BaseModel):
    time: datetime
    venue: Literal["okx", "binance"] = "okx"
    expected_symbols: int | None = None
    latest_minute: datetime | None = None
    latest_final_minute: datetime | None = None
    provisional_rows: int | None = None
    window: PipelineWindow | None = None
    window_rows: int | None = None
    window_final_rows: int | None = None
    quality_avg: float | None = None
    sources: dict[str, dict[str, int]] | None = None
    minutes: list[PipelineMinute] | None = None
    hours: list[PipelineHour] | None = None
    collector: PipelineCollector | None = None
    api: ApiStatus = Field(default_factory=ApiStatus)
    degraded: bool = False


class RecentFeatureQueue(BaseModel):
    symbols: int
    minutes: int
    oldest_minute: datetime | None


class FeatureQueue(BaseModel):
    symbols: int
    minutes: int
    oldest_minute: datetime | None
    oldest_pending_since: datetime | None
    recent: RecentFeatureQueue | None = None


class BasisQueue(BaseModel):
    rows: int
    oldest: datetime | None


class CVDQueue(BaseModel):
    rows: int
    oldest_day: datetime | None


class LiquidationQueue(BaseModel):
    rows: int
    oldest_pending_since: datetime | None


class RecomputeQueue(BaseModel):
    feature: FeatureQueue
    basis: BasisQueue
    cvd: CVDQueue
    liquidation: LiquidationQueue = Field(
        default_factory=lambda: LiquidationQueue(rows=0, oldest_pending_since=None)
    )


class IntegritySourceGaps(BaseModel):
    count: int = 0
    examples: list[dict[str, str]] = Field(default_factory=list)


class IntegrityRun(BaseModel):
    time: datetime
    finished: datetime
    failures: dict[str, dict[str, Any]]
    errors: dict[str, str]
    durations_ms: dict[str, float]
    checks: list[str]
    queue: RecomputeQueue | None
    recompute_minute: datetime | None = None
    recompute_rows: int | None = None
    source_gaps: IntegritySourceGaps | None = None


class IntegrityHistory(BaseModel):
    runs: list[IntegrityRun] | None = None
    latest: IntegrityRun | None = None


class QualityEventGroup(BaseModel):
    data_type: str
    issue_type: str
    kind: Literal["silence", "late"] | None
    severity: str
    count: int
    suppressed: int
    symbols: int
    last_time: datetime
    hours: list[int]


class QualityEvents(BaseModel):
    start: datetime
    end: datetime
    groups: list[QualityEventGroup]


class QualityOverview(BaseModel):
    trade_not_collected: int | None = None
    time: datetime
    integrity: IntegrityHistory = Field(default_factory=IntegrityHistory)
    queue: RecomputeQueue | None = None
    events: QualityEvents | None = None
    degraded: bool = False
