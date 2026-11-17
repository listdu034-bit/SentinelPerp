"""Public response types; numeric market values serialize as JSON numbers."""

import json
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, field_validator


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
    rows: int
    expected_rows: int | None
    provisional: int
    non_valid: dict[str, int]


class PipelineCollector(BaseModel):
    heartbeat_age_seconds: float | None = None
    instruments: int | None = None
    streams: dict[str, float | None] | None = None
    write: dict[str, int | float | bool | None] | None = None
    loop: dict[str, float | None] | None = None
    book_rest: dict[str, int | float | None] | None = None
    mark_index: dict[str, int | float | None] | None = None
    long_short: dict[str, int | float | None] | None = None
    completeness: dict[str, int | float | None] | None = None


class PipelineStatusResponse(BaseModel):
    time: datetime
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
    degraded: bool = False
