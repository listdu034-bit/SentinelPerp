"""L4 minute feature contract. Missing observations remain null."""

from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

Score = Annotated[float, Field(ge=0, le=1)]


class MarketFeature1Min(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False, extra="forbid")

    time: AwareDatetime
    symbol: str = Field(pattern=r"^[A-Z0-9]+-USDT-SWAP$")
    price_open: float | None = None
    price_high: float | None = None
    price_low: float | None = None
    price_close: float | None = None
    volume: float | None = None
    volume_usd: float | None = None
    price_change_pct: float | None = None
    volatility: float | None = None
    amplitude_pct: float | None = None
    buy_volume_usd: float | None = None
    sell_volume_usd: float | None = None
    delta_usd: float | None = None
    cvd: float | None = None
    cvd_status: Literal["NOT_COLLECTED", "INCOMPLETE_DAY"] | None = None
    trade_count: int | None = None
    buy_sell_ratio: float | None = None
    avg_trade_size_usd: float | None = None
    oi: float | None = None
    oi_usd: float | None = None
    oi_delta: float | None = None
    oi_change_pct: float | None = None
    oi_volume_ratio: float | None = None
    funding_rate: float | None = None
    funding_trend: float | None = None
    bid_depth_10: float | None = None
    ask_depth_10: float | None = None
    obi: Annotated[float | None, Field(ge=-1, le=1)] = None
    spread_bps: float | None = None
    bid_depth_10bps_usd: Annotated[float | None, Field(ge=0)] = None
    ask_depth_10bps_usd: Annotated[float | None, Field(ge=0)] = None
    obi_10bps: Annotated[float | None, Field(ge=-1, le=1)] = None
    obi_10bps_status: (
        Literal[
            "MISSING",
            "STALE",
            "NO_BAND",
            "INVALID",
            "UNCOVERED",
            "ZERO",
            "VALID",
            "NOT_COLLECTED",
        ]
        | None
    ) = None
    long_liq_usd: float | None = None
    short_liq_usd: float | None = None
    liq_count: int | None = None
    liq_imbalance: Annotated[float | None, Field(ge=-1, le=1)] = None
    liquidation_intensity: float | None = None
    liquidation_long_short_ratio: float | None = None
    # NULL means this historical row has not been evaluated under these rules.
    trade_status: (
        Literal[
            "VALID", "ZERO", "PARTIAL", "MISSING", "INVALID", "UNKNOWN", "NOT_COLLECTED"
        ]
        | None
    ) = None
    book_status: Literal["VALID", "STALE", "MISSING", "NOT_COLLECTED"] | None = None
    oi_status: Literal["VALID", "STALE", "MISSING", "NOT_COLLECTED"] | None = None
    funding_status: Literal["VALID", "STALE", "MISSING", "NOT_COLLECTED"] | None = None
    liq_status: Literal["OBSERVED", "NONE_OBSERVED", "NOT_COLLECTED"] | None = None
    oi_time: AwareDatetime | None = None
    funding_time: AwareDatetime | None = None
    book_time: AwareDatetime | None = None
    account_ls_ratio: float | None = None
    top_account_ls_ratio: float | None = None
    account_ls_status: Literal["VALID", "STALE", "MISSING", "NOT_COLLECTED"] | None = (
        None
    )
    top_account_ls_status: (
        Literal["VALID", "STALE", "MISSING", "NOT_COLLECTED"] | None
    ) = None
    account_ls_time: AwareDatetime | None = None
    top_account_ls_time: AwareDatetime | None = None
    top_position_ls_ratio: float | None = None
    top_position_ls_status: (
        Literal["VALID", "STALE", "MISSING", "NOT_COLLECTED"] | None
    ) = None
    top_position_ls_time: AwareDatetime | None = None
    mark_close: float | None = None
    index_close: float | None = None
    basis_mark_index_bps: float | None = None
    basis_status: Literal["VALID", "MISSING", "INVALID", "NOT_COLLECTED"] | None = None
    coverage: Score
    quality: Score
    age_seconds: int = Field(ge=0)
    source_flags: int = Field(ge=0)
    is_final: bool = False
    revision_count: int = 0
