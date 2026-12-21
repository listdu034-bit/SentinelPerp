"""Validated environment configuration for the collector."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

VENUE_EXCHANGES: dict[str, str] = {"okx": "OKX", "binance": "BINANCE"}


def venue_exchange(venue: str = "okx") -> str:
    """Return the canonical uppercase exchange name for the active venue."""
    return VENUE_EXCHANGES[venue]


def venue_cache_key(key: str, venue: str = "okx") -> str:
    """Namespace Redis cache keys on non-OKX venues while keeping OKX unchanged."""
    return key if venue == "okx" else f"{venue}:{key}"


class Settings(BaseSettings):
    """All runtime tuning knobs; names map directly to environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    api_cors_origins: list[str] = [
        "http://localhost:3000",
        "http://localhost:5173",  # Vite dev server
        "http://localhost:8080",  # Alternative frontend port
    ]
    # JWT Authentication
    api_auth_username: str = Field("admin", description="API username")
    api_auth_password: SecretStr = Field(SecretStr(""), description="API password")
    api_jwt_secret: SecretStr = Field(SecretStr(""), description="JWT signing secret")
    api_jwt_ttl_seconds: int = Field(86400, gt=0, description="JWT expiry seconds")
    m2_scheduler_enabled: bool = True
    repair_recent_interval_seconds: float = Field(300, gt=0)
    trade_repair_lookback_hours: float = Field(72, gt=0, lt=168)
    trade_repair_continue_interval_seconds: float = Field(10, gt=0)
    trade_repair_scan_pause_seconds: float = Field(1, gt=0)
    trade_repair_enabled: bool = True
    candle_repair_enabled: bool = True
    mark_index_enabled: bool = True
    candle_backfill_enabled: bool = True
    candle_history_interval_seconds: float = Field(3600, gt=0)
    trade_repair_minutes_per_sweep: int = Field(200, ge=1, le=1000)
    feature_tick_budget_seconds: float = Field(45, gt=0, lt=55)
    feature_invalidation_recent_hours: int = Field(6, gt=0)
    feature_invalidation_chunk_minutes: int = Field(60, ge=15, le=360)
    feature_max_calculations_per_tick: int = Field(1200, ge=1, le=10000)
    feature_cvd_tick_budget_seconds: float = Field(5, gt=0, lt=55)
    feature_cvd_markers_per_tick: int = Field(300, ge=1, le=300)
    feature_startup_batch_size: int = Field(100, ge=1, le=1000)
    integrity_lookback_hours: float = Field(2, gt=0, le=24)
    integrity_trade_gap_band_minutes: int = Field(30, ge=15, le=240)
    integrity_check_timeout_seconds: float = Field(20, gt=0, le=30)
    integrity_invalidation_max_age_seconds: int = Field(900, gt=0)
    depth_change_min_base_usd: float = Field(1000, gt=0, allow_inf_nan=False)
    feature_concurrency: int = Field(4, ge=1, le=32)
    analysis_concurrency: int = Field(2, ge=1, le=16)
    analysis_queue_size: int = Field(100, ge=1, le=1000)
    api_docs_enabled: bool = False
    api_slow_request_seconds: float = Field(2.0, gt=0)
    ai_sync_timeout_seconds: float = Field(60, ge=1, le=60)
    ai_timeout_seconds: float = Field(120, gt=0, le=600)
    ai_settings_dir: str = "/app/settings"
    settings_encryption_key: SecretStr = SecretStr("")
    openai_key_file: str = "data/openai-key.enc"
    openai_api_key: SecretStr = SecretStr("")
    openai_analysis_model: str = "gpt-4o-mini"
    openai_embedding_model: str = "text-embedding-3-small"
    jev_api_key: SecretStr = SecretStr("")
    jev_base_url: str = "https://api.typesafe.ai"
    jev_model: str = "jev-latest"
    log_level: str = "INFO"
    venue: Literal["okx", "binance"] = "okx"
    okx_market_filter: str = "*-USDT-SWAP"
    okx_rest_url: str = "https://www.okx.com"
    binance_rest_url: str = "https://fapi.binance.com"
    binance_ratio_fast_limit: int = Field(350, ge=1)
    binance_ratio_fast_hard_cap: int = Field(400, ge=1)
    binance_per_connection_limit: int = Field(180, ge=1, le=200)
    binance_backfill_rate_limit_ms: int = Field(250, ge=50)
    binance_writer_queue_size: int = Field(10000, ge=100)
    binance_discovery_interval_seconds: float = Field(300.0, gt=0)
    instrument_refresh_seconds: float = Field(300, gt=0)
    instrument_refresh_timeout_seconds: float = Field(60, gt=0)
    redis_url: SecretStr = SecretStr("redis://localhost:6379/0")
    redis_max_connections: int = Field(50, gt=0)
    redis_publish_timeout_seconds: float = Field(2, gt=0)
    redis_dedup_timeout_seconds: float = Field(2, gt=0)
    redis_latest_ttl: int = Field(3600, gt=0)
    redis_quality_ttl: int = Field(86400, gt=0)
    database_url: SecretStr = SecretStr(
        "postgresql://sentinel@localhost:5432/sentinelperp"
    )
    db_pool_min_size: int = Field(2, gt=0)
    db_pool_size: int = Field(20, gt=0)
    db_command_timeout: float = Field(30, gt=0)
    batch_size: int = Field(1000, gt=0, le=10000)
    batch_flush_seconds: float = Field(1, gt=0)
    collector_event_loop: Literal["asyncio", "uvloop"] = "asyncio"
    trade_process: Literal["inline", "separate"] = "inline"
    trade_shards: int = Field(default=2, ge=1, le=8)
    trade_shard_index: int | None = None
    trade_ingest_mode: Literal["legacy", "batch"] = "legacy"
    trade_recent_ids_per_symbol: int = Field(1000, gt=0, le=100000)
    trade_dedup_seed_minutes: int = Field(15, gt=0, le=120)
    trade_dedup_seed_timeout_seconds: float = Field(5, gt=0)
    background_pause_ratio: float = Field(0.5, gt=0, le=1)
    background_resume_ratio: float = Field(0.2, ge=0, lt=1)
    buffer_max_size: int = Field(10000, gt=0)
    write_retry_attempts: int = Field(5, gt=0)
    retry_max_seconds: float = Field(10, gt=0)
    dedup_mode: Literal["memory", "dual"] = "dual"
    dedup_bucket_seconds: int = Field(3600, gt=0)
    dedup_ttl_seconds: int = Field(3600, gt=0)
    trade_max_latency_ms: float = Field(5000, ge=0)
    out_of_order_tolerance_ms: float = Field(2000, ge=0)
    trade_stale_seconds: float = Field(15, gt=0)
    quality_issue_min_interval_seconds: float = Field(60, ge=0)
    liquidation_replay_seconds: float = Field(600, gt=0)
    quality_check_seconds: float = Field(5, gt=0)
    quality_cache_seconds: float = Field(30, gt=0)
    trade_id_gap_detection: bool = True
    mark_index_candles_enabled: bool = True
    long_short_enabled: bool = True
    orderbook_rest_enabled: bool = True
    book_sampler_process: Literal["inline", "separate"] = "inline"
    book_depth_sz: int = Field(400, ge=1, le=400)
    book_full_enabled: bool = True
    book_hedge_enabled: bool = False
    book_hedge_after_seconds: float = Field(1.0, gt=0)
    book_hedge_max_per_sweep: int = Field(30, ge=0)
    book_full_hedge_after_seconds: float = Field(2.5, gt=0)
    orderbook_depth: int = Field(20, gt=0)
    orderbook_live_seconds: float = Field(1, gt=0)
    orderbook_snapshot_seconds: float = Field(60, gt=0)
    feed_timeout_seconds: int = Field(30, gt=0)
    feed_reconnect_seconds: float = Field(5, gt=0)
    feed_stall_tick_seconds: float = Field(1.0, gt=0)
    feed_stall_probe_seconds: float = Field(5.0, gt=0)
    feed_stall_pong_seconds: float = Field(5.0, gt=0)
    feed_stall_action: Literal["log", "reconnect"] = "log"
    feed_handler_slow_seconds: float = Field(1.0, gt=0)
    feed_lag_threshold_seconds: float = Field(5.0, gt=0)
    feed_lag_clear_seconds: float = Field(1.0, gt=0)

    @property
    def is_binance_venue(self) -> bool:
        return self.venue == "binance"

    @property
    def exchange_name(self) -> str:
        return venue_exchange(self.venue)

    def cache_key(self, key: str) -> str:
        return venue_cache_key(key, self.venue)

    def ai_store(self):
        from backend.config.key_store import KeyStore

        return KeyStore(
            self.ai_settings_dir,
            encryption_key=self.settings_encryption_key.get_secret_value(),
            legacy_path=self.openai_key_file,
            legacy_model=self.openai_analysis_model,
        )

    def ai_config(self):
        from backend.config.key_store import AIConfig

        store = self.ai_store()
        if store.disabled_path.exists():
            return None
        config = store.load()
        if config is not None:
            return config
        if store.disabled_path.exists():
            return None
        key = self.openai_api_key
        key = key.get_secret_value() if isinstance(key, SecretStr) else key
        if key:
            return AIConfig(api_key=key, model=self.openai_analysis_model)
        return None

    def jev_store(self):
        from backend.config.jev_key_store import JevKeyStore

        return JevKeyStore(self.ai_store())

    def jev_config(self):
        from backend.config.jev_key_store import JevConfig

        store = self.jev_store()
        if store.disabled_path.exists():
            return None
        config = store.load()
        if config is not None:
            return config
        key = self.jev_api_key
        key = key.get_secret_value() if isinstance(key, SecretStr) else key
        if key:
            return JevConfig(
                api_key=key,
                base_url=self.jev_base_url,
                model=self.jev_model,
            )
        return None

    @model_validator(mode="after")
    def validate_auth(self) -> "Settings":
        password = self.api_auth_password.get_secret_value()
        secret = self.api_jwt_secret.get_secret_value()
        if password in {
            "changeme",
            "your-secure-password-here",
            "your-long-unique-password",
            "replace-me",
        }:
            raise ValueError("API_AUTH_PASSWORD must not be a placeholder")
        if secret == ("your-independent-random-signing-secret-at-least-32-characters"):
            raise ValueError("API_JWT_SECRET must not be a placeholder")
        if self.api_auth_username and password and len(secret) < 32:
            raise ValueError("API_JWT_SECRET must contain at least 32 characters")
        return self

    @model_validator(mode="after")
    def validate_trade_process(self) -> "Settings":
        if self.trade_process == "separate" and self.trade_ingest_mode != "batch":
            raise ValueError("TRADE_PROCESS=separate requires TRADE_INGEST_MODE=batch")
        return self

    @model_validator(mode="after")
    def validate_book_sampler_process(self) -> "Settings":
        if self.book_sampler_process == "separate" and not self.orderbook_rest_enabled:
            raise ValueError(
                "BOOK_SAMPLER_PROCESS=separate requires ORDERBOOK_REST_ENABLED=true"
            )
        return self

    @model_validator(mode="after")
    def validate_binance_tiers(self) -> "Settings":
        if self.binance_ratio_fast_hard_cap < self.binance_ratio_fast_limit:
            raise ValueError(
                "binance_ratio_fast_hard_cap must be >= binance_ratio_fast_limit"
            )
        return self

    @model_validator(mode="after")
    def validate_limits(self) -> "Settings":
        """Reject contradictory pool and buffer limits at startup."""
        if self.m2_scheduler_enabled and self.db_pool_size < 3:
            raise ValueError("M2 scheduler requires db_pool_size >= 3")
        if self.db_pool_min_size > self.db_pool_size:
            raise ValueError("db_pool_min_size exceeds db_pool_size")
        if self.background_resume_ratio >= self.background_pause_ratio:
            raise ValueError("background_resume_ratio must be < background_pause_ratio")
        if self.buffer_max_size < self.batch_size:
            raise ValueError("buffer_max_size must be >= batch_size")
        return self

    @model_validator(mode="after")
    def validate_feed_stall(self) -> "Settings":
        """Detect a stall before the library watcher can reconnect."""
        window = self.feed_stall_probe_seconds + self.feed_stall_pong_seconds
        if window >= self.feed_timeout_seconds:
            raise ValueError(
                "feed_stall_probe_seconds + feed_stall_pong_seconds must be "
                "< feed_timeout_seconds"
            )
        return self

    @model_validator(mode="after")
    def validate_feed_lag(self) -> "Settings":
        """The clear level has to sit below the level that opens an episode."""
        if self.feed_lag_clear_seconds >= self.feed_lag_threshold_seconds:
            raise ValueError(
                "feed_lag_clear_seconds must be < feed_lag_threshold_seconds"
            )
        return self


@lru_cache
def get_settings() -> Settings:
    """Load settings once per process."""
    return Settings()
