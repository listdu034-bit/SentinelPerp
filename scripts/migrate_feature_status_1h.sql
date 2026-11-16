-- Status-aware float8 partials; ZERO/NONE_OBSERVED count but contribute no value.
-- No raw writes, initial materialization, retention, or changes to older aggregates.
-- [H,H+1h) becomes eligible at H+2h: its last minute has then passed the
-- 60-minute repair window. Normally each hour materializes after routine revisions.
-- The API reads the pinned 2.17.2 internal watermark and explicitly falls back
-- to bounded raw ranges; never use the cagg real-time branch.
-- Keep TimescaleDB's default group index; add no speculative range index.
CREATE MATERIALIZED VIEW IF NOT EXISTS market_features_status_1h
WITH (timescaledb.continuous, timescaledb.materialized_only = true) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS bucket, symbol,
    count(*) AS present_minutes,
    bool_and(is_final IS TRUE) AS all_final,
    count(*) FILTER (WHERE trade_status = 'ZERO' OR (trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)) AS trade_valid_minutes,
    sum(delta_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS delta_usd,
    sum(volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS volume_usd,
    sum(buy_volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS buy_volume_usd,
    sum(sell_volume_usd) FILTER (WHERE trade_status = 'VALID' AND abs(delta_usd) < 'Infinity'::float8 AND abs(volume_usd) < 'Infinity'::float8 AND abs(buy_volume_usd) < 'Infinity'::float8 AND abs(sell_volume_usd) < 'Infinity'::float8)::float8 AS sell_volume_usd,
    count(*) FILTER (WHERE liq_status = 'NONE_OBSERVED' OR (liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)) AS liq_valid_minutes,
    sum(long_liq_usd) FILTER (WHERE liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)::float8 AS long_liq_usd,
    sum(short_liq_usd) FILTER (WHERE liq_status = 'OBSERVED' AND abs(long_liq_usd) < 'Infinity'::float8 AND abs(short_liq_usd) < 'Infinity'::float8)::float8 AS short_liq_usd
FROM market_features_1m
GROUP BY time_bucket(INTERVAL '1 hour', time), symbol
WITH NO DATA;
SELECT add_continuous_aggregate_policy('market_features_status_1h',
    start_offset => INTERVAL '4 days', end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '5 minutes', if_not_exists => TRUE);
