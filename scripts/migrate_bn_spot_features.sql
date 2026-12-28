-- Binance spot feature columns on bn.market_features_1m and bn.market_features_5m
-- (decision 89 step S3).
--
-- Additive metadata-only ALTER (nullable, no default, safe on compressed chunks).
-- Never touches public.market_features_1m (OKX).
-- NULL contract:
--   - spot_status: VALID | NO_SPOT_PAIR | MISSING | PENDING (or NULL on pre-S3 1m rows)
--   - All numeric spot columns are NULL unless spot_status = 'VALID'.
--   - NO_SPOT_PAIR rows keep all numeric columns NULL (never 0).

BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE bn.market_features_1m
    ADD COLUMN IF NOT EXISTS spot_status TEXT,
    ADD COLUMN IF NOT EXISTS spot_volume_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_taker_buy_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_delta_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_trades BIGINT,
    ADD COLUMN IF NOT EXISTS spot_share DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_premium DOUBLE PRECISION;

ALTER TABLE bn.market_features_5m
    ADD COLUMN IF NOT EXISTS spot_status TEXT,
    ADD COLUMN IF NOT EXISTS spot_volume_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_taker_buy_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_delta_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_trades BIGINT,
    ADD COLUMN IF NOT EXISTS spot_share DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_premium DOUBLE PRECISION;

-- Minute-snapshot tables inherit bn.market_features_1m columns (copy_minutes /
-- migrate_bn_switch.sql LIKE bn.market_features_1m contract).
ALTER TABLE IF EXISTS bn.library_case_minutes
    ADD COLUMN IF NOT EXISTS spot_status TEXT,
    ADD COLUMN IF NOT EXISTS spot_volume_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_taker_buy_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_delta_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_trades BIGINT,
    ADD COLUMN IF NOT EXISTS spot_share DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_premium DOUBLE PRECISION;

ALTER TABLE IF EXISTS bn.library_cycle_minutes
    ADD COLUMN IF NOT EXISTS spot_status TEXT,
    ADD COLUMN IF NOT EXISTS spot_volume_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_taker_buy_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_delta_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_trades BIGINT,
    ADD COLUMN IF NOT EXISTS spot_share DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_premium DOUBLE PRECISION;

ALTER TABLE IF EXISTS bn.library_reference_minutes
    ADD COLUMN IF NOT EXISTS spot_status TEXT,
    ADD COLUMN IF NOT EXISTS spot_volume_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_taker_buy_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_delta_usd DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_trades BIGINT,
    ADD COLUMN IF NOT EXISTS spot_share DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS spot_premium DOUBLE PRECISION;

COMMIT;
