-- Safe rollback for Binance spot feature columns on bn.market_features_1m and
-- bn.market_features_5m (decision 89 step S3).

BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE IF EXISTS bn.market_features_1m
    DROP COLUMN IF EXISTS spot_status,
    DROP COLUMN IF EXISTS spot_volume_usd,
    DROP COLUMN IF EXISTS spot_taker_buy_usd,
    DROP COLUMN IF EXISTS spot_delta_usd,
    DROP COLUMN IF EXISTS spot_trades,
    DROP COLUMN IF EXISTS spot_share,
    DROP COLUMN IF EXISTS spot_premium;

ALTER TABLE IF EXISTS bn.market_features_5m
    DROP COLUMN IF EXISTS spot_status,
    DROP COLUMN IF EXISTS spot_volume_usd,
    DROP COLUMN IF EXISTS spot_taker_buy_usd,
    DROP COLUMN IF EXISTS spot_delta_usd,
    DROP COLUMN IF EXISTS spot_trades,
    DROP COLUMN IF EXISTS spot_share,
    DROP COLUMN IF EXISTS spot_premium;

ALTER TABLE IF EXISTS bn.library_case_minutes
    DROP COLUMN IF EXISTS spot_status,
    DROP COLUMN IF EXISTS spot_volume_usd,
    DROP COLUMN IF EXISTS spot_taker_buy_usd,
    DROP COLUMN IF EXISTS spot_delta_usd,
    DROP COLUMN IF EXISTS spot_trades,
    DROP COLUMN IF EXISTS spot_share,
    DROP COLUMN IF EXISTS spot_premium;

ALTER TABLE IF EXISTS bn.library_cycle_minutes
    DROP COLUMN IF EXISTS spot_status,
    DROP COLUMN IF EXISTS spot_volume_usd,
    DROP COLUMN IF EXISTS spot_taker_buy_usd,
    DROP COLUMN IF EXISTS spot_delta_usd,
    DROP COLUMN IF EXISTS spot_trades,
    DROP COLUMN IF EXISTS spot_share,
    DROP COLUMN IF EXISTS spot_premium;

ALTER TABLE IF EXISTS bn.library_reference_minutes
    DROP COLUMN IF EXISTS spot_status,
    DROP COLUMN IF EXISTS spot_volume_usd,
    DROP COLUMN IF EXISTS spot_taker_buy_usd,
    DROP COLUMN IF EXISTS spot_delta_usd,
    DROP COLUMN IF EXISTS spot_trades,
    DROP COLUMN IF EXISTS spot_share,
    DROP COLUMN IF EXISTS spot_premium;

COMMIT;
