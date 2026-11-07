-- Nullable additions only: old rows mean not evaluated; no data rewrite/backfill.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m
    ADD COLUMN IF NOT EXISTS trade_status TEXT,
    ADD COLUMN IF NOT EXISTS book_status TEXT,
    ADD COLUMN IF NOT EXISTS oi_status TEXT,
    ADD COLUMN IF NOT EXISTS funding_status TEXT,
    ADD COLUMN IF NOT EXISTS liq_status TEXT,
    ADD COLUMN IF NOT EXISTS oi_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS funding_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS book_time TIMESTAMPTZ;
COMMIT;
