-- Nullable metadata only; historical NULL statuses mean not evaluated.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m
    ADD COLUMN IF NOT EXISTS account_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS top_account_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS account_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS top_account_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS account_ls_time TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS top_account_ls_time TIMESTAMPTZ;
COMMIT;
