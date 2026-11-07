-- Stop API and feature writers first, then drop only these six derived columns.
-- Keep long_short_ratios observations and existing metrics/aggregates.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m
    DROP COLUMN IF EXISTS account_ls_ratio,
    DROP COLUMN IF EXISTS top_account_ls_ratio,
    DROP COLUMN IF EXISTS account_ls_status,
    DROP COLUMN IF EXISTS top_account_ls_status,
    DROP COLUMN IF EXISTS account_ls_time,
    DROP COLUMN IF EXISTS top_account_ls_time;
COMMIT;
