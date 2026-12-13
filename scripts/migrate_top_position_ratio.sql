BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE long_short_ratios
    DROP CONSTRAINT IF EXISTS long_short_ratios_metric_check,
    ADD CONSTRAINT long_short_ratios_metric_check
        CHECK (metric IN ('all_accounts','top_accounts','top_positions'));

ALTER TABLE market_features_1m
    ADD COLUMN IF NOT EXISTS top_position_ls_ratio DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS top_position_ls_status TEXT,
    ADD COLUMN IF NOT EXISTS top_position_ls_time TIMESTAMPTZ;
COMMIT;
