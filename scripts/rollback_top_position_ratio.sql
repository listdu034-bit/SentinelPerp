BEGIN;
SET LOCAL lock_timeout = '2s';

-- Block concurrent inserts before deleting rows that the restored check forbids.
LOCK TABLE long_short_ratios IN ACCESS EXCLUSIVE MODE;
DELETE FROM long_short_ratios WHERE metric = 'top_positions';
ALTER TABLE long_short_ratios
    DROP CONSTRAINT IF EXISTS long_short_ratios_metric_check,
    ADD CONSTRAINT long_short_ratios_metric_check
        CHECK (metric IN ('all_accounts','top_accounts'));

ALTER TABLE market_features_1m
    DROP COLUMN IF EXISTS top_position_ls_ratio,
    DROP COLUMN IF EXISTS top_position_ls_status,
    DROP COLUMN IF EXISTS top_position_ls_time;
COMMIT;
