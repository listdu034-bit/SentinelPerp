-- Safe rollback for migrate_bn_top_account_ratio.sql (decision 87 step 2).
-- Preserves any already-collected 'top_account' rows using NOT VALID on the
-- restored 2-metric CHECK constraint.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $bn_top_account_view_rb$
BEGIN
    IF to_regclass('bn.long_short_ratios') IS NOT NULL THEN
        CREATE OR REPLACE VIEW bn.long_short_ratios AS
        SELECT
            time,
            symbol,
            CASE metric
                WHEN 'global_account' THEN 'all_accounts'::text
                WHEN 'top_position' THEN 'top_positions'::text
                ELSE metric
            END AS metric,
            '5m'::text AS period,
            ratio,
            receipt_timestamp
        FROM public.bn_ratios_5m;
    END IF;
END
$bn_top_account_view_rb$;

ALTER TABLE public.bn_ratios_5m
    DROP CONSTRAINT IF EXISTS bn_ratios_5m_metric_check,
    ADD CONSTRAINT bn_ratios_5m_metric_check
        CHECK (metric IN ('global_account', 'top_position')) NOT VALID;

COMMIT;
