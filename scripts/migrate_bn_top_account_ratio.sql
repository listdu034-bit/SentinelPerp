-- Add 'top_account' (topLongShortAccountRatio) to public.bn_ratios_5m CHECK
-- and map it to 'top_accounts' in bn.long_short_ratios view (decision 87 step 2).
-- Additive; existing rows are untouched.

BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE public.bn_ratios_5m
    DROP CONSTRAINT IF EXISTS bn_ratios_5m_metric_check,
    ADD CONSTRAINT bn_ratios_5m_metric_check
        CHECK (metric IN ('global_account', 'top_position', 'top_account'));

DO $bn_top_account_view$
BEGIN
    IF to_regclass('bn.long_short_ratios') IS NOT NULL THEN
        CREATE OR REPLACE VIEW bn.long_short_ratios AS
        SELECT
            time,
            symbol,
            CASE metric
                WHEN 'global_account' THEN 'all_accounts'::text
                WHEN 'top_position' THEN 'top_positions'::text
                WHEN 'top_account' THEN 'top_accounts'::text
                ELSE metric
            END AS metric,
            '5m'::text AS period,
            ratio,
            receipt_timestamp
        FROM public.bn_ratios_5m;
    END IF;
END
$bn_top_account_view$;

COMMIT;
