-- Retire unused, status-blind feature aggregates only. No CASCADE.
-- Drain policy jobs before taking DROP's relation locks to avoid lock inversion.
BEGIN;
SET LOCAL lock_timeout = '2s';
DO $retire_policies$
DECLARE
    target_view TEXT;
BEGIN
    FOREACH target_view IN ARRAY ARRAY[
        'market_features_5m', 'market_features_1h', 'market_features_1d'
    ] LOOP
        IF EXISTS (
            SELECT 1 FROM timescaledb_information.continuous_aggregates ca
            WHERE ca.view_schema = 'public' AND ca.view_name = target_view
        ) THEN
            PERFORM remove_continuous_aggregate_policy(
                format('public.%I', target_view)::regclass, if_exists => TRUE);
        END IF;
    END LOOP;
END
$retire_policies$;
COMMIT;

-- Keep this a separate transaction: policy job locks are already released.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP MATERIALIZED VIEW IF EXISTS market_features_5m, market_features_1h, market_features_1d;
COMMIT;
