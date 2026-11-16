-- Stop callers of the new long-window cross-section before rollback.
DO $rollback$
BEGIN
    IF to_regclass('market_features_status_1h') IS NOT NULL THEN
        PERFORM remove_continuous_aggregate_policy(
            'market_features_status_1h', if_exists => TRUE);
    END IF;
END
$rollback$;
DROP MATERIALIZED VIEW IF EXISTS market_features_status_1h;
