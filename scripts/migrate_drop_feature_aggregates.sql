-- Retire unused, status-blind feature aggregates only. No CASCADE.
-- TimescaleDB removes their materialization hypertables and refresh policies.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP MATERIALIZED VIEW IF EXISTS market_features_5m, market_features_1h, market_features_1d;
COMMIT;
