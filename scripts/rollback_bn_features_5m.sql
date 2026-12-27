-- Rollback bn.market_features_5m hypertable (decision 87 step 3).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn.market_features_5m;

COMMIT;
