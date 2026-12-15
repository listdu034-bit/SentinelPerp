BEGIN;
SELECT remove_retention_policy('market_features_1m', if_exists => TRUE);
SELECT add_retention_policy('market_features_1m', INTERVAL '180 days');
COMMIT;
