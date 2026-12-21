-- Rollback Binance open interest and 5m ratios tables (decision 52 step S3).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn_open_interest;
DROP TABLE IF EXISTS bn_ratios_5m;

COMMIT;
