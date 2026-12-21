-- Rollback Binance raw stream tables and collector state (decision 52 step S2).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn_kline_1m;
DROP TABLE IF EXISTS bn_mark_1m;
DROP TABLE IF EXISTS bn_liquidations;
DROP TABLE IF EXISTS bn_funding;
DROP TABLE IF EXISTS bn_collector_state;

COMMIT;
