-- Rollback Binance 1m order book table (decision 52 step S4).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn_book_1m;

COMMIT;
