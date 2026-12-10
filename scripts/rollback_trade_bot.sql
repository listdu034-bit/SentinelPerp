BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS trade_bot_trades;
DROP TABLE IF EXISTS trade_bot_settings;

COMMIT;
