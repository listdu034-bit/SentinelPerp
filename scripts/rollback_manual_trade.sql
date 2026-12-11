BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS manual_trade_actions;
DROP TABLE IF EXISTS manual_trade_settings;
COMMIT;
