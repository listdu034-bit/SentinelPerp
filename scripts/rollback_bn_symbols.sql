-- Rollback Binance symbol catalog and tier change history (decision 52 step S1).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn_symbol_tier_changes;
DROP TABLE IF EXISTS bn_symbols;

COMMIT;
