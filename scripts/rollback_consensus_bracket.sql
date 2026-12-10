BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_consensus_signals_trade_pending;

ALTER TABLE consensus_signals
    DROP COLUMN IF EXISTS trade_at,
    DROP COLUMN IF EXISTS trade_ret,
    DROP COLUMN IF EXISTS trade_kind;

COMMIT;
