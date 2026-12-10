BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE consensus_signals
    ADD COLUMN IF NOT EXISTS trade_kind TEXT CHECK (trade_kind IN ('tp', 'sl', 'time')),
    ADD COLUMN IF NOT EXISTS trade_ret DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS trade_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_consensus_signals_trade_pending
    ON consensus_signals (hour)
    WHERE trade_at IS NULL AND episode_start;

COMMIT;
