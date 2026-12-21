-- Binance archive history progress table and nullable archive hourly liquidations (decision 52 step S6).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS bn.history_progress (
    symbol TEXT NOT NULL,
    day DATE NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'error')),
    rows INTEGER DEFAULT 0 CHECK (rows IS NULL OR rows >= 0),
    source_files JSONB DEFAULT '{}'::jsonb,
    error TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, day)
);

CREATE INDEX IF NOT EXISTS idx_bn_history_progress_day_state
    ON bn.history_progress (day DESC, state);

ALTER TABLE bn.feature_hourly
    ALTER COLUMN long_liq_usd DROP NOT NULL,
    ALTER COLUMN short_liq_usd DROP NOT NULL;

COMMIT;
