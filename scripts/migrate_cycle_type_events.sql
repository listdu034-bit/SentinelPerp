-- Live cycle rise/top types (2026-12-16, decision 24): paper event log & outcomes.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS cycle_type_events (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    cycle_id BIGINT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('rise', 'top')),
    type TEXT NOT NULL CHECK (type IN (
        's1_slow', 's2_rocket', 's3_retail_long', 's4_build',
        't1_blowoff', 't2_post_short', 't3_platform', 't4_long_crowd'
    )),
    first_at TIMESTAMPTZ NOT NULL,
    price_at DOUBLE PRECISION NOT NULL,
    ref_high DOUBLE PRECISION NOT NULL,
    ref_high_at TIMESTAMPTZ NOT NULL,
    entry_bar_time TIMESTAMPTZ NOT NULL,
    metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
    cleared_at TIMESTAMPTZ,
    clear_reason TEXT CHECK (clear_reason IN ('new_high', 'broke', 'cycle_end')),
    entry_price DOUBLE PRECISION,
    ret_24h DOUBLE PRECISION,
    ret_72h DOUBLE PRECISION,
    max_drop_24h DOUBLE PRECISION,
    max_drop_72h DOUBLE PRECISION,
    new_high_72h BOOLEAN,
    censored BOOLEAN NOT NULL DEFAULT FALSE,
    filled_at TIMESTAMPTZ,
    UNIQUE (cycle_id, kind, type, ref_high_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_cycle_type_events_rise_uniq
    ON cycle_type_events (cycle_id, type)
    WHERE kind = 'rise';
CREATE INDEX IF NOT EXISTS idx_cycle_type_events_active
    ON cycle_type_events (symbol, kind)
    WHERE cleared_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_cycle_type_events_unfilled
    ON cycle_type_events (entry_bar_time, id)
    WHERE filled_at IS NULL;

COMMIT;
