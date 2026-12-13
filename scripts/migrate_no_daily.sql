BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE feature_hourly ADD COLUMN IF NOT EXISTS top_position_ls_last DOUBLE PRECISION;

CREATE TABLE IF NOT EXISTS top_warning_live (
    symbol TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('unknown', 'none', 'pump', 'half', 'lit')),
    price DOUBLE PRECISION,
    ls DOUBLE PRECISION,
    tp DOUBLE PRECISION,
    low30 DOUBLE PRECISION,
    ls_min DOUBLE PRECISION,
    tp_max DOUBLE PRECISION,
    minute_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    unlit_since TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS top_warning_events (
    symbol TEXT NOT NULL,
    lit_at TIMESTAMPTZ NOT NULL,
    cleared_at TIMESTAMPTZ,
    price DOUBLE PRECISION NOT NULL,
    ls DOUBLE PRECISION NOT NULL,
    tp DOUBLE PRECISION NOT NULL,
    low30 DOUBLE PRECISION NOT NULL,
    ls_min DOUBLE PRECISION NOT NULL,
    tp_max DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (lit_at, symbol)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_top_warning_events_open
    ON top_warning_events (symbol) WHERE cleared_at IS NULL;

COMMIT;
