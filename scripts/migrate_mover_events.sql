-- Permanent mover cycles. market_features_1m drops after 180 days; these rows stay.
-- library_cases is created by migrate_case_library.sql, which CI runs first.
-- init_db.sql runs before that migration, so it only repeats this DDL when
-- library_cases is already present.
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS mover_engine_state (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    processed_through TIMESTAMPTZ
);

INSERT INTO mover_engine_state (id)
VALUES (TRUE)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS mover_events (
    id BIGSERIAL PRIMARY KEY,
    symbol TEXT NOT NULL,
    opened_at TIMESTAMPTZ NOT NULL,
    last_trigger_at TIMESTAMPTZ NOT NULL,
    max_change_24h DOUBLE PRECISION NOT NULL,
    low_at TIMESTAMPTZ NOT NULL,
    low_price DOUBLE PRECISION NOT NULL,
    peak_at TIMESTAMPTZ NOT NULL,
    peak_price DOUBLE PRECISION NOT NULL,
    trough_at TIMESTAMPTZ,
    trough_price DOUBLE PRECISION,
    back_at TIMESTAMPTZ,
    last_at TIMESTAMPTZ NOT NULL,
    last_price DOUBLE PRECISION NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('rising', 'falling', 'back', 'ended')),
    ended_at TIMESTAMPTZ,
    spark JSONB NOT NULL DEFAULT '[]'::jsonb,
    case_id UUID REFERENCES library_cases(id) ON DELETE SET NULL,
    rule_version TEXT NOT NULL DEFAULT 'chg24>=0.20/merge72h/track7d',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (symbol, opened_at)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_mover_events_one_open
    ON mover_events (symbol)
    WHERE ended_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_mover_events_opened
    ON mover_events (opened_at DESC, id DESC);

COMMIT;
