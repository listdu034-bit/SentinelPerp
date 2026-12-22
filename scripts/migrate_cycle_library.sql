BEGIN;
CREATE TABLE IF NOT EXISTS library_cycles (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    symbol TEXT NOT NULL,
    direction TEXT NOT NULL CHECK (direction IN ('up', 'down')),
    kind TEXT NOT NULL CHECK (kind IN ('fast', 'multi')),
    status TEXT NOT NULL CHECK (status IN ('open', 'closed')),
    start_at TIMESTAMPTZ NOT NULL,
    start_price DOUBLE PRECISION,
    trigger_at TIMESTAMPTZ NOT NULL,
    extreme_at TIMESTAMPTZ NOT NULL,
    extreme_price DOUBLE PRECISION,
    end_at TIMESTAMPTZ,
    end_reason TEXT CHECK (end_reason IN ('retrace', 'stale')),
    base30 DOUBLE PRECISION,
    move_pct DOUBLE PRECISION,
    sources TEXT[] NOT NULL CHECK (sources <@ ARRAY['detector', 'legacy']::text[]),
    legacy_case_ids BIGINT[] NOT NULL DEFAULT '{}',
    linked_cycle_id BIGINT REFERENCES library_cycles(id) ON DELETE SET NULL,
    profile JSONB,
    minutes_missing BOOLEAN NOT NULL DEFAULT TRUE,
    evaluated_at TIMESTAMPTZ,
    copied_through TIMESTAMPTZ,
    snapshot_through TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((status = 'closed') = (end_at IS NOT NULL))
);

CREATE UNIQUE INDEX IF NOT EXISTS library_cycles_one_open
    ON library_cycles (symbol, direction) WHERE status = 'open';
CREATE UNIQUE INDEX IF NOT EXISTS library_cycles_detector_trigger
    ON library_cycles (symbol, direction, trigger_at) WHERE 'detector' = ANY(sources);
CREATE INDEX IF NOT EXISTS library_cycles_recent
    ON library_cycles (trigger_at DESC, id DESC);

-- Old case IDs are UUIDs. Keep a stable bigint reference and the original UUID.
CREATE TABLE IF NOT EXISTS library_cycle_legacy_cases (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    case_id UUID NOT NULL UNIQUE,
    cycle_id BIGINT NOT NULL REFERENCES library_cycles(id) ON DELETE CASCADE
);

DO $$
BEGIN
    IF to_regclass('market_features_1m') IS NOT NULL THEN
        CREATE TABLE IF NOT EXISTS library_cycle_minutes (
            LIKE market_features_1m,
            cycle_id BIGINT NOT NULL REFERENCES library_cycles(id) ON DELETE CASCADE,
            PRIMARY KEY (cycle_id, symbol, time),
            CHECK (symbol NOT IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP'))
        );
        CREATE TABLE IF NOT EXISTS library_reference_minutes (
            LIKE market_features_1m,
            PRIMARY KEY (symbol, time),
            CHECK (symbol IN ('BTC-USDT-SWAP', 'ETH-USDT-SWAP'))
        );
    END IF;
END $$;
COMMIT;
