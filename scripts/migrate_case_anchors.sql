-- Causal case-anchor library and similarity shadow journal (decision 38, step 3).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS case_anchors (
    id BIGSERIAL PRIMARY KEY,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    symbol TEXT NOT NULL,
    cycle_id BIGINT NOT NULL,
    anchor_kind TEXT NOT NULL CHECK (
        (side = 'long' AND anchor_kind IN (
            'chk0', 'chk6', 'chk12', 'chk24', 'chk36', 'chk48'
        ))
        OR (side = 'short' AND anchor_kind = 'drop95')
    ),
    anchor_hour TIMESTAMPTZ NOT NULL,
    ref_high DOUBLE PRECISION,
    ref_high_at TIMESTAMPTZ,
    features JSONB NOT NULL DEFAULT '{}'::jsonb,
    entry_price DOUBLE PRECISION,
    label_net DOUBLE PRECISION,
    label_alt DOUBLE PRECISION,
    label_excess DOUBLE PRECISION,
    label_reason TEXT,
    label_basis TEXT CHECK (label_basis IN ('hourly_backfill', '1m_live')),
    matured_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_case_anchors_long_uniq
    ON case_anchors (cycle_id, anchor_kind)
    WHERE side = 'long';

CREATE UNIQUE INDEX IF NOT EXISTS idx_case_anchors_short_uniq
    ON case_anchors (cycle_id, ref_high_at)
    WHERE side = 'short';

CREATE INDEX IF NOT EXISTS idx_case_anchors_side_matured
    ON case_anchors (side, matured_at)
    WHERE matured_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_case_anchors_unlabeled
    ON case_anchors (anchor_hour, id)
    WHERE matured_at IS NULL AND label_reason IS NULL;

CREATE INDEX IF NOT EXISTS idx_case_anchors_cycle_id
    ON case_anchors (cycle_id);

CREATE TABLE IF NOT EXISTS case_signals (
    id BIGSERIAL PRIMARY KEY,
    scored_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    query_hour TIMESTAMPTZ NOT NULL,
    side TEXT NOT NULL CHECK (side IN ('long', 'short')),
    symbol TEXT NOT NULL,
    cycle_id BIGINT,
    query_kind TEXT NOT NULL CHECK (
        query_kind IN ('anchor', 't4_candidate', 'long_candidate')
    ),
    ref TEXT NOT NULL,
    k INTEGER NOT NULL,
    pool_cycles INTEGER NOT NULL,
    neighbours JSONB NOT NULL DEFAULT '[]'::jsonb,
    win_share DOUBLE PRECISION NOT NULL,
    mean_net DOUBLE PRECISION NOT NULL,
    mean_excess DOUBLE PRECISION NOT NULL,
    fire BOOLEAN NOT NULL,
    UNIQUE (query_kind, ref)
);

CREATE INDEX IF NOT EXISTS idx_case_signals_side_scored
    ON case_signals (side, query_kind, scored_at DESC);

CREATE INDEX IF NOT EXISTS idx_case_signals_cycle_id
    ON case_signals (cycle_id)
    WHERE cycle_id IS NOT NULL;

COMMIT;
