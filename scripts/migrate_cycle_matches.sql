BEGIN;

CREATE TABLE IF NOT EXISTS library_cycle_matches (
    cycle_id bigint NOT NULL REFERENCES library_cycles(id) ON DELETE CASCADE,
    hour timestamptz NOT NULL,
    rise_pct double precision NOT NULL,
    fall_pct double precision,
    type text NOT NULL CHECK (type IN ('squeeze', 'new_money', 'other')),
    matches jsonb NOT NULL,
    similar_median_fall_pct double precision,
    bucket_median_fall_pct double precision,
    PRIMARY KEY (cycle_id, hour)
);

COMMIT;
