-- Permanent case snapshots. Every future market_features_1m column/type
-- migration must also update library_case_minutes (see docs/CASE_LIBRARY.md).
BEGIN;

CREATE OR REPLACE FUNCTION library_case_tags_valid(value TEXT[]) RETURNS BOOLEAN
LANGUAGE SQL IMMUTABLE STRICT AS $$
    SELECT NOT EXISTS (
        SELECT FROM unnest(value) AS entry(tag)
        WHERE tag IS NULL OR char_length(tag) NOT BETWEEN 1 AND 20
    );
$$;

CREATE TABLE IF NOT EXISTS library_cases (
    id UUID PRIMARY KEY,
    symbol TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    bottom_at TIMESTAMPTZ NOT NULL,
    top_at TIMESTAMPTZ NOT NULL,
    end_bottom_at TIMESTAMPTZ NOT NULL,
    title TEXT NOT NULL CHECK (char_length(title) BETWEEN 1 AND 80),
    tags TEXT[] NOT NULL DEFAULT '{}' CHECK (
        cardinality(tags) <= 10 AND coalesce(array_ndims(tags), 1) = 1
        AND library_case_tags_valid(tags)
    ),
    notes TEXT CHECK (char_length(notes) <= 2000),
    context_symbols TEXT[] NOT NULL DEFAULT '{}',
    summary JSONB NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (window_end - window_start BETWEEN INTERVAL '60 minutes' AND INTERVAL '336 hours'),
    CHECK (window_start <= bottom_at AND bottom_at < top_at AND top_at < end_bottom_at AND end_bottom_at < window_end),
    CHECK (extract(epoch FROM window_start) % 60 = 0 AND extract(epoch FROM window_end) % 60 = 0
       AND extract(epoch FROM bottom_at) % 60 = 0 AND extract(epoch FROM top_at) % 60 = 0
       AND extract(epoch FROM end_bottom_at) % 60 = 0)
);

CREATE TABLE IF NOT EXISTS library_case_minutes (
    LIKE market_features_1m,
    case_id UUID NOT NULL REFERENCES library_cases(id) ON DELETE CASCADE,
    PRIMARY KEY (case_id, symbol, time)
);

COMMIT;
