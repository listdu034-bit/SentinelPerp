-- Deploy before the new collector/API; no existing queue or feature rewrite.
CREATE TABLE IF NOT EXISTS feature_cvd_invalidations (
    symbol TEXT NOT NULL,
    day TIMESTAMPTZ NOT NULL,
    from_minute TIMESTAMPTZ NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (symbol,day),
    CHECK (day = date_trunc('day',day AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'),
    CHECK (from_minute >= day AND from_minute < day + INTERVAL '24 hours')
);
