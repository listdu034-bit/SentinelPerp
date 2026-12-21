-- Binance 1m order book snapshot with visible band depth (decision 52 step S4).
BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS bn_book_1m (
    time TIMESTAMPTZ NOT NULL CHECK (time = date_trunc('minute', time, 'UTC')),
    symbol TEXT NOT NULL CHECK (symbol ~ '^[A-Z0-9]+-USDT-SWAP$'),
    event_time TIMESTAMPTZ NOT NULL,
    receipt_timestamp TIMESTAMPTZ NOT NULL,
    mid NUMERIC NOT NULL CHECK (
        mid > 0 AND mid NOT IN ('NaN'::numeric, 'Infinity'::numeric)
    ),
    bid_qty_px_5bps NUMERIC CHECK (
        bid_qty_px_5bps IS NULL
        OR (
            bid_qty_px_5bps >= 0
            AND bid_qty_px_5bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_qty_px_10bps NUMERIC CHECK (
        bid_qty_px_10bps IS NULL
        OR (
            bid_qty_px_10bps >= 0
            AND bid_qty_px_10bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_qty_px_25bps NUMERIC CHECK (
        bid_qty_px_25bps IS NULL
        OR (
            bid_qty_px_25bps >= 0
            AND bid_qty_px_25bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_qty_px_5bps NUMERIC CHECK (
        ask_qty_px_5bps IS NULL
        OR (
            ask_qty_px_5bps >= 0
            AND ask_qty_px_5bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_qty_px_10bps NUMERIC CHECK (
        ask_qty_px_10bps IS NULL
        OR (
            ask_qty_px_10bps >= 0
            AND ask_qty_px_10bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_qty_px_25bps NUMERIC CHECK (
        ask_qty_px_25bps IS NULL
        OR (
            ask_qty_px_25bps >= 0
            AND ask_qty_px_25bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_covered_bps NUMERIC CHECK (
        bid_covered_bps IS NULL
        OR (
            bid_covered_bps >= 0
            AND bid_covered_bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    ask_covered_bps NUMERIC CHECK (
        ask_covered_bps IS NULL
        OR (
            ask_covered_bps >= 0
            AND ask_covered_bps NOT IN ('NaN'::numeric, 'Infinity'::numeric)
        )
    ),
    bid_exhausted BOOLEAN NOT NULL,
    ask_exhausted BOOLEAN NOT NULL,
    depth_source TEXT NOT NULL CHECK (length(depth_source) > 0),
    requested_levels INTEGER NOT NULL CHECK (requested_levels > 0),
    bids JSONB NOT NULL,
    asks JSONB NOT NULL,
    PRIMARY KEY (time, symbol),
    CHECK (event_time - time < INTERVAL '1 minute')
);

SELECT public.create_hypertable(
    'bn_book_1m',
    'time',
    chunk_time_interval => INTERVAL '1 day',
    if_not_exists => TRUE
);
CREATE INDEX IF NOT EXISTS idx_bn_book_1m_symbol_time
    ON bn_book_1m (symbol, time DESC);
SELECT public.add_retention_policy(
    'bn_book_1m',
    INTERVAL '7 days',
    if_not_exists => TRUE
);

COMMIT;
