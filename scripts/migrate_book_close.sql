-- Nullable metadata-only addition; rerun if the bounded lock wait expires.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE orderbook_snapshots
    ADD COLUMN IF NOT EXISTS book_timestamp TIMESTAMPTZ;
COMMIT;
