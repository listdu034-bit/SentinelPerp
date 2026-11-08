BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE orderbook_snapshots
    DROP COLUMN IF EXISTS mid,
    DROP COLUMN IF EXISTS bid_qty_px_5bps,
    DROP COLUMN IF EXISTS bid_qty_px_10bps,
    DROP COLUMN IF EXISTS bid_qty_px_25bps,
    DROP COLUMN IF EXISTS ask_qty_px_5bps,
    DROP COLUMN IF EXISTS ask_qty_px_10bps,
    DROP COLUMN IF EXISTS ask_qty_px_25bps,
    DROP COLUMN IF EXISTS bid_covered_bps,
    DROP COLUMN IF EXISTS ask_covered_bps,
    DROP COLUMN IF EXISTS bid_exhausted,
    DROP COLUMN IF EXISTS ask_exhausted,
    DROP COLUMN IF EXISTS depth_source;
COMMIT;
