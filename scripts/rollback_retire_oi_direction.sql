-- Rollback: stop the new API -> run this script -> start the old API.
-- Existing numerical fields suffice to reconstruct the retired labels if needed.
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE market_features_1m ADD COLUMN IF NOT EXISTS oi_direction TEXT;
COMMIT;

-- OPTIONAL ONLY: heavy history refill (~2.1M rows), NOT part of rollback.
-- Run separate bounded time batches, replacing the UTC range for each batch.
-- UPDATE market_features_1m SET oi_direction = CASE
--   WHEN oi_delta IS NULL OR price_change_pct IS NULL THEN NULL
--   WHEN oi_delta = 0 OR price_change_pct = 0 THEN 'neutral'
--   WHEN oi_delta > 0 AND price_change_pct > 0 THEN 'long_build'
--   WHEN oi_delta > 0 AND price_change_pct < 0 THEN 'short_build'
--   WHEN oi_delta < 0 AND price_change_pct > 0 THEN 'short_unwind'
--   WHEN oi_delta < 0 AND price_change_pct < 0 THEN 'long_unwind'
-- END
-- WHERE time >= TIMESTAMPTZ '2026-11-10 00:00:00+00'
--   AND time <  TIMESTAMPTZ '2026-11-10 01:00:00+00';
