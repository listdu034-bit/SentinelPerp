-- Refuse to alter history silently. Resolve duplicates in a separate audited
-- operation before retrying this migration. Take a write lock so the preflight
-- and unique-index creation see the same source set.
BEGIN;
LOCK TABLE liquidations IN SHARE MODE;
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM liquidations
        GROUP BY time, exchange, symbol, side, quantity, price
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION 'Duplicate liquidation observations exist; unique index not created. No rows deleted.'
            USING HINT = 'Audit duplicates grouped by time, exchange, symbol, side, quantity, price before retrying.';
    END IF;
END $$;
CREATE UNIQUE INDEX IF NOT EXISTS idx_liquidations_observation_unique
    ON liquidations (time, exchange, symbol, side, quantity, price);
COMMIT;
