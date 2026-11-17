-- Stop new API/collector processes before rolling back; preserve every pending range.
BEGIN;
LOCK TABLE feature_invalidations, feature_invalidations_recent IN ACCESS EXCLUSIVE MODE;
INSERT INTO feature_invalidations AS history
    (symbol,first_minute,last_minute,generation,pending_since)
SELECT symbol,first_minute,last_minute,generation,pending_since
FROM feature_invalidations_recent ORDER BY symbol
ON CONFLICT (symbol) DO UPDATE SET
    first_minute=least(history.first_minute,EXCLUDED.first_minute),
    last_minute=greatest(history.last_minute,EXCLUDED.last_minute),
    pending_since=least(history.pending_since,EXCLUDED.pending_since),
    generation=CASE WHEN EXCLUDED.first_minute <= least(
        history.last_minute,history.first_minute+interval '59 minutes')
        THEN history.generation+1 ELSE history.generation END;
DROP TABLE feature_invalidations_recent;
COMMIT;
