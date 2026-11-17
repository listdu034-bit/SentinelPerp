\set ON_ERROR_STOP on
\if :{?recent_hours}
\else
\set recent_hours 6
\endif
BEGIN;
SET LOCAL TIME ZONE 'UTC';
-- Reject a non-positive setting, before any queue changes.
SELECT 1 / (:'recent_hours'::integer > 0)::integer AS valid_recent_hours;
SELECT date_trunc('minute',now()) - make_interval(hours => :'recent_hours'::integer)
    AS boundary \gset
-- Lock exactly the copied rows through trim/delete; new writers use history -> recent.
CREATE TEMP TABLE split_invalidation_symbols (symbol TEXT PRIMARY KEY) ON COMMIT DROP;
INSERT INTO split_invalidation_symbols
SELECT symbol FROM feature_invalidations WHERE last_minute >= :'boundary'::timestamptz
ORDER BY symbol FOR UPDATE;
INSERT INTO feature_invalidations_recent AS recent
    (symbol,first_minute,last_minute,generation,pending_since)
SELECT h.symbol,greatest(h.first_minute,:'boundary'::timestamptz),h.last_minute,
    h.generation,h.pending_since
FROM feature_invalidations h JOIN split_invalidation_symbols s USING(symbol)
ORDER BY h.symbol
ON CONFLICT (symbol) DO UPDATE SET
    first_minute=least(recent.first_minute,EXCLUDED.first_minute),
    last_minute=greatest(recent.last_minute,EXCLUDED.last_minute),
    pending_since=least(recent.pending_since,EXCLUDED.pending_since),
    generation=CASE WHEN EXCLUDED.first_minute <= least(
        recent.last_minute,recent.first_minute+interval '59 minutes')
        THEN recent.generation+1 ELSE recent.generation END;
-- Keep first_minute and generation unchanged so an in-flight prefix CAS stays valid.
UPDATE feature_invalidations h SET last_minute=:'boundary'::timestamptz-interval '1 minute'
FROM split_invalidation_symbols s WHERE h.symbol=s.symbol
    AND h.first_minute < :'boundary'::timestamptz;
DELETE FROM feature_invalidations h USING split_invalidation_symbols s
WHERE h.symbol=s.symbol AND h.first_minute >= :'boundary'::timestamptz;
COMMIT;
