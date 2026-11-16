-- Run with psql -X -v ON_ERROR_STOP=1 -f scripts/backfill_feature_status_1h.sql.
-- Outside a transaction: each generated CALL commits independently and is safe
-- to repeat. ECHO prints that day's UTC bounds; timing prints each CALL duration.
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
\set ECHO queries
\timing on
SET TIME ZONE 'UTC';
WITH bounds AS (
    SELECT date_trunc('day', min(time)) AS first_day,
           date_trunc('hour', now() - INTERVAL '1 hour') AS stop
    FROM market_features_1m
)
SELECT format(
    'CALL refresh_continuous_aggregate(''market_features_status_1h'', %L::timestamptz, %L::timestamptz);',
    day, least(day + INTERVAL '1 day', stop)
)
FROM bounds CROSS JOIN LATERAL generate_series(
    first_day, stop, INTERVAL '1 day'
) AS days(day)
WHERE day < stop
ORDER BY day
\gexec
