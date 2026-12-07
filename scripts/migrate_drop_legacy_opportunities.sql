-- The embedding scanner never wrote a row after the provider change.
-- Case library, vectors, and the hourly opportunity_predictions table stay.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS opportunities;
COMMIT;
