-- Drop the scorer tables. feature_hourly and the legacy opportunities table stay.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP TABLE IF EXISTS opportunity_predictions;
DROP TABLE IF EXISTS opportunity_models;
COMMIT;
