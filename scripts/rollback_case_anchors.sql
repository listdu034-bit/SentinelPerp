-- Rollback causal case-anchor library and similarity shadow journal (decision 38).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS case_signals;
DROP TABLE IF EXISTS case_anchors;

COMMIT;
