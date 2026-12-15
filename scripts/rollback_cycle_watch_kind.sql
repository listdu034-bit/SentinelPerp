-- Rollback squeeze rule v2 (2026-12-15): drop kind from cycle_watch_squeeze.
BEGIN;
SET LOCAL lock_timeout = '2s';

DELETE FROM cycle_watch_squeeze WHERE kind = 'fall';
DROP INDEX IF EXISTS idx_cycle_watch_squeeze_symbol_active;
DROP INDEX IF EXISTS idx_cycle_watch_squeeze_active;
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_cycle_id_kind_on_at_key;
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_kind_check;
ALTER TABLE cycle_watch_squeeze
    DROP COLUMN IF EXISTS kind;
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_cycle_id_on_at_key;
ALTER TABLE cycle_watch_squeeze
    ADD CONSTRAINT cycle_watch_squeeze_cycle_id_on_at_key
    UNIQUE (cycle_id, on_at);

CREATE UNIQUE INDEX idx_cycle_watch_squeeze_active
    ON cycle_watch_squeeze (cycle_id) WHERE off_at IS NULL;
CREATE INDEX idx_cycle_watch_squeeze_symbol_active
    ON cycle_watch_squeeze (symbol) WHERE off_at IS NULL;

COMMIT;
