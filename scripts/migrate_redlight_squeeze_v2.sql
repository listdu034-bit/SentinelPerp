-- Rule v2 (2026-12-15):
-- 1. Extend top_warning_live.state with 'past_top' (near-high gate).
-- 2. Split cycle_watch_squeeze by phase kind ('pump' vs 'fall').
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE top_warning_live
    DROP CONSTRAINT IF EXISTS top_warning_live_state_check;
ALTER TABLE top_warning_live
    ADD CONSTRAINT top_warning_live_state_check
    CHECK (state IN ('unknown', 'none', 'pump', 'half', 'lit', 'past_top'));

ALTER TABLE cycle_watch_squeeze
    ADD COLUMN IF NOT EXISTS kind TEXT NOT NULL DEFAULT 'pump';
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_kind_check;
ALTER TABLE cycle_watch_squeeze
    ADD CONSTRAINT cycle_watch_squeeze_kind_check
    CHECK (kind IN ('pump', 'fall'));

ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_cycle_id_on_at_key;
ALTER TABLE cycle_watch_squeeze
    DROP CONSTRAINT IF EXISTS cycle_watch_squeeze_cycle_id_kind_on_at_key;
ALTER TABLE cycle_watch_squeeze
    ADD CONSTRAINT cycle_watch_squeeze_cycle_id_kind_on_at_key
    UNIQUE (cycle_id, kind, on_at);

DROP INDEX IF EXISTS idx_cycle_watch_squeeze_active;
CREATE UNIQUE INDEX idx_cycle_watch_squeeze_active
    ON cycle_watch_squeeze (cycle_id, kind) WHERE off_at IS NULL;

DROP INDEX IF EXISTS idx_cycle_watch_squeeze_symbol_active;
CREATE INDEX idx_cycle_watch_squeeze_symbol_active
    ON cycle_watch_squeeze (symbol, kind) WHERE off_at IS NULL;

COMMIT;
