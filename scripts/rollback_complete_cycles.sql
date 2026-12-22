BEGIN;
DROP TABLE IF EXISTS library_cycle_analyses;
DROP INDEX IF EXISTS library_cycles_complete_top;
ALTER TABLE library_cycles
    DROP CONSTRAINT library_cycles_status_check,
    DROP CONSTRAINT library_cycles_end_reason_check,
    DROP CONSTRAINT library_cycles_completion_check,
    DROP COLUMN top_at, DROP COLUMN top_price, DROP COLUMN rise_pct,
    DROP COLUMN low_at, DROP COLUMN low_price, DROP COLUMN fall_pct,
    DROP COLUMN hours_up, DROP COLUMN hours_down;
UPDATE library_cycles SET status='closed',
    end_reason=CASE WHEN end_reason IN ('round_trip','settled') THEN 'retrace' ELSE 'stale' END
WHERE status IN ('complete','abandoned');
ALTER TABLE library_cycles
    ADD CONSTRAINT library_cycles_status_check CHECK (status IN ('open','closed')),
    ADD CONSTRAINT library_cycles_end_reason_check CHECK (end_reason IN ('retrace','stale')),
    ADD CONSTRAINT library_cycles_check CHECK ((status='closed') = (end_at IS NOT NULL));
COMMIT;
