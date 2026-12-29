-- Decision 92: full-row archive table for pre-program-v1 cycle reports plus
-- generated_at column on library_cycle_reports for accurate 24h daily-cap
-- accounting during backfill. Applies to both public and bn schemas.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $v4_archive_mig$
DECLARE
    sch TEXT;
    target_schemas TEXT[];
BEGIN
    IF current_schema() IN ('public', 'bn') THEN
        target_schemas := ARRAY['public', 'bn'];
    ELSE
        target_schemas := ARRAY[current_schema()];
    END IF;

    FOREACH sch IN ARRAY target_schemas LOOP
        IF to_regclass(format('%I.library_cycle_reports', sch)) IS NULL THEN
            CONTINUE;
        END IF;

        EXECUTE format(
            'ALTER TABLE %I.library_cycle_reports '
            'ADD COLUMN IF NOT EXISTS generated_at TIMESTAMPTZ',
            sch
        );

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.library_cycle_reports_v4_archive ('
            '    cycle_id BIGINT NOT NULL '
            '        CONSTRAINT library_cycle_reports_v4_archive_cycle_id_fkey '
            '        REFERENCES %I.library_cycles(id) ON DELETE CASCADE,'
            '    version INTEGER NOT NULL,'
            '    status TEXT NOT NULL,'
            '    mode TEXT NOT NULL,'
            '    pack JSONB,'
            '    report JSONB,'
            '    markdown TEXT,'
            '    audit JSONB,'
            '    writer_model TEXT,'
            '    auditor_model TEXT,'
            '    prompt_version TEXT NOT NULL,'
            '    last_cycle_extreme_price DOUBLE PRECISION,'
            '    last_cycle_low_price DOUBLE PRECISION,'
            '    last_cycle_status TEXT,'
            '    created_at TIMESTAMPTZ NOT NULL,'
            '    updated_at TIMESTAMPTZ NOT NULL,'
            '    user_feedback JSONB,'
            '    archived_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    PRIMARY KEY (cycle_id, prompt_version, version)'
            ')',
            sch,
            sch
        );

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS '
            'idx_library_cycle_reports_v4_archive_cycle_archived '
            'ON %I.library_cycle_reports_v4_archive '
            '(cycle_id, archived_at DESC, version DESC)',
            sch
        );
    END LOOP;
END
$v4_archive_mig$;

COMMIT;
