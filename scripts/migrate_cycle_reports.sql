-- Decision 79: deep per-cycle reports table (pack, structured report, markdown,
-- hybrid code+Claude audit, and user report-feedback). Applies to both public
-- and bn schemas; never alters or drops library_cycle_analyses.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $cycle_reports_mig$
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
        IF to_regclass(format('%I.library_cycles', sch)) IS NULL THEN
            CONTINUE;
        END IF;

        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.library_cycle_reports ('
            '    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,'
            '    cycle_id BIGINT NOT NULL UNIQUE '
            '        CONSTRAINT library_cycle_reports_cycle_id_fkey '
            '        REFERENCES %I.library_cycles(id) ON DELETE CASCADE,'
            '    version INTEGER NOT NULL DEFAULT 1,'
            '    status TEXT NOT NULL DEFAULT ''pending'' '
            '        CONSTRAINT library_cycle_reports_status_check '
            '        CHECK (status IN ('
            '            ''pending'', ''running'', ''written'', '
            '            ''passed'', ''flagged'', ''failed'''
            '        )),'
            '    mode TEXT NOT NULL DEFAULT ''full'' '
            '        CONSTRAINT library_cycle_reports_mode_check '
            '        CHECK (mode IN (''full'', ''light'')),'
            '    pack JSONB,'
            '    report JSONB,'
            '    markdown TEXT,'
            '    audit JSONB,'
            '    writer_model TEXT,'
            '    auditor_model TEXT,'
            '    prompt_version TEXT,'
            '    attempts INTEGER NOT NULL DEFAULT 0,'
            '    rewrite_count INTEGER NOT NULL DEFAULT 0,'
            '    claimed_until TIMESTAMPTZ,'
            '    next_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    last_cycle_extreme_price DOUBLE PRECISION,'
            '    last_cycle_low_price DOUBLE PRECISION,'
            '    last_cycle_status TEXT,'
            '    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    user_feedback JSONB'
            ')',
            sch,
            sch
        );

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_reports_status_next '
            'ON %I.library_cycle_reports (status, next_at, id)',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_cycle_reports_updated '
            'ON %I.library_cycle_reports (updated_at DESC)',
            sch
        );
    END LOOP;
END
$cycle_reports_mig$;

COMMIT;
