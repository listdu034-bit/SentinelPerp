-- Decision 65 (PR 2): review lessons learned from user/disagreement feedback
-- and validated via two-stage held-out replay. Kept out of BINANCE_REPLACE_TABLES.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $review_lessons_mig$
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
            'CREATE TABLE IF NOT EXISTS %I.library_review_lessons ('
            '    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,'
            '    text TEXT NOT NULL '
            '        CONSTRAINT library_review_lessons_text_len_check '
            '        CHECK (char_length(text) <= 100),'
            '    evidence JSONB,'
            '    active BOOLEAN NOT NULL DEFAULT FALSE,'
            '    superseded_by BIGINT '
            '        CONSTRAINT library_review_lessons_superseded_by_fkey '
            '        REFERENCES %I.library_review_lessons(id) ON DELETE SET NULL,'
            '    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    activated_at TIMESTAMPTZ'
            ')',
            sch,
            sch
        );

        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_review_lessons_active '
            'ON %I.library_review_lessons (id ASC) '
            'WHERE active IS TRUE',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_library_review_lessons_created '
            'ON %I.library_review_lessons (created_at DESC)',
            sch
        );
    END LOOP;
END
$review_lessons_mig$;

COMMIT;
