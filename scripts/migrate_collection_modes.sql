BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE TABLE IF NOT EXISTS collection_modes (
    symbol text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('reference')),
    valid_from timestamptz NOT NULL,
    valid_to timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    note text,
    PRIMARY KEY (symbol, valid_from),
    CHECK (valid_from = date_trunc('minute', valid_from)),
    CHECK (valid_to IS NULL OR (valid_to = date_trunc('minute', valid_to)
                               AND valid_to > valid_from)),
    EXCLUDE USING gist (symbol WITH =, tstzrange(valid_from,valid_to,'[)') WITH &&)
);
ALTER TABLE market_features_1m ADD COLUMN IF NOT EXISTS cvd_status text;
DO $$ BEGIN
    IF to_regclass('library_case_minutes') IS NOT NULL THEN
        ALTER TABLE library_case_minutes ADD COLUMN IF NOT EXISTS cvd_status text;
    END IF;
END $$;
COMMIT;
