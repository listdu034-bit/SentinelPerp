-- Roll collector back first, drain the CVD queue with the new API, then stop it.
-- Do not discard pending CVD work or rewrite existing feature_invalidations.
DO $rollback$
BEGIN
    IF to_regclass('feature_cvd_invalidations') IS NULL THEN
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM feature_cvd_invalidations) THEN
        RAISE EXCEPTION 'Drain feature_cvd_invalidations before rollback';
    END IF;
    DROP TABLE feature_cvd_invalidations;
END
$rollback$;
