-- Versioned opportunity models and the prediction log. feature_hourly stays
-- the source of inputs. The legacy opportunities table is untouched.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE TABLE IF NOT EXISTS opportunity_models (
    version TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('move', 'up')),
    label TEXT NOT NULL,
    features JSONB NOT NULL,
    weights JSONB NOT NULL,
    intercept DOUBLE PRECISION NOT NULL,
    mean JSONB NOT NULL,
    sd JSONB NOT NULL,
    trained_from TIMESTAMPTZ NOT NULL,
    trained_until TIMESTAMPTZ NOT NULL,
    calibration JSONB NOT NULL,
    metrics JSONB NOT NULL,
    active BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_opportunity_models_one_active
    ON opportunity_models (kind)
    WHERE active;
CREATE TABLE IF NOT EXISTS opportunity_predictions (
    hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    model_version TEXT NOT NULL REFERENCES opportunity_models (version),
    kind TEXT NOT NULL CHECK (kind IN ('move', 'up')),
    score DOUBLE PRECISION,
    rank INTEGER,
    eligible BOOLEAN NOT NULL,
    already_moving BOOLEAN NOT NULL,
    contributions JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    max_up DOUBLE PRECISION,
    max_down DOUBLE PRECISION,
    up20 BOOLEAN,
    down20 BOOLEAN,
    up_first BOOLEAN,
    outcome_at TIMESTAMPTZ,
    PRIMARY KEY (hour, symbol, model_version)
);
CREATE INDEX IF NOT EXISTS idx_opportunity_predictions_pending
    ON opportunity_predictions (hour)
    WHERE outcome_at IS NULL;
COMMIT;
