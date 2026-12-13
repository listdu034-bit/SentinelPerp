BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE TABLE IF NOT EXISTS phase_hours (
    hour TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ready', 'insufficient')),
    phase TEXT CHECK (phase IN ('range','launch','rally','pullback','decline')),
    close DOUBLE PRECISION,
    base DOUBLE PRECISION,
    price_x DOUBLE PRECISION,
    launch_bar TIMESTAMPTZ,
    day_in_cycle INTEGER,
    peak_bar TIMESTAMPTZ,
    peak_close DOUBLE PRECISION,
    days_since_peak INTEGER,
    drawdown DOUBLE PRECISION,
    doubled BOOLEAN,
    vol_x DOUBLE PRECISION,
    range30 DOUBLE PRECISION,
    vshrink DOUBLE PRECISION,
    oi30 DOUBLE PRECISION,
    oi_usd DOUBLE PRECISION,
    oi_vs_launch DOUBLE PRECISION,
    oi_vs_peak DOUBLE PRECISION,
    ls DOUBLE PRECISION,
    ls_pre DOUBLE PRECISION,
    tp DOUBLE PRECISION,
    tp_pre DOUBLE PRECISION,
    fund_1d DOUBLE PRECISION,
    fund_14d DOUBLE PRECISION,
    base_next DOUBLE PRECISION,
    above BOOLEAN,
    fetched_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (hour, symbol),
    CHECK ((status = 'ready') = (phase IS NOT NULL))
);

CREATE INDEX IF NOT EXISTS idx_phase_hours_symbol_hour
    ON phase_hours (symbol, hour DESC);

-- The nullable hour counts distinguish hourly cycles from former daily cycles.
ALTER TABLE phase_cycles
    ADD COLUMN IF NOT EXISTS hours_to_peak INTEGER,
    ADD COLUMN IF NOT EXISTS hours INTEGER;

CREATE TABLE IF NOT EXISTS phase_hour_run (
    singleton BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    hour TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL
);
COMMIT;
