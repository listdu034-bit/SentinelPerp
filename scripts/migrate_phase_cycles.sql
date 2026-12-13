BEGIN;
SET LOCAL lock_timeout = '2s';

-- Insufficient rows have no phase under the existing readiness constraint.
UPDATE phase_days
SET range30=NULL, vshrink=NULL, oi30=NULL
WHERE status='insufficient'
  AND (range30 IS NOT NULL OR vshrink IS NOT NULL OR oi30 IS NOT NULL);

UPDATE phase_days
SET phase='range', range30=NULL, vshrink=NULL, oi30=NULL
WHERE phase='quiet' OR range30 IS NOT NULL;

CREATE TABLE IF NOT EXISTS phase_cycles (
    symbol TEXT NOT NULL,
    launch_bar TIMESTAMPTZ NOT NULL,
    base DOUBLE PRECISION NOT NULL,
    peak_bar TIMESTAMPTZ NOT NULL,
    peak_close DOUBLE PRECISION NOT NULL,
    peak_x DOUBLE PRECISION NOT NULL,
    days_to_peak INTEGER NOT NULL,
    first_pullback_bar TIMESTAMPTZ,
    first_decline_bar TIMESTAMPTZ,
    max_drawdown DOUBLE PRECISION NOT NULL,
    end_bar TIMESTAMPTZ,
    end_reason TEXT,
    status TEXT NOT NULL,
    doubled BOOLEAN NOT NULL,
    days INTEGER NOT NULL,
    l_vol_x DOUBLE PRECISION,
    l_oi_vs_launch DOUBLE PRECISION,
    l_ls DOUBLE PRECISION,
    l_ls_pre DOUBLE PRECISION,
    l_tp DOUBLE PRECISION,
    l_tp_pre DOUBLE PRECISION,
    l_fund_1d DOUBLE PRECISION,
    p_price_x DOUBLE PRECISION,
    p_oi_vs_launch DOUBLE PRECISION,
    p_vol_x DOUBLE PRECISION,
    p_ls DOUBLE PRECISION,
    p_tp DOUBLE PRECISION,
    p_fund_1d DOUBLE PRECISION,
    d_drawdown DOUBLE PRECISION,
    d_oi_vs_peak DOUBLE PRECISION,
    d_ls DOUBLE PRECISION,
    d_tp DOUBLE PRECISION,
    PRIMARY KEY (symbol, launch_bar),
    CHECK (status IN ('open','closed')),
    CHECK (end_reason IN ('base','time')),
    CHECK ((status = 'closed') = (end_bar IS NOT NULL)),
    CHECK ((end_bar IS NULL) = (end_reason IS NULL))
);
CREATE INDEX IF NOT EXISTS idx_phase_cycles_launch ON phase_cycles (launch_bar DESC, symbol);
COMMIT;
