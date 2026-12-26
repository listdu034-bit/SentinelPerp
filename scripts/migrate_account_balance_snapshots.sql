-- Binance USD-M futures read-only account balance snapshots (5-minute cadence).
-- Additive only; never alters or drops existing tables.

BEGIN;
SET LOCAL lock_timeout = '2s';

CREATE SCHEMA IF NOT EXISTS bn;

CREATE TABLE IF NOT EXISTS bn.account_balance_snapshots (
    time TIMESTAMPTZ NOT NULL,
    exchange TEXT NOT NULL,
    env TEXT NOT NULL,
    wallet DOUBLE PRECISION,
    upl DOUBLE PRECISION,
    equity DOUBLE PRECISION,
    available DOUBLE PRECISION,
    PRIMARY KEY (exchange, env, time)
);

COMMIT;
