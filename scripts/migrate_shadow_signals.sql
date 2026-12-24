-- Decisions 75 + 76 + Amendment (user 12-24): read-only shadow log for S7:
--   Signal A (cascade in crowded-short keg), Signal B (high + 7d pump + crowded short),
--   and Signal C (rising coin: first 15m mark where 24h rise r24h >= +10%).
-- Universe: active bn_symbols excluding ONLY BTC, ETH, and collection_modes candles_only
-- (no $1M gate; dv7_usd plus liq_1m / liq_5m flags are stored on every row).
-- Binance venue only (bn schema). No orders, no UI change, no API route.
--
-- Pre-registered pass rules (review 2027-01-25; evaluation only, not enforced in code):
--   Signal A: n >= 30 short_keg up pushes, >= 15 coins, >= 10 days; price-only gross > 0;
--             true net (TP10/SL5/24h + actual-hold settlement carry - 0.3% cost) beats
--             same-day matched normal pushes with 95% calendar-day bootstrap CI > 0.
--   Signal B: n >= 25 crowded episodes, >= 15 coins, >= 10 days; 48h long total return
--             (incl. received settlement carry) worse than matched control by <= -5 pp
--             with 95% day-bootstrap CI upper < 0, raw 48h < -3%, dn10 >= 65%.
--             Active exit promotion only if (a) exit now or (b) 15%->8% tightened trail
--             beats (c) plain 15% trailing stop (all incl. carry) with 95% CI > 0.

BEGIN;
SET LOCAL lock_timeout = '2s';

DO $shadow_signals_mig$
DECLARE
    sch TEXT;
    target_schemas TEXT[];
BEGIN
    IF current_schema() IN ('public', 'bn') THEN
        target_schemas := ARRAY['bn'];
    ELSE
        target_schemas := ARRAY[current_schema()];
    END IF;

    FOREACH sch IN ARRAY target_schemas LOOP
        IF to_regclass(format('%I.market_features_1m', sch)) IS NULL THEN
            CONTINUE;
        END IF;

        -- 15-minute compacted state table (avoids rescanning 500 coins x 30d of 1m rows).
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.shadow_bars15 ('
            '    symbol TEXT NOT NULL,'
            '    tb TIMESTAMPTZ NOT NULL,'
            '    c DOUBLE PRECISION,'
            '    h DOUBLE PRECISION,'
            '    l DOUBLE PRECISION,'
            '    vol_usd DOUBLE PRECISION NOT NULL DEFAULT 0,'
            '    acc DOUBLE PRECISION,'
            '    frh DOUBLE PRECISION,'
            '    oic DOUBLE PRECISION,'
            '    valid_mins SMALLINT NOT NULL DEFAULT 0,'
            '    PRIMARY KEY (symbol, tb)'
            ')',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_shadow_bars15_tb '
            'ON %I.shadow_bars15 (tb DESC)',
            sch
        );

        -- Permanent shadow log (retention: keep all).
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS %I.shadow_signal_events ('
            '    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,'
            '    signal TEXT NOT NULL CHECK (signal IN (''A'', ''B'', ''C'')),'
            '    signal_group TEXT NOT NULL,'
            '    side SMALLINT NOT NULL CHECK (side IN (1, -1)),'
            '    symbol TEXT NOT NULL,'
            '    t TIMESTAMPTZ NOT NULL,'
            '    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),'
            '    price_c DOUBLE PRECISION,'
            '    dv7_usd DOUBLE PRECISION,'
            '    liq_1m BOOLEAN NOT NULL DEFAULT FALSE,'
            '    liq_5m BOOLEAN NOT NULL DEFAULT FALSE,'
            '    rng24 DOUBLE PRECISION,'
            '    frh DOUBLE PRECISION,'
            '    acc DOUBLE PRECISION,'
            '    acc_q DOUBLE PRECISION,'
            '    oi24 DOUBLE PRECISION,'
            '    r15 DOUBLE PRECISION,'
            '    r24h DOUBLE PRECISION,'
            '    p30 DOUBLE PRECISION,'
            '    r7d DOUBLE PRECISION,'
            '    a_state BOOLEAN,'
            '    b_state BOOLEAN,'
            '    snapshot JSONB NOT NULL DEFAULT ''{}''::jsonb,'
            '    entry_price DOUBLE PRECISION,'
            '    exit_minutes INTEGER,'
            '    follow10 BOOLEAN,'
            '    follow5_4h BOOLEAN,'
            '    ret DOUBLE PRECISION,'
            '    carry DOUBLE PRECISION,'
            '    net DOUBLE PRECISION,'
            '    p4h DOUBLE PRECISION,'
            '    p24h DOUBLE PRECISION,'
            '    p48h DOUBLE PRECISION,'
            '    p72h DOUBLE PRECISION,'
            '    carry24h DOUBLE PRECISION,'
            '    carry48h DOUBLE PRECISION,'
            '    carry72h DOUBLE PRECISION,'
            '    tot24h DOUBLE PRECISION,'
            '    tot48h DOUBLE PRECISION,'
            '    tot72h DOUBLE PRECISION,'
            '    max_rise_72h DOUBLE PRECISION,'
            '    max_dd_72h DOUBLE PRECISION,'
            '    dn10_48h BOOLEAN,'
            '    missed_up10_48h BOOLEAN,'
            '    exit_now_tot DOUBLE PRECISION,'
            '    exit_trail8_tot DOUBLE PRECISION,'
            '    exit_trail15_tot DOUBLE PRECISION,'
            '    outcome_meta JSONB,'
            '    outcome_done_at TIMESTAMPTZ,'
            '    CONSTRAINT shadow_signal_events_group_check CHECK ('
            '        (signal = ''A'' AND signal_group IN (''short_keg'', ''normal'', ''long_keg''))'
            '        OR (signal = ''B'' AND signal_group IN (''crowded'', ''control''))'
            '        OR (signal = ''C'' AND signal_group = ''rising'')'
            '    ),'
            '    CONSTRAINT shadow_signal_events_uniq '
            '        UNIQUE (signal, signal_group, side, symbol, t)'
            ')',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_shadow_signal_events_pending_outcome '
            'ON %I.shadow_signal_events (signal, t ASC) '
            'WHERE outcome_done_at IS NULL',
            sch
        );
        EXECUTE format(
            'CREATE INDEX IF NOT EXISTS idx_shadow_signal_events_dedupe '
            'ON %I.shadow_signal_events (signal, symbol, side, signal_group, t DESC)',
            sch
        );
    END LOOP;
END
$shadow_signals_mig$;

COMMIT;
