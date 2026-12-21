-- Rollback Binance archive history schema and archive rows (decision 52 step S6).
-- Idempotent: safe to run repeatedly and safe when bn tables are absent.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn.history_progress;

DO $rollback_bn_history$
BEGIN
    IF to_regclass('bn.market_features_1m') IS NOT NULL THEN
        PERFORM public.drop_chunks(
            'bn.market_features_1m',
            older_than => TIMESTAMPTZ '2026-12-21 00:00:00+00'
        );

        PERFORM public.decompress_chunk(chunks.chunk, if_compressed => TRUE)
        FROM public.show_chunks(
            'bn.market_features_1m',
            older_than => TIMESTAMPTZ '2026-12-22 00:00:00+00',
            newer_than => TIMESTAMPTZ '2026-12-20 23:59:59+00'
        ) AS chunks(chunk);

        DELETE FROM bn.market_features_1m
        WHERE time >= TIMESTAMPTZ '2026-12-21 00:00:00+00'
          AND time < TIMESTAMPTZ '2026-12-21 08:42:00+00'
          AND data_source = 'archive';
    END IF;

    IF to_regclass('bn.feature_hourly') IS NOT NULL THEN
        DELETE FROM bn.feature_hourly
        WHERE hour < TIMESTAMPTZ '2026-12-21 09:00:00+00';

        IF NOT EXISTS (
            SELECT 1
            FROM bn.feature_hourly
            WHERE long_liq_usd IS NULL OR short_liq_usd IS NULL
        ) THEN
            ALTER TABLE bn.feature_hourly
                ALTER COLUMN long_liq_usd SET NOT NULL,
                ALTER COLUMN short_liq_usd SET NOT NULL;
        END IF;
    END IF;

    IF to_regclass('bn.library_cycles') IS NOT NULL THEN
        DELETE FROM bn.library_cycles
        WHERE start_at < TIMESTAMPTZ '2026-12-21 09:00:00+00';
    END IF;

    IF to_regclass('bn.phase_cycles') IS NOT NULL THEN
        DELETE FROM bn.phase_cycles
        WHERE launch_bar < TIMESTAMPTZ '2026-12-21 09:00:00+00';
    END IF;

    IF to_regclass('bn.phase_hours') IS NOT NULL THEN
        DELETE FROM bn.phase_hours
        WHERE hour < TIMESTAMPTZ '2026-12-21 09:00:00+00';
    END IF;
END
$rollback_bn_history$;

COMMIT;
