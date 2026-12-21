-- Rollback Binance minute and hourly feature tables in schema bn (step S5).
-- Drops schema bn only if no other relations remain in it.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS public.idx_bn_kline_1m_rest_receipt;
DROP TABLE IF EXISTS bn.feature_hourly;
DROP TABLE IF EXISTS bn.market_features_1m;

DO $drop_bn_schema$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'bn')
       AND NOT EXISTS (
           SELECT 1
           FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'bn'
             AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
       ) THEN
        DROP SCHEMA bn;
    END IF;
END
$drop_bn_schema$;

COMMIT;
