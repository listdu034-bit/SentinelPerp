-- Rollback Binance spot pair mapping and 1m spot klines (decision 89 step S1).
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS public.bn_spot_kline_1m;
DROP TABLE IF EXISTS public.bn_spot_pairs;

COMMIT;
