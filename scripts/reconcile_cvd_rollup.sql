-- psql -v start='2026-11-05 00:00Z' -v end='2026-11-07 00:00Z'
-- One statement snapshot: concurrent writer commits cannot cause false mismatches.
WITH raw AS (
 SELECT time_bucket('1 minute',time) AS time,symbol,
 sum(CASE WHEN side='buy' THEN price*quantity ELSE -price*quantity END) AS signed_notional,
 sum(trade_count) AS trade_count FROM trades
 WHERE time >= :'start'::timestamptz AND time < :'end'::timestamptz
 AND NOT EXISTS(SELECT 1 FROM collection_modes cm WHERE cm.symbol=trades.symbol
     AND cm.valid_from<=date_trunc('minute',trades.time)
     AND (cm.valid_to IS NULL OR date_trunc('minute',trades.time)<cm.valid_to))
 GROUP BY 1,2
), rolled AS (
 SELECT * FROM trade_notional_1m
 WHERE time >= :'start'::timestamptz AND time < :'end'::timestamptz
)
SELECT coalesce(r.time,m.time) AS time,coalesce(r.symbol,m.symbol) AS symbol,
r.signed_notional AS raw_notional,m.signed_notional AS rolled_notional,
r.trade_count AS raw_count,m.trade_count AS rolled_count
FROM raw r FULL JOIN rolled m USING(time,symbol)
WHERE r.signed_notional IS DISTINCT FROM m.signed_notional
OR r.trade_count IS DISTINCT FROM m.trade_count;
