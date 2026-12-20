-- Record pre-trade live order-book spread and expected impact on trade_bot_trades (decision 47 step 4).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS entry_spread_bps NUMERIC,
    ADD COLUMN IF NOT EXISTS entry_impact_bps NUMERIC;

COMMIT;
