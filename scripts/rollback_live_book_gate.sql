-- Rollback pre-trade live order-book spread and impact columns.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_trades
    DROP COLUMN IF EXISTS entry_spread_bps,
    DROP COLUMN IF EXISTS entry_impact_bps;

COMMIT;
