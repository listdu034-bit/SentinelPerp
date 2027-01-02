-- Rollback V8 automated OKX order execution columns and constraints.
-- Note: deletes no data and intentionally fails while source='v8' rows exist;
-- if v8 rows are present in trade_bot_trades, roll back the code only.
BEGIN;
SET LOCAL lock_timeout = '2s';

DROP INDEX IF EXISTS idx_trade_bot_trades_v8_stop_cleanup;
DROP INDEX IF EXISTS idx_trade_bot_trades_v8_recent;
DROP INDEX IF EXISTS idx_trade_bot_trades_v8_active_symbol;
DROP INDEX IF EXISTS idx_trade_bot_trades_v8_trade_id;

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_exit_reason_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_exit_reason_check
    CHECK (exit_reason IN (
        'tp', 'sl', 'time', 'manual', 'liquidation', 'unknown', 'signal'
    ));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_source_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_source_check
    CHECK (source IN ('consensus', 'jev', 'rule_top2'));

ALTER TABLE trade_bot_trades
    DROP CONSTRAINT IF EXISTS trade_bot_trades_status_check;
ALTER TABLE trade_bot_trades
    ADD CONSTRAINT trade_bot_trades_status_check
    CHECK (status IN ('skipped', 'pending', 'open', 'closed', 'failed'));

ALTER TABLE trade_bot_trades
    DROP COLUMN IF EXISTS stop_cleanup_pending,
    DROP COLUMN IF EXISTS close_attempts,
    DROP COLUMN IF EXISTS closed_sz,
    DROP COLUMN IF EXISTS close_unknown_since,
    DROP COLUMN IF EXISTS close_cl_ord_id,
    DROP COLUMN IF EXISTS pos_mode,
    DROP COLUMN IF EXISTS unknown_first_checked_at,
    DROP COLUMN IF EXISTS stop_missing_since,
    DROP COLUMN IF EXISTS stop_cl_ord_id,
    DROP COLUMN IF EXISTS stop_algo_id,
    DROP COLUMN IF EXISTS liq_px,
    DROP COLUMN IF EXISTS margin_usdt,
    DROP COLUMN IF EXISTS leverage_reason,
    DROP COLUMN IF EXISTS used_leverage,
    DROP COLUMN IF EXISTS requested_leverage,
    DROP COLUMN IF EXISTS filled_sz,
    DROP COLUMN IF EXISTS ord_id,
    DROP COLUMN IF EXISTS v8_trade_id;

ALTER TABLE exchange_order_settings
    DROP COLUMN IF EXISTS auto_consecutive_errors;

COMMIT;
