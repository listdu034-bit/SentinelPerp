BEGIN;
SET LOCAL lock_timeout = '2s';

UPDATE trade_bot_trades
SET trigger_checked_at = NULL
WHERE status = 'closed'
    AND trigger_kind IS NULL
    AND exit_reason IN ('tp', 'sl', 'manual', 'unknown');

COMMIT;
