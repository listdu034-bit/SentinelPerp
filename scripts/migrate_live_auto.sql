-- Live auto-trading settings and safety circuit-breaker state (default OFF).
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_settings
    ADD COLUMN IF NOT EXISTS allow_long BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS allow_short BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS max_notional_usdt NUMERIC NOT NULL DEFAULT 100,
    ADD COLUMN IF NOT EXISTS consecutive_errors INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS armed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS disarmed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS disarm_reason TEXT;

ALTER TABLE trade_bot_settings
    DROP CONSTRAINT IF EXISTS trade_bot_settings_max_notional_usdt_check;
ALTER TABLE trade_bot_settings
    ADD CONSTRAINT trade_bot_settings_max_notional_usdt_check
    CHECK (max_notional_usdt > 0 AND max_notional_usdt <= 100);

INSERT INTO trade_bot_settings (
    exchange, env, enabled, jev_enabled, pct, max_positions,
    jev_max_positions, daily_loss_pct, order_source,
    allow_long, allow_short, max_notional_usdt, consecutive_errors
)
VALUES (
    'okx', 'live', FALSE, FALSE, 0.05, 2,
    2, 0.03, 'rule_top2',
    FALSE, FALSE, 100, 0
)
ON CONFLICT (exchange, env) DO NOTHING;

COMMIT;
