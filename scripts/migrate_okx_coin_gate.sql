-- Preserve Binance signal symbol and OKX price multiplier on trade_bot_trades,
-- and enforce one active (pending/open) live trade per OKX symbol.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE trade_bot_trades
    ADD COLUMN IF NOT EXISTS binance_symbol TEXT,
    ADD COLUMN IF NOT EXISTS okx_price_mult INTEGER
        CHECK (okx_price_mult IS NULL OR okx_price_mult > 0);

CREATE INDEX IF NOT EXISTS idx_trade_bot_trades_binance_symbol
    ON trade_bot_trades (exchange, env, binance_symbol, created_at DESC)
    WHERE binance_symbol IS NOT NULL;

DO $$
DECLARE
    dup_count INTEGER;
    dup_sample TEXT;
BEGIN
    SELECT count(*), string_agg(exchange || '/' || env || '/' || symbol, ', ')
    INTO dup_count, dup_sample
    FROM (
        SELECT exchange, env, symbol
        FROM trade_bot_trades
        WHERE status IN ('pending', 'open')
        GROUP BY exchange, env, symbol
        HAVING count(*) > 1
        ORDER BY exchange, env, symbol
        LIMIT 5
    ) dups;
    IF dup_count > 0 THEN
        RAISE EXCEPTION
            'Cannot create idx_trade_bot_trades_one_active_okx_symbol: found % active (pending/open) duplicate symbol group(s) in trade_bot_trades (e.g. %). Resolve duplicates before migrating.',
            dup_count, dup_sample;
    END IF;
END $$;

CREATE UNIQUE INDEX IF NOT EXISTS idx_trade_bot_trades_one_active_okx_symbol
    ON trade_bot_trades (exchange, env, symbol)
    WHERE status IN ('pending', 'open');

COMMIT;
