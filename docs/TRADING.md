# OKX live trading (automatic & manual)

OKX demo (`env = 'demo'`) UI and backend execution code were removed on 2026-12-19 (decision 44). All exchange routes, keys, manual trading, and automatic trading operate strictly on OKX **live** (`env = 'live'`). Historical `env = 'demo'` database rows remain intact without destructive migrations; `env = 'demo'` requests return HTTP 422 on key/account/contracts/manual endpoints, and legacy `/bot`, `/bot/stop`, `/bot/trades`, `/bot/jev`, and `/bot/jev/stop` routes return HTTP 404.

## OKX live account

Under **设置 › 交易所 › OKX › 实盘**, save a live API key, secret, and passphrase. Enable **读取** in OKX and bind the key to the server's outbound IP (also enable **交易** for manual or automatic orders). The service rejects withdrawal permission, an unbound key, or a key whose permissions OKX does not report. Replacing or deleting the OKX live key automatically disarms live automatic trading (`disarm_reason = 'key_changed'`).

## OKX live automatic trading (`AutoTrader`, SL-only X2 & E1a)

Live automatic trading (`backend/trading/executor.py`, `LIVE_LOCK = 420229`, `/api/exchanges/okx/bot/live-auto`) starts disarmed (`jev_enabled = FALSE`) and requires explicit confirmation (`开启实盘自动交易`) plus at least one enabled direction (`allow_long` / `allow_short`).

- **Order source (`order_source`)**: defaults to **`jev`** (reading `jev-v3` `picks`), with optional **`rule_top2`**. Max 2 positions, 24h per-`(symbol, side)` cooldown, and daily loss stop (3% of account equity including live auto unrealized PnL, fail-closed) apply across auto sources.
- **Sizing & leverage**: per-order margin = `min(avail_usdt × pct, 100 USDT)`, `notional = margin × auto_leverage` (`1x–3x` isolated, always enforced via `set_leverage` before every order). Three consecutive exchange errors automatically disarm (`disarm_reason = 'exchange_errors'`).
- **SL-only brackets (no exchange TP)**: every order attaches an exchange conditional stop-loss (`tp_px = NULL`, no `tpTriggerPx`; trigger backfill queries `ordType = "conditional"`). Orders are skipped if a valid SL cannot be computed.
  - **Long (X2)**: `SL = entry × 0.90` rounded toward entry (`ROUND_CEILING` to tick, so loss ≤ 10%) + live top-signal market close + 48h.
  - **Short (E1a)**: requires `last_price < ref_high` (frozen candidate reference high; otherwise skipped with `above_ref_high`), `SL = min(ref_high, price × 1.20)` rounded down to tick (`> price`) + 48h (no top-signal exit).
- **Stop (`停止自动交易`)**: immediately sets `jev_enabled = FALSE` (`disarm_reason = 'user_stop'`). Existing live positions keep their OKX stop-losses and continue minute-level reconciliation and 48h/signal exits.

## Manual orders

Apply `scripts/migrate_manual_trade.sql` to an existing database before using manual trading (fresh installations receive the tables from `scripts/init_db.sql`).

Manual trading starts disabled. Save a live key with **读取** and **交易** (IP-bound), then confirm **开启** in **账户 › 手动交易**. The defaults are a 20 USDT cap per contract, two distinct contracts with exposure, a maximum leverage of 1×, and a 10 USDT daily realized loss cap. New positions use isolated margin, require a stop-loss, and are blocked from opening on contracts currently held by an open/pending live auto position (`env = 'live'`).

Each preview expires after 60 seconds and requires explicit **实盘 · 真实资金** confirmation. **全部停止** disables new manual risk immediately and attempts to cancel pending manual entry orders while keeping existing positions and TP/SL orders active.
