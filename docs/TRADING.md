# OKX live trading (automatic)

OKX demo (`env = 'demo'`) UI and backend execution code were removed on 2026-12-19 (decision 44), and the manual trading module was removed on 2026-12-20. All exchange routes, keys, and automatic trading operate strictly on OKX **live** (`env = 'live'`). Historical database rows and tables remain intact without destructive migrations; `env = 'demo'` requests return HTTP 422 on key/account/contracts endpoints, and legacy `/bot`, `/bot/stop`, `/bot/trades`, `/bot/jev`, and `/bot/jev/stop` routes return HTTP 404.

## OKX live account

Under **设置 › 交易所 › OKX › 实盘**, save a live API key, secret, and passphrase. Enable **读取** in OKX and bind the key to the server's outbound IP (also enable **交易** for automatic orders). The service rejects withdrawal permission, an unbound key, or a key whose permissions OKX does not report. Replacing or deleting the OKX live key automatically disarms live automatic trading (`disarm_reason = 'key_changed'`).

## OKX live automatic trading (`AutoTrader`, SL-only X2 & E1a)

Live automatic trading (`backend/trading/executor.py`, `LIVE_LOCK = 420229`, `/api/exchanges/okx/bot/live-auto`) starts disarmed (`jev_enabled = FALSE`) and requires explicit confirmation (`开启实盘自动交易`) plus at least one enabled direction (`allow_long` / `allow_short`).

- **Order source (`order_source`)**: defaults to **`jev`** (reading `jev-v3` `picks`), with optional **`rule_top2`**. Configurable `jev_max_positions` (`1..5`, default `5`, decoupled from Jev's 2 picks per decision and read by both `runtime.py` and `executor.py`), per-`(symbol, side)` `cooldown_hours` (`1..168h`, default `24h`), and daily loss stop `daily_loss_pct` (`1%..20%`, default `3%` of account equity including live auto unrealized PnL, fail-closed) apply across auto sources.
- **Sizing & leverage**: equal-split of total account equity — per-order margin = `min(total_eq / jev_max_positions, avail_usdt * 0.97 / (1 + effective_lever × 0.002))` (no fixed USDT cap; fail-closed if `total_eq <= 0`; legacy `pct` and `max_notional_usdt` columns are retained for compatibility and ignored for live sizing). Separate `long_leverage` and `short_leverage` (`1x–20x` isolated each; `auto_leverage` synced to `long_leverage` for rollback compatibility; safe reference: long ≤ 7x, short ≤ 4x, no forced liquidation guard), clamped per contract to `min(side_leverage, inst.lever)` before calling `set_leverage` and sizing so lower-cap altcoins never error or disarm. Raising any risk parameter while armed requires the typed confirm phrase; decreases apply immediately. Three consecutive exchange errors automatically disarm (`disarm_reason = 'exchange_errors'`).
- **SL-only brackets (no exchange TP)**: every order attaches an exchange conditional stop-loss (`tp_px = NULL`, no `tpTriggerPx`; trigger backfill queries `ordType = "conditional"`). Orders are skipped if a valid SL cannot be computed.
  - **Long (X2)**: `SL = entry × 0.90` rounded toward entry (`ROUND_CEILING` to tick, so loss ≤ 10%) + live top-signal market close + 48h.
  - **Short (E1a)**: requires `last_price < ref_high` (frozen candidate reference high; otherwise skipped with `above_ref_high`), `SL = min(ref_high, price × 1.20)` rounded down to tick (`> price`) + 48h (no top-signal exit).
- **Stop (`停止自动交易`)**: immediately sets `jev_enabled = FALSE` (`disarm_reason = 'user_stop'`). Existing live positions keep their OKX stop-losses and continue minute-level reconciliation and 48h/signal exits.
