# OKX live trading (automatic & manual)

OKX demo (`env = 'demo'`) UI and backend execution code were removed on 2026-12-19 (decision 44). All exchange routes, keys, manual trading, and automatic trading operate strictly on OKX **live** (`env = 'live'`). Historical `env = 'demo'` database rows remain intact without destructive migrations; `env = 'demo'` requests return HTTP 422 on key/account/contracts/manual endpoints, and legacy `/bot`, `/bot/stop`, `/bot/trades`, `/bot/jev`, and `/bot/jev/stop` routes return HTTP 404.

## OKX live account

Under **设置 › 交易所 › OKX › 实盘**, save a live API key, secret, and passphrase. Enable **读取** in OKX and bind the key to the server's outbound IP (also enable **交易** for manual or automatic orders). The service rejects withdrawal permission, an unbound key, or a key whose permissions OKX does not report. Replacing or deleting the OKX live key automatically disarms live automatic trading (`disarm_reason = 'key_changed'`).

## OKX live automatic trading (`AutoTrader`, SL-only X2 & E1a)

Live automatic trading (`backend/trading/executor.py`, `LIVE_LOCK = 420229`, `/api/exchanges/okx/bot/live-auto`) starts disarmed (`jev_enabled = FALSE`) and requires explicit confirmation (`开启实盘自动交易`) plus at least one enabled direction (`allow_long` / `allow_short`).

- **Order source (`order_source`)**: defaults to **`jev`** (reading `jev-v3` `picks`), with optional **`rule_top2`**. Configurable `jev_max_positions` (`1..5`, default `5`, decoupled from Jev's 2 picks per decision and read by both `runtime.py` and `executor.py`), per-`(symbol, side)` `cooldown_hours` (`1..168h`, default `24h`), and daily loss stop `daily_loss_pct` (`1%..20%`, default `3%` of account equity including live auto unrealized PnL, fail-closed) apply across auto sources.
- **Sizing & leverage**: equal-split of total account equity — per-order margin = `min(total_eq / jev_max_positions, avail_usdt * 0.97 / (1 + effective_lever × 0.002))` (no fixed USDT cap; fail-closed if `total_eq <= 0`; legacy `pct` and `max_notional_usdt` columns are retained for compatibility and ignored for live sizing). Separate `long_leverage` and `short_leverage` (`1x–20x` isolated each; `auto_leverage` synced to `long_leverage` for rollback compatibility; safe reference: long ≤ 7x, short ≤ 4x, no forced liquidation guard), clamped per contract to `min(side_leverage, inst.lever)` before calling `set_leverage` and sizing so lower-cap altcoins never error or disarm. Raising any risk parameter while armed requires the typed confirm phrase; decreases apply immediately. Three consecutive exchange errors automatically disarm (`disarm_reason = 'exchange_errors'`).
- **Pre-trade order-book gate**: right before `set_leverage`/`place_order`, fetches public OKX L2 depth (`/api/v5/market/books?sz=50`, 2s timeout, no auth) and computes `spread_bps = (ask0 - bid0)/mid × 1e4` and directional taker VWAP `impact_bps` (buy `(vwap - mid)/mid × 1e4`, sell `(mid - vwap)/mid × 1e4`) walking contract `size` directly on the taking side (`asks` for long, `bids` for short). Skips with `skip_reason = 'thin_book'` (never counts toward cooldown; excluded by `(symbol, direction)` from Jev's candidate list for 30 minutes while keeping the full pool visible in UI) if `spread_bps > 50`, `impact_bps > 50`, or the 50 levels cannot fill the order. Fail-open (`error = 'book_unavailable'`, never increments `consecutive_errors`) on `OkxError`/`OkxUnavailable`/`TimeoutError`/empty book. Records `entry_spread_bps` and `entry_impact_bps` on every live entry and `thin_book` skip (reused and recomputed on the 95% insufficient-balance retry without a second fetch).
- **SL-only brackets (no exchange TP)**: every order attaches an exchange conditional stop-loss (`tp_px = NULL`, no `tpTriggerPx`; trigger backfill queries `ordType = "conditional"`). Orders are skipped if a valid SL cannot be computed.
  - **Long (X2)**: `SL = entry × 0.90` rounded toward entry (`ROUND_CEILING` to tick, so loss ≤ 10%) + live top-signal market close + 48h.
  - **Short (E1a)**: requires `last_price < ref_high` (frozen candidate reference high; otherwise skipped with `above_ref_high`), `SL = min(ref_high, price × 1.20)` rounded down to tick (`> price`) + 48h (no top-signal exit).
- **Stop (`停止自动交易`)**: immediately sets `jev_enabled = FALSE` (`disarm_reason = 'user_stop'`). Existing live positions keep their OKX stop-losses and continue minute-level reconciliation and 48h/signal exits.

## Manual orders

Apply `scripts/migrate_manual_trade.sql` to an existing database before using manual trading (fresh installations receive the tables from `scripts/init_db.sql`).

Manual trading starts disabled. Save a live key with **读取** and **交易** (IP-bound), then confirm **开启** in **账户 › 手动交易**. The defaults are a 20 USDT cap per contract, two distinct contracts with exposure, a maximum leverage of 1×, and a 10 USDT daily realized loss cap. New positions use isolated margin, require a stop-loss, and are blocked from opening on contracts currently held by an open/pending live auto position (`env = 'live'`).

Each preview expires after 60 seconds and requires explicit **实盘 · 真实资金** confirmation. **全部停止** disables new manual risk immediately and attempts to cancel pending manual entry orders while keeping existing positions and TP/SL orders active.
