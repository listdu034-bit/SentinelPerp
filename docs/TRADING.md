# OKX demo automatic trading

The demo bot paused on 2026-12-14 because case consensus, its signal source, retired. The enable endpoint returns HTTP 409, and the legacy trade history panel (`账户 › 自动交易记录`) and `/bot/trades` endpoint have been removed from the account page (historical rows remain in `trade_bot_trades`). The pause also suspends scheduled reconciliation, timed closes, and real-price replay. Existing exchange-side brackets remain in place. Set `LEGACY_LIBRARY_ENABLED=true` to restore the backend bot schedule and enable API. The following sections describe the legacy bot and the current manual trading flow.

Automatic trading starts disabled. Apply `scripts/migrate_trade_bot.sql` and then `scripts/migrate_demo_real_compare.sql` to an existing database before starting the updated API. Fresh installations receive the tables from `scripts/init_db.sql`.

Save an OKX demo API key with read and trade permissions under **设置 › 交易所 › OKX › 模拟盘**. Enable the consensus conditions you want to trade, then confirm **自动交易** in the demo settings. The settings default to 10% of available USDT per order, five open or pending bot trades and a daily loss limit of 3% of account equity.

The hourly consensus scan can open one trade per symbol for a new episode from an enabled condition in the current run. Backfills are excluded. When multiple conditions qualify for the same symbol, the first by condition ID gets the attempt. An existing OKX position on the contract blocks entry. Each signal gets one durable order ID and one submission attempt.

The bot uses 1× isolated market orders. It sizes down to the contract lot size and attaches take-profit at 10% and stop-loss at 5% from the last ticker price, rounded outward to the price tick. Historical fills and realized results remain recorded in `trade_bot_trades` (the former account page trade history section has been removed). Actual returns reflect the exchange fill and its reported realized P&L.

Every five minutes, the bot checks pending and open trades. It looks up uncertain submissions by client order ID and marks them failed if no order is found after ten minutes. It requests an exchange close after 48 hours and uses position history to record completed exits. For bracket exits, it uses the matched OKX OCO history’s TP/SL trigger and records the trigger price separately from the fill. If no trigger is available, it infers the reason from the fill. Liquidation and timed exits retain their existing rules. The bot also checks up to five previously unchecked exits from the last seven days per tick. Positions outside the bot are shown as **非自动仓位**.

A thin demo order book can trigger a bracket on a price spike that the live market never saw. The market order can then fill on the loss side of entry after a TP trigger, or on the profit side after an SL trigger. The account page flags these fills and shows demo funding from OKX position history in the P&L tooltip. Demo funding can differ from real-market funding.

**真实行情** replays the same entry and bracket using stored real OKX one-minute candles, beginning after the entry minute and stopping at the first trigger or after 48 hours. If both levels are hit in one candle, the replay counts a stop-loss. At expiry, it uses the final minute’s close once data reaches the deadline. If that minute is missing after ten minutes, it uses the latest available close at or before the deadline. Returns include 0.1% round-trip taker fees and exclude funding. Replay runs even when the bot is disabled or OKX is unavailable. **全部信号·真实行情** separately summarizes the standard 48-hour consensus outcome for recorded signals, including skipped orders.

The daily stop uses the sum of reported realized P&L for bot trades closed since midnight UTC, compared with current account equity. Once reached, it blocks new entries through the end of that UTC day.

Click **全部停止** to disable new orders. Orders already placed retain their attached exchange-side exits, and reconciliation and 48-hour exits continue while the demo keys are available. Keep the original demo account connected until those trades close. If you remove or replace its key before then, manage any remaining positions from that account in OKX.

## OKX live account

Under **设置 › 交易所 › OKX › 实盘**, save a live API key and passphrase. Enable **读取** in OKX and bind the key to the server's outbound IP. The connection rejects withdrawal permission, an unbound key, or a key whose permissions OKX does not report. Viewing balances, positions, open orders, recent fills, and tracked contract availability works with a read-only key. Individual contracts may still have restrictions at order time. Live and demo credentials are stored separately. The automatic trading bot is available only in **模拟盘**.

## OKX demo auto-bot (unified slots — `rule_top2` / `jev`, SL-only X2 & E1a)

Apply `scripts/migrate_jev_v3.sql` (in addition to `migrate_pick_slots.sql`) before using the unified demo auto-bot. The bot remains **OKX demo only (`env = 'demo'`)** and starts disabled (`jev_enabled = FALSE`), labeled **模拟盘联调（策略未验证）** on the **账户** (demo) and **设置** pages.

- **Order source (`order_source`)**: defaults to **`rule_top2`** (`规则前 2（默认）`, reading `rule_top2_picks` recorded on every decision even without a Jev key), with optional **`jev`** (`Jev`, reading `jev-v3` `picks`). Max 2 positions, 24h per-`(symbol, side)` cooldown, and daily loss stop count both auto sources together.
- **SL-only brackets (no exchange TP)**: both long and short entries are allowed on demo and always attach an exchange stop-loss (`tp_px = NULL`, no `tpTriggerPx`; trigger backfill queries `ordType = "conditional"` while legacy OCO trades still query `"oco"`). Orders are skipped if a valid SL cannot be computed.
  - **Long (X2)**: `SL = entry × 0.90` rounded toward entry (`ROUND_CEILING` to tick, so loss ≤ 10%) + live top-signal market close + 48h.
  - **Short (E1a)**: requires `last_price < ref_high` (frozen slot reference high; otherwise skipped with `above_ref_high`), `SL = min(ref_high, price × 1.20)` rounded down to tick (`> price`) + 48h (no top-signal exit).
- Live automatic trading is not enabled in this branch (`env = 'live'` remains manual confirmed orders only).

## Manual orders

Apply `scripts/migrate_manual_trade.sql` to an existing database before using manual trading. New installations receive the tables from `scripts/init_db.sql`. The rollback drops manual settings and the order audit log.

Manual trading starts disabled in both environments. Save a key with **读取** and **交易**, select the intended environment on **账户**, then confirm **开启** in **手动交易**. The defaults are a 20 USDT cap on combined positions and pending entry orders for each contract (**每个合约上限 USDT**), two distinct contracts with exposure, a maximum leverage of 1×, and a 10 USDT daily realized loss cap. New positions use isolated margin and require a stop-loss. Market fills can differ from the last price used for the preview. Fees, margin, and bracket outcomes shown in the preview are estimates.

Each preview expires after 60 seconds. Check the account environment, size, and stop-loss before confirming. The server rechecks the account, the switch and the limits before submitting the stored request. **实盘 · 真实资金** identifies the live confirmation. Signal links prefill the order form and still require a preview and confirmation. The latest environment explicitly selected through the account radio switch applies to signal links in that browser session.

**全部停止** disables new manual risk immediately, then attempts to cancel that environment’s pending entry orders. Existing positions and their TP/SL orders stay active. Entry cancellation and isolated position closure remain available while new manual risk is disabled. Removing or loosening a stop-loss requires the switch and risk checks. The demo automatic trading switch is separate.

If **操作记录** shows **结果未确认，请在 OKX 核对**, verify the order directly in OKX before creating another action. The server records the result and attempts a read-back after an ambiguous exchange response. If setting leverage fails before submission, the result says the order was never sent. Reconfirming the same preview cannot resend the request.
