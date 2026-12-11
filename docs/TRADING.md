# OKX demo automatic trading

Automatic trading starts disabled. Apply `scripts/migrate_trade_bot.sql` and then `scripts/migrate_demo_real_compare.sql` to an existing database before starting the updated API. Fresh installations receive the tables from `scripts/init_db.sql`.

Save an OKX demo API key with read and trade permissions under **设置 › 交易所 › OKX › 模拟盘**. Enable the consensus conditions you want to trade, then confirm **自动交易** in the demo settings. The settings default to 10% of available USDT per order, five open or pending bot trades and a daily loss limit of 3% of account equity.

The hourly consensus scan can open one trade per symbol for a new episode from an enabled condition in the current run. Backfills are excluded. When multiple conditions qualify for the same symbol, the first by condition ID gets the attempt. An existing OKX position on the contract blocks entry. Each signal gets one durable order ID and one submission attempt.

The bot uses 1× isolated market orders. It sizes down to the contract lot size and attaches take-profit at 10% and stop-loss at 5% from the last ticker price, rounded outward to the price tick. The **账户 › 自动交易记录** section compares fills and realized results with each condition’s historical bracket stats. Actual returns reflect the exchange fill and its reported realized P&L.

Every five minutes, the bot checks pending and open trades. It looks up uncertain submissions by client order ID and marks them failed if no order is found after ten minutes. It requests an exchange close after 48 hours and uses position history to record completed exits. For bracket exits, it uses the matched OKX OCO history’s TP/SL trigger and records the trigger price separately from the fill. If no trigger is available, it infers the reason from the fill. Liquidation and timed exits retain their existing rules. The bot also checks up to five previously unchecked exits from the last seven days per tick. Positions outside the bot are shown as **非自动仓位**.

A thin demo order book can trigger a bracket on a price spike that the live market never saw. The market order can then fill on the loss side of entry after a TP trigger, or on the profit side after an SL trigger. The account page flags these fills and shows demo funding from OKX position history in the P&L tooltip. Demo funding can differ from real-market funding.

**真实行情** replays the same entry and bracket using stored real OKX one-minute candles, beginning after the entry minute and stopping at the first trigger or after 48 hours. If both levels are hit in one candle, the replay counts a stop-loss. At expiry, it uses the final minute’s close once data reaches the deadline. If that minute is missing after ten minutes, it uses the latest available close at or before the deadline. Returns include 0.1% round-trip taker fees and exclude funding. Replay runs even when the bot is disabled or OKX is unavailable. **全部信号·真实行情** separately summarizes the standard 48-hour consensus outcome for recorded signals, including skipped orders.

The daily stop uses the sum of reported realized P&L for bot trades closed since midnight UTC, compared with current account equity. Once reached, it blocks new entries through the end of that UTC day.

Click **全部停止** to disable new orders. Orders already placed retain their attached exchange-side exits, and reconciliation and 48-hour exits continue while the demo keys are available. Keep the original demo account connected until those trades close. If you remove or replace its key before then, manage any remaining positions from that account in OKX.

## OKX live account (read-only)

Under **设置 › 交易所 › OKX › 实盘**, save a live API key and passphrase. Enable **读取** in OKX and bind the key to the server IP `162.35.36.135`. The connection rejects withdrawal permission, an unbound key, or a key whose permissions OKX does not report. A key that also has trading permission can be saved, but this connection never uses that permission.

On **账户**, select **实盘** to view balances, positions, open orders, fills from the past seven days, and the number of tracked perpetual contracts OKX lists as available to the account. Individual contracts may still have restrictions at order time. The live connection cannot place, amend or cancel orders. Automatic trading and its history are available only in **模拟盘**. The two environments store their credentials separately.
