# OKX demo automatic trading

Automatic trading starts disabled. Apply `scripts/migrate_trade_bot.sql` to an existing database before starting the updated API. Fresh installations receive the tables from `scripts/init_db.sql`.

Save an OKX demo API key with read and trade permissions under **设置 › 交易所 › OKX › 模拟盘**. Enable the consensus conditions you want to trade, then confirm **自动交易** in the demo settings. The settings default to 10% of available USDT per order, five open or pending bot trades and a daily loss limit of 3% of account equity.

The hourly consensus scan can open one trade per symbol for a new episode from an enabled condition in the current run. Backfills are excluded. When multiple conditions qualify for the same symbol, the first by condition ID gets the attempt. An existing OKX position on the contract blocks entry. Each signal gets one durable order ID and one submission attempt.

The bot uses 1× isolated market orders. It sizes down to the contract lot size and attaches take-profit at 10% and stop-loss at 5% from the last ticker price, rounded outward to the price tick. The **账户 › 自动交易记录** section compares fills and realized results with each condition’s historical bracket stats. Actual returns reflect the exchange fill and its reported realized P&L.

Every five minutes, the bot checks pending and open trades. It looks up uncertain submissions by client order ID and marks them failed if no order is found after ten minutes. It requests an exchange close after 48 hours and uses position history to record completed exits. Positions outside the bot are shown as **非自动仓位**.

The daily stop uses the sum of reported realized P&L for bot trades closed since midnight UTC, compared with current account equity. Once reached, it blocks new entries through the end of that UTC day.

Click **全部停止** to disable new orders. Orders already placed retain their attached exchange-side exits, and reconciliation and 48-hour exits continue while the demo keys are available. Keep the original demo account connected until those trades close. If you remove or replace its key before then, manage any remaining positions from that account in OKX.
