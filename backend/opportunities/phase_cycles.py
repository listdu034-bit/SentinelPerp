"""Rebuild the cycle library from persisted daily observations."""

from itertools import batched, groupby, pairwise

from backend.opportunities.top_warning import DAY

SNAPSHOTS = (
    ("l", ("vol_x", "oi_vs_launch", "ls", "ls_pre", "tp", "tp_pre", "fund_1d")),
    ("p", ("price_x", "oi_vs_launch", "vol_x", "ls", "tp", "fund_1d")),
    ("d", ("drawdown", "oi_vs_peak", "ls", "tp")),
)
COLUMNS = (
    "symbol",
    "launch_bar",
    "base",
    "peak_bar",
    "peak_close",
    "peak_x",
    "days_to_peak",
    "first_pullback_bar",
    "first_decline_bar",
    "max_drawdown",
    "end_bar",
    "end_reason",
    "status",
    "doubled",
    "days",
    *(f"{prefix}_{column}" for prefix, columns in SNAPSHOTS for column in columns),
)
INSERT = f"""
INSERT INTO phase_cycles ({", ".join(COLUMNS)})
VALUES ({", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))})
"""


def derive_cycles(symbol, rows, *, step=DAY, allow_gaps=False):
    successors = {a["bar_open"]: b for a, b in pairwise(rows)} if allow_gaps else {}
    by_bar = {row["bar_open"]: row for row in rows}
    cycles = {}
    for row in rows:
        launch = row["launch_bar"]
        if launch is not None:
            cycles.setdefault(launch, []).append(row)
    for launch, members in cycles.items():
        launch_row = by_bar.get(launch)
        if launch_row is None or launch_row["launch_bar"] != launch:
            continue
        last = members[-1]
        base = launch_row["base"]
        peak_bar, peak_close = last["peak_bar"], last["peak_close"]
        pullback = next((row for row in members if row["phase"] == "pullback"), None)
        decline = next((row for row in members if row["phase"] == "decline"), None)
        end = (
            successors.get(last["bar_open"])
            if allow_gaps
            else by_bar.get(last["bar_open"] + step)
        )
        # A missing candle cannot establish how the cycle ended.
        end_bar = end["bar_open"] if end and end["close"] is not None else None
        end_reason = (
            ("base" if end["close"] <= 1.1 * base else "time") if end_bar else None
        )
        values = (
            symbol,
            launch,
            base,
            peak_bar,
            peak_close,
            peak_close / base,
            (peak_bar - launch) // step,
            pullback["bar_open"] if pullback else None,
            decline["bar_open"] if decline else None,
            min(row["drawdown"] for row in members),
            end_bar,
            end_reason,
            "closed" if end_bar else "open",
            last["doubled"],
            last["day_in_cycle"],
        )
        snapshots = (
            launch_row,
            by_bar.get(peak_bar),
            decline,
        )
        yield (
            *values,
            *(
                row[column] if row and row["status"] == "ready" else None
                for row, (_, columns) in zip(snapshots, SNAPSHOTS, strict=True)
                for column in columns
            ),
        )


async def rebuild_cycles(db, symbols=None):
    async with db.transaction():
        if symbols is None:
            # Include expired symbols so their stale cycle rows are removed too.
            symbols = [
                row["symbol"]
                for row in await db.fetch(
                    "SELECT symbol FROM phase_days UNION "
                    "SELECT symbol FROM phase_cycles ORDER BY symbol"
                )
            ]
        for batch in batched(symbols, 20):
            rows = await db.fetch(
                "SELECT * FROM phase_days WHERE symbol=ANY($1::text[]) "
                "ORDER BY symbol, bar_open",
                batch,
            )
            await db.execute(
                "DELETE FROM phase_cycles WHERE symbol=ANY($1::text[])", batch
            )
            await db.executemany(
                INSERT,
                (
                    cycle
                    for symbol, group in groupby(rows, key=lambda row: row["symbol"])
                    for cycle in derive_cycles(symbol, list(group))
                ),
            )
