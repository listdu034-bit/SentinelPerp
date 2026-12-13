"""Paced public OKX reads and persistence for the daily top warning."""

import asyncio
import logging
from dataclasses import astuple
from datetime import datetime, timezone

from aiohttp import ClientError, ClientSession, ClientTimeout

from backend.opportunities.top_warning import (
    DAY,
    HISTORY_DAYS,
    LISTING_DAYS,
    LOW_DAYS,
    RATIO_DAYS,
    REPEAT_DAYS,
    Candle,
    evaluate,
    from_ms,
    latest_bar,
    positive,
    pump,
)

log = logging.getLogger(__name__)
LOCK = 420215
METRICS = (
    "long-short-account-ratio-contract",
    "long-short-position-ratio-contract-top-trader",
)
EXCLUDED = {"BTC-USDT-SWAP", "ETH-USDT-SWAP"}
UPSERT = """
INSERT INTO top_warning_days
    (bar_open, symbol, close, low30, ls, ls_min, tp, tp_max,
     status, red, first, fetched_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
ON CONFLICT (bar_open, symbol) DO UPDATE
SET close=EXCLUDED.close, low30=EXCLUDED.low30, ls=EXCLUDED.ls, ls_min=EXCLUDED.ls_min,
    tp=EXCLUDED.tp, tp_max=EXCLUDED.tp_max, status=EXCLUDED.status, red=EXCLUDED.red,
    first=EXCLUDED.first, fetched_at=EXCLUDED.fetched_at
WHERE top_warning_days.status = 'insufficient' OR EXCLUDED.status = 'ready'
"""
FINISH = """
UPDATE top_warning_runs
SET finished_at=$2, status=$3, symbols=$4, pump_count=$5, red_count=$6,
    failures=$7, error=$8
WHERE id=$1
"""


class PublicOKX:
    def __init__(self, session, base_url):
        self.session = session
        self.base_url = base_url.rstrip("/")
        self.next_request = 0.0
        self.requests = 0

    async def get(self, path, **params):
        loop = asyncio.get_running_loop()
        for delay in (2, 4, 8):
            await asyncio.sleep(max(0, self.next_request - loop.time()))
            self.next_request = loop.time() + 0.25
            self.requests += 1
            async with self.session.get(
                self.base_url + path, params=params, allow_redirects=False
            ) as response:
                if response.status != 429:
                    response.raise_for_status()
                    body = await response.json()
                    if body["code"] == "0":
                        return body["data"]
                    if body["code"] != "50011":
                        raise ValueError(f"OKX code {body['code']}")
            self.next_request = loop.time() + delay
        raise ValueError("OKX rate limit (429 or 50011)")

    async def candles(self, symbol, backfill, now):
        endpoint = "history-candles" if backfill else "candles"
        rows = await self.get(
            f"/api/v5/market/{endpoint}",
            instId=symbol,
            bar="1D",
            limit="100" if backfill else "45",
        )
        return {
            stamp: Candle(positive(row[4]), positive(row[3]))
            for row in rows
            if row[8] == "1" and (stamp := from_ms(row[0])) + DAY <= now
        }

    async def ratios(self, symbol, metric, start, end):
        rows = await self.get(
            f"/api/v5/rubik/stat/contracts/{metric}",
            instId=symbol,
            period="1D",
            limit="100",
            begin=str(int(start.timestamp() * 1000) - 1),
            end=str(int(end.timestamp() * 1000) + 1),
        )
        return {
            stamp: positive(value)
            for raw_stamp, value in rows
            if start <= (stamp := from_ms(raw_stamp)) <= end
        }


async def collect(client, catalog, bar_open, now, backfill, previous):
    symbols = pump_count = red_count = 0
    rows, errors, non_pumps = [], [], []
    for symbol, listed in sorted(catalog.items()):
        if symbol in EXCLUDED or listed > bar_open - LISTING_DAYS * DAY:
            continue
        symbols += 1
        try:
            candles = await client.candles(symbol, backfill, now)
        except (
            ClientError,
            TimeoutError,
            ValueError,
            TypeError,
            IndexError,
            KeyError,
        ) as exc:
            errors.append(f"{symbol} candles ({type(exc).__name__})")
            continue
        count = HISTORY_DAYS + REPEAT_DAYS if backfill else 1
        pumps = []
        missing = False
        for offset in reversed(range(count)):
            stamp = bar_open - offset * DAY
            # Earlier candles are expected to be absent before listing.
            if stamp - LOW_DAYS * DAY < listed:
                continue
            try:
                state = pump(stamp, listed, candles)
            except KeyError:
                missing = True
                continue
            if state:
                pumps.append((stamp, *state))
            elif not backfill or offset < HISTORY_DAYS:
                non_pumps.append((stamp, symbol))
        if missing:
            errors.append(f"{symbol} missing confirmed candles")
        if not pumps:
            continue

        start = pumps[0][0] - (RATIO_DAYS - 1) * DAY
        end = pumps[-1][0]
        ratios = []
        for metric in METRICS:
            try:
                ratios.append(await client.ratios(symbol, metric, start, end))
            except (
                ClientError,
                TimeoutError,
                ValueError,
                TypeError,
                IndexError,
                KeyError,
            ) as exc:
                errors.append(f"{symbol} {metric} ({type(exc).__name__})")
                ratios.append({})
        retail, top = ratios
        reds = previous.get(symbol, set()).copy()
        for stamp, close, low30 in pumps:
            signal = evaluate(stamp, now, retail, top, reds)
            if signal.red:
                reds.add(stamp)
            if any(
                stamp - offset * DAY not in series
                for series in ratios
                for offset in range(RATIO_DAYS)
            ):
                errors.append(f"{symbol} {stamp.date()} missing ratio rows")
            if stamp < bar_open - (HISTORY_DAYS - 1) * DAY:
                continue
            pump_count += 1
            red_count += signal.red
            rows.append((stamp, symbol, close, low30, *astuple(signal), now))
    return rows, non_pumps, (symbols, pump_count, red_count), errors


async def run_daily(db, load_catalog, base_url, *, now=None):
    now = now or datetime.now(timezone.utc)
    bar_open = latest_bar(now)
    last = await db.fetchrow(
        """SELECT status, backfill FROM top_warning_runs
           WHERE bar_open=$1 ORDER BY id DESC LIMIT 1""",
        bar_open,
    )
    if last and last["status"] == "ok":
        return
    backfill = (
        last["backfill"]
        if last
        else not await db.fetchval("""
        SELECT EXISTS (SELECT 1 FROM top_warning_days)
            OR EXISTS (SELECT 1 FROM top_warning_runs WHERE backfill AND status='ok')
    """)
    )
    run_id = await db.fetchval(
        """INSERT INTO top_warning_runs (bar_open, started_at, status, backfill)
           VALUES ($1,$2,'running',$3) RETURNING id""",
        bar_open,
        now,
        backfill,
    )
    counts = (0, 0, 0)
    try:
        catalog = await load_catalog()
        if not catalog:
            raise ValueError("crypto catalog unavailable")
        previous = {}
        if not backfill:
            for row in await db.fetch(
                """SELECT bar_open, symbol FROM top_warning_days
                   WHERE red AND bar_open >= $1 AND bar_open < $2""",
                bar_open - REPEAT_DAYS * DAY,
                bar_open,
            ):
                previous.setdefault(row["symbol"], set()).add(row["bar_open"])
        async with ClientSession(
            timeout=ClientTimeout(total=10), trust_env=False
        ) as session:
            rows, non_pumps, counts, errors = await collect(
                PublicOKX(session, base_url),
                catalog,
                bar_open,
                now,
                backfill,
                previous,
            )
        if errors:
            log.warning(
                "top_warning partial bar=%s failures=%s sample=%s",
                bar_open,
                len(errors),
                errors[:5],
            )
        async with db.transaction():
            if non_pumps:
                bars, symbols = zip(*non_pumps)
                await db.execute(
                    """DELETE FROM top_warning_days d
                       USING unnest($1::timestamptz[], $2::text[]) p(bar_open, symbol)
                       WHERE d.bar_open=p.bar_open AND d.symbol=p.symbol""",
                    bars,
                    symbols,
                )
            await db.executemany(UPSERT, rows)
            await db.execute(
                FINISH,
                run_id,
                datetime.now(timezone.utc),
                "partial" if errors else "ok",
                *counts,
                len(errors),
                "; ".join(errors[:20]) or None,
            )
    except asyncio.CancelledError:
        await db.execute(
            FINISH,
            run_id,
            datetime.now(timezone.utc),
            "failed",
            *counts,
            1,
            "cancelled",
        )
        raise
    except Exception:
        log.exception("top_warning run failed bar=%s", bar_open)
        await db.execute(
            FINISH,
            run_id,
            datetime.now(timezone.utc),
            "failed",
            *counts,
            1,
            "run failed; see API log",
        )
