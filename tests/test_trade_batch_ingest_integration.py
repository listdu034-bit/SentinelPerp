"""Replay identical OKX trades through both collectors and the real SQL writer."""

import asyncio
import json
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest
import uvloop
from cryptofeed.symbols import Symbols

from backend.collector.cryptofeed_wrapper import CryptofeedWrapper
from backend.collector.deduplication import DeduplicationEngine
from backend.collector.quality_monitor import QualityMonitor
from backend.config.settings import Settings
from backend.storage.models import Trade
from backend.storage.timescale_client import TimescaleClient

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Dedicated TimescaleDB required"
)


class RecordedRedis:
    def __init__(self):
        self.seen_keys = set()
        self.dedup_calls = 0
        self.publications = defaultdict(list)
        self.latest = {}

    async def seen(self, token):
        self.dedup_calls += 1
        return token in self.seen_keys

    async def mark_seen(self, token, ttl):
        self.dedup_calls += 1
        self.seen_keys.add(token)

    async def set_latest(self, kind, event):
        assert kind == "trade"
        self.publications[event.symbol].append(event)
        previous = self.latest.get(event.symbol)
        if previous is None or previous.time <= event.time:
            self.latest[event.symbol] = event


@pytest.mark.parametrize(
    ("loop_factory", "event_loop"),
    [(asyncio.new_event_loop, "asyncio"), (uvloop.new_event_loop, "uvloop")],
)
@pytest.mark.parametrize("fast_path", [False, True])
def test_recorded_callbacks_have_equivalent_durable_and_published_results(
    loop_factory, event_loop, fast_path, monkeypatch
):
    minute = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    repaired = minute - timedelta(minutes=1)
    preexisting = minute - timedelta(minutes=16)
    within_seed = minute - timedelta(minutes=3)

    normal = [
        (index % 3, str(index // 3 + 1), minute + timedelta(milliseconds=index))
        for index in range(75)
    ]
    callbacks = [
        (0, "0", repaired),
        normal[0],
        normal[0],  # In-flight duplicate.
        *normal[1:],
        (1, "opaque-id", minute + timedelta(seconds=1)),
        (1, "0", preexisting),  # Below max, rejected by the primary key.
        (1, "00", minute + timedelta(seconds=2)),  # Below max, actually inserted.
        (2, None, minute + timedelta(seconds=2)),  # Model validation.
        (3, "1", minute + timedelta(seconds=3)),  # Reference interval.
        *normal[-50:],  # Reconnect re-push, with original source timestamps.
    ]

    async def replay(mode):
        settings = Settings(
            _env_file=None,
            database_url=os.environ["TEST_DATABASE_URL"],
            collector_event_loop="asyncio",
            trade_ingest_mode=mode,
            trade_fast_path=mode == "batch" and fast_path,
            dedup_mode="dual",
            batch_size=8 if mode == "batch" else 16,
            batch_flush_seconds=0.01,
            buffer_max_size=8 if mode == "batch" else 10_000,
            db_pool_min_size=1,
            db_pool_size=3,
        )
        db = TimescaleClient(settings)
        redis = RecordedRedis()
        quality = QualityMonitor(settings, db, redis)
        owner = CryptofeedWrapper(
            settings, db, redis, DeduplicationEngine(settings, redis), quality
        )
        symbols = [f"BATCH{uuid4().hex}-{index}-USDT-SWAP" for index in range(4)]
        observed = defaultdict(list)
        issues = []

        async def issue(kind, symbol, problem, details):
            issues.append((kind, symbols.index(symbol), problem, details))

        def observe(event):
            observed[event.symbol].append(event)

        def normalize_events(events):
            return [
                [event.model_dump(exclude={"symbol"}) for event in events[symbol]]
                for symbol in symbols
            ]

        quality.issue = issue
        owner.completeness = SimpleNamespace(
            observe_trade=observe, counts={}, enabled_status=dict
        )
        await db.connect()
        try:
            async with db.transaction() as conn:
                await conn.execute(
                    "INSERT INTO trade_repaired_minutes(time,symbol) VALUES($1,$2)",
                    repaired,
                    symbols[0],
                )
                await conn.execute(
                    "INSERT INTO collection_modes(symbol, mode, valid_from) "
                    "VALUES($1,'reference',$2)",
                    symbols[3],
                    minute,
                )
            await owner.refresh_collection_modes()
            await db.insert_batch(
                [
                    Trade(
                        symbol=symbols[index],
                        time=timestamp,
                        receipt_timestamp=timestamp + timedelta(seconds=0.25),
                        trade_id="0",
                        price=Decimal("100.125"),
                        quantity=Decimal("3.75"),
                        side="sell",
                    )
                    for index, timestamp in [(1, preexisting), (2, within_seed)]
                ]
            )
            db.inserted_rows = 0
            if mode == "batch":
                await owner._start_trade_batch(set(symbols) - owner.reference_symbols)
                assert not owner.trade_dedup.seed_failed
                assert owner.trade_dedup.seed_rows == 1
                assert list(owner.trade_dedup.symbols[symbols[2]].order) == ["0"]
            if settings.trade_fast_path:
                monkeypatch.setattr(Symbols, "data", {})
                Symbols.set(
                    "OKX", {s.replace("-SWAP", "-PERP"): s for s in symbols}, {}
                )
                owner.rest = object()
                feed = owner._build_feed(set(symbols))
                owner.rest = None
            try:
                for index, identity, timestamp in callbacks:
                    source = SimpleNamespace(
                        symbol=symbols[index],
                        id=identity,
                        timestamp=timestamp.timestamp(),
                        price=Decimal("100.125"),
                        amount=Decimal("3.75"),
                        side="buy" if index % 2 == 0 else "sell",
                        raw={"count": 1},
                    )
                    receipt = timestamp.timestamp() + 0.25
                    if settings.trade_fast_path:
                        frame = {
                            "arg": {"channel": "trades", "instId": source.symbol},
                            "data": [
                                {
                                    "instId": source.symbol,
                                    "tradeId": identity,
                                    "px": str(source.price),
                                    "sz": str(source.amount),
                                    "side": source.side,
                                    "count": "1",
                                    "ts": str(round(timestamp.timestamp() * 1000)),
                                }
                            ],
                        }
                        await feed.message_handler(
                            json.dumps(frame, separators=(",", ":")), None, receipt
                        )
                    else:
                        await owner.on_trade(source, receipt)
            finally:
                await owner.close()

            async with db.transaction() as conn:
                raw = await conn.fetch(
                    "SELECT * FROM trades WHERE symbol=ANY($1::text[]) "
                    "ORDER BY time,trade_id",
                    symbols,
                )
                rolled = await conn.fetch(
                    "SELECT * FROM trade_notional_1m WHERE symbol=ANY($1::text[]) "
                    "ORDER BY time",
                    symbols,
                )

            def normalize_records(records):
                return [
                    [
                        dict(record) | {"symbol": index}
                        for record in records
                        if record["symbol"] == symbol
                    ]
                    for index, symbol in enumerate(symbols)
                ]

            assert ("trade", 2, "validation") in [item[:3] for item in issues]
            assert quality.metrics[symbols[3]]["received"] == 0
            assert (
                len(redis.publications[symbols[0]]) == 26
            )  # Includes repaired minute.
            assert not any(record["time"] == repaired for record in raw)
            assert not any(record["symbol"] == symbols[3] for record in rolled)
            assert redis.dedup_calls > 0 if mode == "legacy" else redis.dedup_calls == 0
            status = owner.connection_status()
            assert status["event_loop"] == event_loop
            assert status["source_rows_inserted"] == 78
            assert status["source_rows_duplicate"] == 2
            assert owner.dedup.statistics()["duplicates"] == 51
            if mode == "batch":
                assert status["write_backpressure"]["pause_count"] > 0
                assert not status["write_backpressure"]["paused"]
                assert status["trade_dedup"]["below_max_to_pk"] == 2
                assert status["trade_dedup"]["below_max_inserted"] == 1
                assert status["trade_dedup"]["below_max_conflict"] == 1
            return (
                normalize_records(raw),
                normalize_records(rolled),
                normalize_events(redis.publications),
                normalize_events(
                    {symbol: [redis.latest[symbol]] for symbol in symbols}
                ),
                normalize_events(observed),
                [item[:3] for item in issues] if fast_path else issues,
                status["source_rows_inserted"],
                status["source_rows_duplicate"],
            )
        finally:
            try:
                async with db.transaction() as conn:
                    for table in (
                        "trades",
                        "trade_notional_1m",
                        "trade_repaired_minutes",
                        "collection_modes",
                    ):
                        await conn.execute(
                            f"DELETE FROM {table} WHERE symbol=ANY($1::text[])", symbols
                        )
            finally:
                await db.close()

    async def compare():
        assert await replay("legacy") == await replay("batch")

    asyncio.run(compare(), loop_factory=loop_factory)
