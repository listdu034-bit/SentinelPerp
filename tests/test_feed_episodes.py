"""Persist finished feed lag and stall episodes. The frame path stays observe-only."""

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from cryptofeed.defines import CANDLES, TRADES
from cryptofeed.symbols import Symbols

from backend.api.pipeline import collector_snapshot
from backend.api.schemas import PipelineCollector, TradeShardStatus
from backend.collector import trades
from backend.collector.cryptofeed_wrapper import (
    FEED_EPISODE_IN_FLIGHT,
    FEED_EPISODE_SHUTDOWN_TIMEOUT,
    FEED_EPISODE_WRITE_TIMEOUT,
    CryptofeedWrapper,
    PublicOKX,
)
from backend.config.settings import Settings

ROOT = Path(__file__).parents[1]
RECEIPT = 1_700_000_000.0


class Clock:
    def __init__(self, now=RECEIPT):
        self.now = now


def lag_feed():
    Symbols.set("OKX", {"BTC-USDT-PERP": "BTC-USDT-SWAP"}, {})
    feed = PublicOKX(symbols=["BTC-USDT-PERP"], channels=[CANDLES], timeout=30)
    feed._stall_process = "trades-0"
    return feed


def lag_connection(subscription=None):
    if subscription is None:
        subscription = {TRADES: ["BTC-USDT-SWAP"]}
    return SimpleNamespace(
        is_open=True,
        last_message=None,
        address="wss://ws.okx.com/ws/v5/public?token=secret",
        subscription=subscription,
        write=AsyncMock(),
        close=AsyncMock(),
    )


def trade_frame(inst_id, receipt, lag):
    ms = int(receipt * 1000 - lag * 1000)
    body = (
        '{"instId":"%s","tradeId":"1","px":"1","sz":"1","side":"buy","ts":"%s"}'
        % (inst_id, ms)
    )
    return (
        '{"arg":{"channel":"trades","instId":"%s"},"data":[%s]}' % (inst_id, body)
    )


def logged(mock, event):
    return [call for call in mock.call_args_list if call.args and call.args[0] == event]


def quiet_parent():
    async def parent(self, msg, conn, timestamp):
        return None

    return patch.object(PublicOKX.__bases__[0], "message_handler", parent)


def utc(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc)


def wrapper():
    return CryptofeedWrapper(
        Settings(_env_file=None),
        SimpleNamespace(),
        SimpleNamespace(),
        MagicMock(),
        MagicMock(),
    )


def ddl(sql):
    start = sql.index("CREATE TABLE IF NOT EXISTS feed_episodes")
    end = sql.index("COMMIT;", start)
    return sql[start:end]


def test_feed_episode_sql_matches_init_and_ci_picks_it_up():
    migration = (ROOT / "scripts/migrate_feed_episodes.sql").read_text()
    init = (ROOT / "scripts/init_db.sql").read_text()
    rollback = (ROOT / "scripts/rollback_feed_episodes.sql").read_text()
    ci = (ROOT / "ci/backend.sh").read_text()
    assert ddl(migration) == ddl(init)
    assert "PRIMARY KEY (started_at, process, label, kind)" in migration
    assert "INTERVAL '30 days'" in migration
    assert "INTERVAL '180 days'" in migration
    assert "if_not_exists => TRUE" in migration
    assert "idx_feed_episodes_process_started" in migration
    assert "lock_timeout = '2s'" in migration
    assert "quality_logs" not in migration
    assert rollback.count("DROP TABLE") == 1
    assert "DROP TABLE IF EXISTS feed_episodes" in rollback
    assert "migrate_feed_episodes" in ci
    assert "scripts/migrate_*.sql" in ci


async def test_normal_lag_end_calls_the_sink_once_with_the_clear_frame():
    feed = lag_feed()
    connection = lag_connection()
    rows = []
    feed.configure_stall_detection(
        Settings(_env_file=None), "trades-0", episode_sink=rows.append
    )
    try:
        feed._arm_stall(connection)
        with quiet_parent():
            await feed.message_handler(
                trade_frame("ETH-USDT-SWAP", RECEIPT, 6), connection, RECEIPT
            )
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 1, 8),
                connection,
                RECEIPT + 1,
            )
            assert rows == []
            await feed.message_handler(
                trade_frame("ETH-USDT-SWAP", RECEIPT + 4, 0.4),
                connection,
                RECEIPT + 4,
            )
            assert rows == []
            await feed.message_handler(
                trade_frame("LATE-USDT-SWAP", RECEIPT + 5, 0.2),
                connection,
                RECEIPT + 5,
            )
            assert rows == []
            await feed.message_handler(
                trade_frame("LATE-USDT-SWAP", RECEIPT + 6.1, 0.2),
                connection,
                RECEIPT + 6.1,
            )
        assert len(rows) == 1
        row = rows[0]
        assert row["kind"] == "lag"
        assert row["process"] == "trades-0"
        assert row["started_at"] == utc(RECEIPT)
        assert row["ended_at"] == utc(RECEIPT + 4)
        assert row["duration_seconds"] == pytest.approx(4)
        assert row["max_lag_seconds"] == pytest.approx(8)
        assert row["frames"] == 2
        assert row["catchup_frames"] == 1
        assert row["symbols_sample"] == ["ETH-USDT-SWAP", "BTC-USDT-SWAP"]
        assert row["first_symbol"] == "ETH-USDT-SWAP"
        assert row["reason"] is None
        assert row["channels"] == ["trades"]
        assert row["label"] == "wss://ws.okx.com/ws/v5/public#0 BTC-USDT-SWAP/1"
        assert "secret" not in row["label"]
    finally:
        await feed.shutdown()


async def test_resubscribe_lag_sends_reconnect_and_zero_catchup():
    feed = lag_feed()
    connection = lag_connection()
    rows = []
    feed._episode_sink = rows.append
    clock = Clock()
    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock.now,
            ),
            quiet_parent(),
        ):
            await feed.subscribe(connection)
            await asyncio.sleep(0)
            await feed.message_handler(
                trade_frame("ETH-USDT-SWAP", RECEIPT, 9), connection, RECEIPT
            )
            assert rows == []
            clock.now = RECEIPT + 6
            await feed.subscribe(connection)
            await asyncio.sleep(0)
        assert len(rows) == 1
        row = rows[0]
        assert row["kind"] == "lag"
        assert row["reason"] == "reconnect"
        assert row["catchup_frames"] == 0
        assert row["started_at"] == utc(RECEIPT)
        assert row["ended_at"] == utc(RECEIPT + 6)
        assert row["duration_seconds"] == pytest.approx(6)
        assert row["max_lag_seconds"] == pytest.approx(9)
        assert row["frames"] == 1
        assert row["first_symbol"] == "ETH-USDT-SWAP"
        assert row["symbols_sample"] == ["ETH-USDT-SWAP"]
        assert row["process"] == "trades-0"
    finally:
        await feed.shutdown()


async def test_stall_burst_end_sends_stall_seconds_and_burst_count():
    feed = lag_feed()
    connection = lag_connection()
    rows = []
    feed._episode_sink = rows.append
    try:
        feed._arm_stall(connection)
        state = connection._feed_stall
        state.stall_started = 1_000_000.0
        state.stalled = True
        feed._end_stall(connection, state, 1_000_012.0)
        feed._on_feed_frame(connection, 1_000_013.0)
        feed._on_feed_frame(connection, 1_000_014.0)
        assert rows == []
        feed._on_feed_frame(connection, 1_000_014.1)
        assert len(rows) == 1
        row = rows[0]
        assert row["kind"] == "stall"
        assert row["process"] == "trades-0"
        assert row["started_at"] == utc(1_000_000.0)
        assert row["ended_at"] == utc(1_000_012.0)
        assert row["duration_seconds"] == 12
        assert row["catchup_frames"] == 3
        assert row["reason"] is None
        assert row["max_lag_seconds"] is None
        assert row["frames"] is None
        assert row["symbols_sample"] is None
        assert row["first_symbol"] is None
        assert row["channels"] == ["trades"]
    finally:
        await feed.shutdown()


async def test_rearm_while_stalled_records_reconnect_and_logs_it():
    feed = lag_feed()
    connection = lag_connection()
    rows = []
    feed._episode_sink = rows.append
    clock = Clock(1_000_000.0)
    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock.now,
            ),
            patch("backend.collector.cryptofeed_wrapper.log.info") as info,
        ):
            feed._arm_stall(connection)
            state = connection._feed_stall
            state.stalled = True
            state.stall_started = clock.now - 9
            state.burst_open = False
            label = state.label
            clock.now += 4
            feed._arm_stall(connection)
        assert len(rows) == 1
        row = rows[0]
        assert row["kind"] == "stall"
        assert row["reason"] == "reconnect"
        assert row["catchup_frames"] is None
        assert row["started_at"] == utc(1_000_000.0 - 9)
        assert row["ended_at"] == utc(1_000_004.0)
        assert row["duration_seconds"] == pytest.approx(13)
        assert row["label"] == label
        assert "secret" not in row["label"]
        assert connection._feed_stall.stalled is False
        ended = logged(info, "feed_connection_stall_ended")
        assert len(ended) == 1
        assert ended[0].kwargs["reason"] == "reconnect"
        assert ended[0].kwargs["stall_seconds"] == pytest.approx(13)
        assert ended[0].kwargs["burst_messages"] is None
    finally:
        await feed.shutdown()


async def test_rearm_during_a_burst_keeps_the_normal_stall_end():
    feed = lag_feed()
    connection = lag_connection()
    rows = []
    feed._episode_sink = rows.append
    clock = Clock(1_000_000.0)
    try:
        with patch(
            "backend.collector.cryptofeed_wrapper.time",
            side_effect=lambda: clock.now,
        ):
            feed._arm_stall(connection)
            state = connection._feed_stall
            state.burst_open = True
            state.stalled = False
            state.stall_started = clock.now - 5
            state.burst_stall_seconds = 5
            state.burst_count = 2
            feed._arm_stall(connection)
        assert len(rows) == 1
        assert rows[0]["kind"] == "stall"
        assert rows[0]["reason"] is None
        assert rows[0]["catchup_frames"] == 2
        assert rows[0]["duration_seconds"] == 5
    finally:
        await feed.shutdown()


async def test_no_sink_still_logs_lag_and_stall_ends():
    feed = lag_feed()
    connection = lag_connection()
    clock = Clock()
    assert feed._episode_sink is None
    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock.now,
            ),
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.info") as info,
        ):
            feed._arm_stall(connection)
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 6), connection, RECEIPT
            )
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 1, 0.2),
                connection,
                RECEIPT + 1,
            )
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 4, 0.2),
                connection,
                RECEIPT + 4,
            )
            assert len(logged(info, "feed_connection_lag_ended")) == 1
            state = connection._feed_stall
            state.stalled = True
            state.stall_started = clock.now - 3
            state.burst_open = False
            clock.now += 1
            feed._arm_stall(connection)
        ended = logged(info, "feed_connection_stall_ended")
        assert len(ended) == 1
        assert ended[0].kwargs["reason"] == "reconnect"
    finally:
        await feed.shutdown()


async def test_wrapper_sink_fails_times_out_and_drops(monkeypatch):
    assert FEED_EPISODE_WRITE_TIMEOUT == 5
    assert FEED_EPISODE_IN_FLIGHT == 50
    owner = wrapper()
    row = {"kind": "lag", "label": "wss://example#0"}

    async def fail(ignored):
        raise RuntimeError("db down")

    owner.database.insert_feed_episode = fail
    with patch("backend.collector.cryptofeed_wrapper.log.warning") as warning:
        owner.submit_feed_episode(row)
        await asyncio.gather(*tuple(owner._episode_writes))
    assert owner.feed_episodes_written == 0
    assert owner.feed_episode_write_failures == 1
    failed = logged(warning, "feed_episode_write_failed")
    assert len(failed) == 1
    assert failed[0].kwargs["kind"] == "lag"
    assert failed[0].kwargs["label"] == "wss://example#0"
    assert failed[0].kwargs["error_type"] == "RuntimeError"

    async def hang(ignored):
        await asyncio.Event().wait()

    owner.database.insert_feed_episode = hang
    monkeypatch.setattr(
        "backend.collector.cryptofeed_wrapper.FEED_EPISODE_WRITE_TIMEOUT", 0.1
    )
    with patch("backend.collector.cryptofeed_wrapper.log.warning") as warning:
        owner.submit_feed_episode(row)
        await asyncio.gather(*tuple(owner._episode_writes))
    assert owner.feed_episode_write_failures == 2
    assert logged(warning, "feed_episode_write_failed")[-1].kwargs["error_type"] == (
        "TimeoutError"
    )

    monkeypatch.setattr(
        "backend.collector.cryptofeed_wrapper.FEED_EPISODE_WRITE_TIMEOUT", 5
    )
    release = asyncio.Event()

    async def block(ignored):
        await release.wait()

    owner.database.insert_feed_episode = block
    for _ in range(FEED_EPISODE_IN_FLIGHT):
        owner.submit_feed_episode(row)
    assert len(owner._episode_writes) == FEED_EPISODE_IN_FLIGHT
    assert owner.feed_episodes_dropped == 0
    owner.submit_feed_episode(row)
    assert owner.feed_episodes_dropped == 1
    assert owner.feed_episode_write_failures == 2
    assert len(owner._episode_writes) == FEED_EPISODE_IN_FLIGHT
    release.set()
    await asyncio.gather(*tuple(owner._episode_writes))
    assert owner.feed_episodes_written == FEED_EPISODE_IN_FLIGHT


async def test_shutdown_cancels_a_stuck_insert_without_waiting(monkeypatch):
    assert FEED_EPISODE_SHUTDOWN_TIMEOUT == 2
    monkeypatch.setattr(
        "backend.collector.cryptofeed_wrapper.FEED_EPISODE_SHUTDOWN_TIMEOUT", 0
    )
    owner = wrapper()

    async def hang(ignored):
        await asyncio.Event().wait()

    owner.database.insert_feed_episode = hang
    owner.submit_feed_episode({"kind": "stall", "label": "x"})
    pending = tuple(owner._episode_writes)
    await owner._drain_episode_writes()
    assert len(pending) == 1
    assert pending[0].cancelled()
    assert owner.feed_episodes_written == 0


async def test_episode_counters_are_in_shard_and_collector_status(monkeypatch):
    owner = wrapper()
    owner.feed_episodes_written = 4
    owner.feed_episode_write_failures = 2
    owner.feed_episodes_dropped = 1
    status = owner.connection_status()
    assert status["feed_episodes_written"] == 4
    assert status["feed_episode_write_failures"] == 2
    assert status["feed_episodes_dropped"] == 1
    encoded = json.loads(json.dumps(status))
    assert encoded["feed_episodes_written"] == 4
    snapshot = collector_snapshot(
        {
            "feed_connections": status["feed_connections"],
            "feed_episodes_written": 4,
            "feed_episode_write_failures": 2,
            "feed_episodes_dropped": 1,
        },
        -2,
    )
    assert snapshot.feed_connections == []
    PipelineCollector.model_validate(
        {
            "feed_episodes_written": 4,
            "feed_episode_write_failures": 2,
            "feed_episodes_dropped": 1,
        }
    )
    TradeShardStatus.model_validate(
        {
            "shard_index": 0,
            "stale": False,
            "feed_episodes_written": 4,
            "feed_episode_write_failures": 2,
            "feed_episodes_dropped": 1,
        }
    )

    captured = {}

    async def eval_script(script, nkeys, *args):
        captured["payload"] = json.loads(args[3])
        return 1

    shard = SimpleNamespace(
        diagnostics=SimpleNamespace(snapshot_interval=lambda: None),
        connection_status=lambda: {
            "event_loop": "asyncio",
            "loop_health": {},
            "trade_ingest_mode": "batch",
            "pending_writes": 0,
            "write_backpressure": {},
            "trade_dedup": {},
            "source_rows_inserted": 0,
            "source_rows_duplicate": 0,
            "feed_connections": [],
            "feed_episodes_written": status["feed_episodes_written"],
            "feed_episode_write_failures": status["feed_episode_write_failures"],
            "feed_episodes_dropped": status["feed_episodes_dropped"],
        },
        symbols=set(),
        subscribed_reference_symbols=set(),
        last_message={},
    )
    redis_owner = SimpleNamespace(
        holds_lease=lambda: True,
        key="collector:trades:owner:0",
        value="holder",
        holder="holder",
        identity={"started_at": 1.0},
    )
    symbols = SimpleNamespace(state="fresh", updated_at=1.0)
    redis = SimpleNamespace(connection=lambda: SimpleNamespace(eval=eval_script))
    recorded = []

    def info(event, **kwargs):
        recorded.append((event, kwargs))
        raise asyncio.CancelledError

    monkeypatch.setattr(trades.log, "info", info)
    with pytest.raises(asyncio.CancelledError):
        await trades.heartbeat(redis, shard, redis_owner, symbols, 0, 2)
    assert recorded[0][0] == "trade_shard_status"
    assert recorded[0][1]["feed_episodes_written"] == 4
    assert recorded[0][1]["feed_episode_write_failures"] == 2
    assert recorded[0][1]["feed_episodes_dropped"] == 1
    assert captured["payload"]["feed_episodes_written"] == 4
    assert captured["payload"]["feed_episode_write_failures"] == 2
    assert captured["payload"]["feed_episodes_dropped"] == 1
