"""Per-connection trade lag. Observe only; no reconnect and no new task."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from cryptofeed.defines import CANDLES, L2_BOOK, OPEN_INTEREST, TRADES
from cryptofeed.symbols import Symbols
from pydantic import ValidationError

from backend.api.pipeline import collector_snapshot
from backend.collector import trades
from backend.collector.cryptofeed_wrapper import CryptofeedWrapper, PublicOKX
from backend.config.settings import Settings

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


def trade_ms(receipt, lag):
    return int(receipt * 1000 - lag * 1000)


def trade_frame(inst_id, receipt, lag, extra=()):
    """One compact trades frame. `extra` is more (inst_id, lag) rows after the first."""
    rows = [(inst_id, trade_ms(receipt, lag)), *extra]
    body = ",".join(
        '{"instId":"%s","tradeId":"%s","px":"1","sz":"1","side":"buy","ts":"%s"}'
        % (symbol, index, ms)
        for index, (symbol, ms) in enumerate(rows, start=1)
    )
    return '{"arg":{"channel":"trades","instId":"%s"},"data":[%s]}' % (inst_id, body)


def logged(mock, event):
    return [call for call in mock.call_args_list if call.args and call.args[0] == event]


def quiet_parent():
    async def parent(self, msg, conn, timestamp):
        return None

    return patch.object(PublicOKX.__bases__[0], "message_handler", parent)


async def test_lag_below_the_threshold_updates_the_reading_and_does_not_open():
    feed = lag_feed()
    connection = lag_connection()
    try:
        feed._arm_stall(connection)
        assert connection._feed_stall.tracks_trades is True
        assert connection._feed_stall.trade_channel_check is False
        with (
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 4.9), connection, RECEIPT
            )
        state = connection._feed_stall
        assert state.trade_lag_seconds == pytest.approx(4.9)
        assert state.trade_lag_max_seconds == pytest.approx(4.9)
        assert state.lag_episodes_total == 0
        assert state.lag_active is False
        assert logged(warning, "feed_connection_lagging") == []
    finally:
        await feed.shutdown()


async def test_lag_at_the_threshold_opens_one_episode_for_many_frames():
    feed = lag_feed()
    connection = lag_connection()
    try:
        feed._arm_stall(connection)
        with (
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            for offset, lag in ((0, 5), (1, 8), (2, 6)):
                await feed.message_handler(
                    trade_frame("ETH-USDT-SWAP", RECEIPT + offset, lag),
                    connection,
                    RECEIPT + offset,
                )
        opened = logged(warning, "feed_connection_lagging")
        assert len(opened) == 1
        assert opened[0].kwargs["process"] == "trades-0"
        assert opened[0].kwargs["lag_seconds"] == pytest.approx(5)
        assert opened[0].kwargs["symbol"] == "ETH-USDT-SWAP"
        assert "secret" not in opened[0].kwargs["label"]
        state = connection._feed_stall
        assert state.lag_episodes_total == 1
        assert state.lag_active is True
        assert state.lag_frames == 3
        assert state.lag_max == pytest.approx(8)
        assert state.last_lag_episode_at == RECEIPT
    finally:
        await feed.shutdown()


async def test_clear_frame_ends_the_episode_and_counts_the_two_second_catchup():
    feed = lag_feed()
    connection = lag_connection()
    symbols = [f"S{index}-USDT-SWAP" for index in range(6)]
    lags = (6, 7, 6, 6, 6, 9)
    try:
        feed._arm_stall(connection)
        with (
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.info") as info,
        ):
            for index, (symbol, lag) in enumerate(zip(symbols, lags)):
                await feed.message_handler(
                    trade_frame(symbol, RECEIPT + index, lag),
                    connection,
                    RECEIPT + index,
                )
            await feed.message_handler(
                trade_frame(symbols[0], RECEIPT + 6, 6), connection, RECEIPT + 6
            )
            assert connection._feed_stall.lag_frames == 7
            assert len(connection._feed_stall.lag_symbols) == 5
            await feed.message_handler(
                trade_frame(symbols[0], RECEIPT + 10, 0.4), connection, RECEIPT + 10
            )
            assert logged(info, "feed_connection_lag_ended") == []
            assert connection._feed_stall.lag_active is False
            for stamp in (RECEIPT + 10.5, RECEIPT + 11.5, RECEIPT + 12):
                await feed.message_handler(
                    trade_frame("LATE-USDT-SWAP", stamp, 0.2), connection, stamp
                )
            assert logged(info, "feed_connection_lag_ended") == []
            await feed.message_handler(
                trade_frame("LATE-USDT-SWAP", RECEIPT + 12.5, 0.2),
                connection,
                RECEIPT + 12.5,
            )
        ended = logged(info, "feed_connection_lag_ended")
        assert len(ended) == 1
        assert ended[0].kwargs["process"] == "trades-0"
        assert ended[0].kwargs["duration_seconds"] == pytest.approx(10)
        assert ended[0].kwargs["max_lag_seconds"] == pytest.approx(9)
        assert ended[0].kwargs["frames"] == 7
        assert ended[0].kwargs["symbols_sample"] == symbols[:5]
        assert ended[0].kwargs["catchup_frames"] == 3
        assert "reason" not in ended[0].kwargs
        state = connection._feed_stall
        assert state.lag_episodes_total == 1
        assert state.max_lag_episode_seconds == pytest.approx(10)
        assert state.last_lag_episode_max_seconds == pytest.approx(9)
        assert state.last_lag_episode_at == RECEIPT
        assert state.trade_lag_max_seconds == pytest.approx(9)
        assert state.trade_lag_seconds == pytest.approx(0.2)
        assert state.lag_symbols is None
        assert state.lag_catchup is False
    finally:
        await feed.shutdown()


async def test_lag_between_clear_and_threshold_keeps_the_episode_open():
    feed = lag_feed()
    connection = lag_connection()
    try:
        feed._arm_stall(connection)
        with (
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.info") as info,
        ):
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 5), connection, RECEIPT
            )
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 1, 1),
                connection,
                RECEIPT + 1,
            )
            state = connection._feed_stall
            assert state.lag_active is True
            assert state.lag_frames == 2
            assert state.trade_lag_seconds == pytest.approx(1)
            assert logged(info, "feed_connection_lag_ended") == []
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 4, 0.999),
                connection,
                RECEIPT + 4,
            )
        assert connection._feed_stall.lag_active is False
        assert connection._feed_stall.lag_frames == 2
        assert connection._feed_stall.max_lag_episode_seconds == pytest.approx(4)
        assert logged(info, "feed_connection_lag_ended") == []
    finally:
        await feed.shutdown()


async def test_non_trade_connections_ignore_frames_that_contain_ts():
    feed = lag_feed()
    oi = lag_connection({OPEN_INTEREST: ["BTC-USDT-SWAP"]})
    candles = lag_connection({CANDLES: ["BTC-USDT-SWAP"]})
    framed = (
        '{"arg":{"channel":"open-interest","instId":"BTC-USDT-SWAP"},'
        '"data":[{"instId":"BTC-USDT-SWAP","ts":"1699990000000"}]}'
    )
    candle = (
        '{"arg":{"channel":"candle1m","instId":"BTC-USDT-SWAP"},'
        '"data":[["1699990000000","1","1","1","1","1","1","1"]],"ts":"1699990000000"}'
    )
    try:
        feed._arm_stall(oi)
        feed._arm_stall(candles)
        with quiet_parent():
            await feed.message_handler(framed, oi, RECEIPT)
            await feed.message_handler(candle, candles, RECEIPT)
        for connection in (oi, candles):
            state = connection._feed_stall
            assert state.tracks_trades is False
            assert state.trade_lag_seconds is None
            assert state.trade_lag_max_seconds is None
            assert state.lag_episodes_total == 0
            assert state.lag_active is False
            assert state.max_lag_episode_seconds is None
            assert state.last_lag_episode_at is None
            assert state.last_lag_episode_max_seconds is None
    finally:
        await feed.shutdown()


async def test_book_frames_on_a_mixed_connection_are_not_trade_lag():
    feed = lag_feed()
    connection = lag_connection({TRADES: ["BTC-USDT-SWAP"], L2_BOOK: ["BTC-USDT-SWAP"]})
    book = (
        '{"arg":{"channel":"books","instId":"BTC-USDT-SWAP"},"action":"update",'
        '"data":[{"asks":[],"bids":[],"ts":"1699990000000","checksum":1}]}'
    )
    try:
        feed._arm_stall(connection)
        assert connection._feed_stall.trade_channel_check is True
        with quiet_parent():
            await feed.message_handler(book, connection, RECEIPT)
            assert connection._feed_stall.trade_lag_seconds is None
            assert connection._feed_stall.lag_episodes_total == 0
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 2), connection, RECEIPT
            )
        assert connection._feed_stall.trade_lag_seconds == pytest.approx(2)
        assert connection._feed_stall.lag_active is False
    finally:
        await feed.shutdown()


async def test_a_frame_uses_the_last_trade_ts():
    feed = lag_feed()
    connection = lag_connection()
    # Read one second later, so the millisecond strings use that same receipt.
    read_at = RECEIPT + 1
    fresh_then_old = trade_frame(
        "BTC-USDT-SWAP",
        read_at,
        1,
        extra=(("BTC-USDT-SWAP", trade_ms(read_at, 20)),),
    )
    old_then_fresh = trade_frame(
        "BTC-USDT-SWAP",
        RECEIPT,
        20,
        extra=(("BTC-USDT-SWAP", trade_ms(RECEIPT, 1)),),
    )
    try:
        feed._arm_stall(connection)
        with (
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            await feed.message_handler(old_then_fresh, connection, RECEIPT)
            assert connection._feed_stall.trade_lag_seconds == pytest.approx(1)
            assert connection._feed_stall.lag_active is False
            await feed.message_handler(fresh_then_old, connection, read_at)
        assert connection._feed_stall.trade_lag_seconds == pytest.approx(20)
        assert connection._feed_stall.lag_active is True
        assert len(logged(warning, "feed_connection_lagging")) == 1
        assert logged(warning, "feed_connection_lagging")[0].kwargs[
            "lag_seconds"
        ] == pytest.approx(20)
    finally:
        await feed.shutdown()


async def test_missing_or_malformed_ts_and_pong_do_not_raise_or_move_state():
    feed = lag_feed()
    connection = lag_connection()
    bad = [
        "pong",
        '{"event":"subscribe","arg":{"channel":"trades","instId":"BTC-USDT-SWAP"}}',
        '{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"ts":"123"}]}',
        (
            '{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},'
            '"data":[{"ts":"abcdefghijklm"}]}'
        ),
        (
            '{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},'
            '"data":[{"ts": "1699999990000"}]}'
        ),
    ]
    try:
        feed._arm_stall(connection)
        with quiet_parent():
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 2), connection, RECEIPT
            )
            snapshot = (
                connection._feed_stall.trade_lag_seconds,
                connection._feed_stall.trade_lag_max_seconds,
                connection._feed_stall.lag_episodes_total,
                connection._feed_stall.lag_active,
            )
            for msg in bad:
                await feed.message_handler(msg, connection, RECEIPT + 1)
        assert snapshot == (
            connection._feed_stall.trade_lag_seconds,
            connection._feed_stall.trade_lag_max_seconds,
            connection._feed_stall.lag_episodes_total,
            connection._feed_stall.lag_active,
        )
        assert snapshot[0] == pytest.approx(2)
        assert snapshot[2] == 0
    finally:
        await feed.shutdown()


async def test_resubscribe_closes_an_open_episode_with_reason_reconnect():
    feed = lag_feed()
    connection = lag_connection()
    clock = Clock()
    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock.now,
            ),
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.info") as info,
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            await feed.subscribe(connection)
            await asyncio.sleep(0)
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 6), connection, RECEIPT
            )
            await feed.message_handler(
                trade_frame("ETH-USDT-SWAP", RECEIPT + 1, 9),
                connection,
                RECEIPT + 1,
            )
            clock.now = RECEIPT + 6
            await feed.subscribe(connection)
            await asyncio.sleep(0)
            ended = logged(info, "feed_connection_lag_ended")
            assert len(ended) == 1
            assert ended[0].kwargs["reason"] == "reconnect"
            assert ended[0].kwargs["duration_seconds"] == pytest.approx(6)
            assert ended[0].kwargs["max_lag_seconds"] == pytest.approx(9)
            assert ended[0].kwargs["frames"] == 2
            assert ended[0].kwargs["symbols_sample"] == [
                "BTC-USDT-SWAP",
                "ETH-USDT-SWAP",
            ]
            assert ended[0].kwargs["catchup_frames"] == 0
            state = connection._feed_stall
            assert state.lag_active is False
            assert state.lag_symbols is None
            assert state.lag_catchup is False
            assert state.lag_episodes_total == 1
            assert state.max_lag_episode_seconds == pytest.approx(6)
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 6, 7),
                connection,
                RECEIPT + 6,
            )
        assert len(logged(warning, "feed_connection_lagging")) == 2
        assert connection._feed_stall.lag_episodes_total == 2
        assert connection._feed_stall.lag_active is True
    finally:
        await feed.shutdown()


async def test_resubscribe_during_catchup_logs_the_ended_episode_without_reconnect():
    feed = lag_feed()
    connection = lag_connection()
    clock = Clock()
    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock.now,
            ),
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.info") as info,
        ):
            await feed.subscribe(connection)
            await asyncio.sleep(0)
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 6), connection, RECEIPT
            )
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 3, 0.5),
                connection,
                RECEIPT + 3,
            )
            assert logged(info, "feed_connection_lag_ended") == []
            clock.now = RECEIPT + 4
            await feed.subscribe(connection)
            await asyncio.sleep(0)
        ended = logged(info, "feed_connection_lag_ended")
        assert len(ended) == 1
        assert "reason" not in ended[0].kwargs
        assert ended[0].kwargs["duration_seconds"] == pytest.approx(3)
        assert ended[0].kwargs["catchup_frames"] == 0
        assert connection._feed_stall.lag_active is False
    finally:
        await feed.shutdown()


async def test_probe_tick_closes_the_catchup_window_without_a_task():
    feed = lag_feed()
    connection = lag_connection()
    clock = Clock()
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
            connection.last_message = clock.now
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 6), connection, RECEIPT
            )
            clock.now = RECEIPT + 3
            connection.last_message = clock.now
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", clock.now, 0.5), connection, clock.now
            )
            assert logged(info, "feed_connection_lag_ended") == []
            clock.now = RECEIPT + 5
            connection.last_message = clock.now
            await feed._probe_tick(connection, connection._feed_stall)
        ended = logged(info, "feed_connection_lag_ended")
        assert len(ended) == 1
        assert ended[0].kwargs["catchup_frames"] == 0
        assert ended[0].kwargs["duration_seconds"] == pytest.approx(3)
        connection.write.assert_not_awaited()
    finally:
        await feed.shutdown()


async def test_configured_threshold_is_what_starts_an_episode():
    feed = lag_feed()
    connection = lag_connection()
    settings = Settings(
        _env_file=None,
        feed_lag_threshold_seconds=2,
        feed_lag_clear_seconds=0.5,
    )
    try:
        feed.configure_stall_detection(settings, "trades-1")
        feed._arm_stall(connection)
        with (
            quiet_parent(),
            patch("backend.collector.cryptofeed_wrapper.log.warning") as warning,
        ):
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 1.5), connection, RECEIPT
            )
            assert logged(warning, "feed_connection_lagging") == []
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT + 1, 2),
                connection,
                RECEIPT + 1,
            )
        assert len(logged(warning, "feed_connection_lagging")) == 1
        assert feed._stall_process == "trades-1"
        assert connection._feed_stall.lag_active is True
    finally:
        await feed.shutdown()


async def test_lag_fields_flow_through_collector_shard_and_pipeline(monkeypatch):
    feed = lag_feed()
    clock = Clock()
    trade = lag_connection()
    other = lag_connection({OPEN_INTEREST: ["BTC-USDT-SWAP"]})
    other.address = "wss://ws.okx.com/ws/v5/business"
    feed.connection_handlers = [
        SimpleNamespace(conn=trade),
        SimpleNamespace(conn=other),
    ]
    wrapper = CryptofeedWrapper(
        Settings(_env_file=None),
        SimpleNamespace(),
        SimpleNamespace(),
        MagicMock(),
        MagicMock(),
    )
    try:
        with (
            patch(
                "backend.collector.cryptofeed_wrapper.time",
                side_effect=lambda: clock.now,
            ),
            quiet_parent(),
        ):
            feed._arm_stall(trade)
            feed._arm_stall(other)
            await feed.message_handler(
                trade_frame("BTC-USDT-SWAP", RECEIPT, 6), trade, RECEIPT
            )
            framed = (
                '{"arg":{"channel":"open-interest","instId":"BTC-USDT-SWAP"},'
                '"data":[{"ts":"1699990000000"}]}'
            )
            await feed.message_handler(framed, other, RECEIPT)
            clock.now = RECEIPT + 4
            rows = feed.feed_connection_status()
            wrapper.feed = feed
            assert wrapper.connection_status()["feed_connections"] == rows
        assert rows[0]["trade_lag_seconds"] == pytest.approx(6)
        assert rows[0]["trade_lag_max_seconds"] == pytest.approx(6)
        assert rows[0]["lag_episodes_total"] == 1
        assert rows[0]["lag_episode_active"] is True
        assert rows[0]["lag_episode_seconds"] == pytest.approx(4)
        assert rows[0]["max_lag_episode_seconds"] == pytest.approx(4)
        assert trade._feed_stall.max_lag_episode_seconds is None
        assert rows[0]["last_lag_episode_at"] == RECEIPT
        assert rows[0]["last_lag_episode_max_seconds"] is None
        assert rows[1]["trade_lag_seconds"] is None
        assert rows[1]["trade_lag_max_seconds"] is None
        assert rows[1]["lag_episodes_total"] == 0
        assert rows[1]["lag_episode_active"] is None
        assert rows[1]["lag_episode_seconds"] is None
        assert rows[1]["max_lag_episode_seconds"] is None
        assert rows[1]["last_lag_episode_at"] is None
        assert rows[1]["last_lag_episode_max_seconds"] is None
        snapshot = collector_snapshot({"feed_connections": rows}, -2)
        assert snapshot.feed_connections == rows
        assert snapshot.feed_connections[0]["lag_episodes_total"] == 1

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
                "feed_connections": rows,
                "feed_episodes_written": 0,
                "feed_episode_write_failures": 0,
                "feed_episodes_dropped": 0,
            },
            symbols=set(),
            subscribed_reference_symbols=set(),
            last_message={},
        )
        owner = SimpleNamespace(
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
            await trades.heartbeat(redis, shard, owner, symbols, 0, 2)
        assert recorded[0][0] == "trade_shard_status"
        assert recorded[0][1]["feed_connections"] == rows
        assert captured["payload"]["feed_connections"][0]["trade_lag_seconds"] == (
            pytest.approx(6)
        )
        assert captured["payload"]["feed_connections"][1]["lag_episode_active"] is None
    finally:
        await feed.shutdown()


def test_feed_lag_settings_reject_clear_at_or_above_threshold():
    settings = Settings(_env_file=None)
    assert settings.feed_lag_threshold_seconds == 5
    assert settings.feed_lag_clear_seconds == 1
    Settings(
        _env_file=None,
        feed_lag_threshold_seconds=4,
        feed_lag_clear_seconds=3.9,
    )
    with pytest.raises(ValidationError):
        Settings(_env_file=None, feed_lag_clear_seconds=5)
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            feed_lag_threshold_seconds=6,
            feed_lag_clear_seconds=6,
        )
    with pytest.raises(ValidationError):
        Settings(_env_file=None, feed_lag_threshold_seconds=0)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, feed_lag_clear_seconds=0)
