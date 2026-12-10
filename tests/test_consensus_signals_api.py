"""HTTP contract of GET /api/opportunity-model/consensus-signals."""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from backend.api.auth import current_user
from backend.api.dependencies import get_db
from backend.api.limiter import limiter
from backend.api.main import create_app
from backend.config.settings import Settings
from backend.library import consensus_signals as view

UTC = timezone.utc
HOUR = datetime(2026, 12, 6, 12, tzinfo=UTC)
RUN = uuid4()
LONG = uuid4()
SHORT = uuid4()
CASE = uuid4()


def _clear_inprogress():
    collector = REGISTRY._names_to_collectors.get("http_requests_inprogress")
    if collector is not None:
        REGISTRY.unregister(collector)


def _signal(symbol, condition, side, **changes):
    row = {
        "symbol": symbol,
        "condition_id": condition,
        "side": side,
        "enabled": True,
        "actual": '{"oi6": 0.27}',
        "episode_start": False,
        "streak_hours": 5,
        "backfill": False,
        "max_up": None,
        "max_down": None,
        "up20": None,
        "down20": None,
        "outcome_at": None,
    }
    return row | changes


class FakeDB:
    def __init__(self, hours=(HOUR,), signals=()):
        self.hours = sorted(hours)
        self.signals = list(signals)

    async def fetchval(self, sql, *args):
        if sql == view.LATEST_SQL:
            return self.hours[-1] if self.hours else None
        if sql == view.PREV_SQL:
            before = [h for h in self.hours if h < args[0]]
            return before[-1] if before else None
        if sql == view.NEXT_SQL:
            after = [h for h in self.hours if h > args[0]]
            return after[0] if after else None
        raise AssertionError(sql)

    async def fetchrow(self, sql, *args):
        if sql == view.SCAN_SQL:
            if args[0] not in self.hours:
                return None
            return {"run_id": RUN, "created_at": HOUR, "prompt_version": "consensus-v2"}
        raise AssertionError(sql)

    async def fetch(self, sql, *args):
        if sql == view.CONDITIONS_SQL:
            stats = (
                '{"n": 40, "up20": 0.3, "down20": 0.1, '
                '"base": {"up20": 0.1, "down20": 0.1}}'
            )
            return [
                {
                    "id": LONG,
                    "ordinal": 0,
                    "name": "持仓暴增",
                    "side": "long",
                    "clauses": '[{"feature": "oi6", "op": ">=", "value": 0.2}]',
                    "verdict": "偏多",
                    "stats": stats,
                    "enabled": True,
                    "support_case_ids": [CASE],
                },
                {
                    "id": SHORT,
                    "ordinal": 1,
                    "name": "冲高",
                    "side": "short",
                    "clauses": '[{"feature": "r24", "op": ">=", "value": 0.3}]',
                    "verdict": "偏多",
                    "stats": None,
                    "enabled": False,
                    "support_case_ids": [],
                },
            ]
        if sql == view.SIGNALS_SQL:
            return self.signals if args[1] == HOUR else []
        if sql == view.LIVE_SQL:
            return []
        if sql == view.RANKS_SQL:
            return [{"symbol": "AAA-USDT-SWAP", "kind": "up", "rank": 5}]
        if sql == view.CASES_SQL:
            return [{"id": CASE, "symbol": "OLD-USDT-SWAP"}]
        raise AssertionError(sql)


def _client(db):
    _clear_inprogress()
    limiter.reset()
    app = create_app(
        Settings(_env_file=None, m2_scheduler_enabled=False, api_docs_enabled=True)
    )
    app.dependency_overrides[current_user] = lambda: {"sub": "operator"}

    async def database():
        yield db

    app.dependency_overrides[get_db] = database
    return TestClient(app)


URL = "/api/opportunity-model/consensus-signals"


def _signals():
    return [
        _signal("ZZZ-USDT-SWAP", SHORT, "short", enabled=False),
        _signal("BBB-USDT-SWAP", LONG, "long"),
        _signal("AAA-USDT-SWAP", LONG, "long", episode_start=True, streak_hours=1),
    ]


def test_default_hour_is_the_latest_scan_with_ordered_signals():
    earlier = HOUR - timedelta(hours=1)
    client = _client(FakeDB((earlier, HOUR), _signals()))
    body = client.get(URL).json()
    assert body["hour"].startswith("2026-12-06T12:00:00")
    assert body["prev_hour"].startswith("2026-12-06T11:00:00")
    assert body["next_hour"] is None
    assert body["scanned"] is True
    assert body["run"]["prompt_version"] == "consensus-v2"
    assert body["base"] == {"up20": 0.1, "down20": 0.1}
    assert body["enabled_count"] == 1 and body["condition_count"] == 2
    order = [(item["symbol"], item["enabled"]) for item in body["signals"]]
    assert order == [
        ("AAA-USDT-SWAP", True),
        ("BBB-USDT-SWAP", True),
        ("ZZZ-USDT-SWAP", False),
    ]
    first = body["signals"][0]
    assert first["rank"] == {"kind": "up", "rank": 5}
    assert body["signals"][1]["rank"] is None
    assert first["agrees"] is False and body["signals"][2]["agrees"] is False
    assert first["history"]["n"] == 40
    assert first["history"]["up20"] == 0.3 and first["history"]["down20"] == 0.1
    assert first["history"]["ev"] is None
    assert first["live"]["n"] == 0 and first["live"]["ev"] is None
    assert first["trade"] is None
    assert first["clauses"] == [
        {"feature": "oi6", "op": ">=", "value": 0.2, "actual": 0.27}
    ]
    assert first["cases"] == [{"id": str(CASE), "symbol": "OLD-USDT-SWAP"}]
    assert first["outcome"] is None


def test_new_signals_serialize_history_live_rates_and_trade():
    rows = [
        _signal(
            "AAA-USDT-SWAP",
            LONG,
            "long",
            episode_start=True,
            trade_at=HOUR,
            trade_kind="tp",
            trade_ret=0.097,
        )
    ]

    class BracketDB(FakeDB):
        async def fetch(self, sql, *args):
            if sql == view.LIVE_SQL:
                return rows
            found = await super().fetch(sql, *args)
            if sql == view.CONDITIONS_SQL:
                found[0].update(
                    verdict="可交易",
                    stats={"n": 40, "ev": 0.012, "tp_rate": 0.35, "sl_rate": 0.4},
                )
            return found

    found = _client(BracketDB((HOUR,), rows)).get(URL).json()["signals"][0]
    assert found["agrees"] is True
    assert found["history"]["ev"] == 0.012
    assert found["history"]["tp_rate"] == 0.35
    assert found["trade"] == {"kind": "tp", "ret": 0.097}
    assert found["live"] == {
        "n": 1,
        "outcome_n": 0,
        "up20": None,
        "down20": None,
        "tp_rate": 1.0,
        "sl_rate": 0.0,
        "ev": 0.097,
    }


def test_grouping_follows_the_current_switch_not_the_scan_time_one():
    rows = [
        _signal("ZZZ-USDT-SWAP", SHORT, "short", enabled=True),
        _signal("OLD-USDT-SWAP", LONG, "long", enabled=False),
        _signal("BBB-USDT-SWAP", LONG, "long"),
    ]
    body = _client(FakeDB((HOUR,), rows)).get(URL).json()
    got = [
        (item["symbol"], item["enabled"], item["enabled_at_scan"])
        for item in body["signals"]
    ]
    # LONG is enabled now, SHORT is not; the stored flags say the opposite.
    assert got == [
        ("BBB-USDT-SWAP", True, True),
        ("OLD-USDT-SWAP", True, False),
        ("ZZZ-USDT-SWAP", False, True),
    ]
    assert body["enabled_count"] == 1


def test_explicit_hour_and_neighbours():
    earlier = HOUR - timedelta(hours=1)
    later = HOUR + timedelta(hours=1)
    client = _client(FakeDB((earlier, HOUR, later), _signals()))
    body = client.get(URL, params={"hour": "2026-12-06T12:00:00Z"}).json()
    assert body["prev_hour"].startswith("2026-12-06T11:00:00")
    assert body["next_hour"].startswith("2026-12-06T13:00:00")
    assert len(body["signals"]) == 3
    empty = client.get(URL, params={"hour": "2026-12-06T11:00:00Z"}).json()
    assert empty["scanned"] is True and empty["signals"] == []


def test_an_hour_without_a_scan_has_no_run():
    client = _client(FakeDB((HOUR,), _signals()))
    body = client.get(URL, params={"hour": "2026-12-06T09:00:00Z"}).json()
    assert body["scanned"] is False and body["run"] is None
    assert body["signals"] == [] and body["next_hour"].startswith("2026-12-06T12")


def test_bad_hours_are_rejected():
    client = _client(FakeDB())
    for value in ("nonsense", "2026-12-06T12:30:00Z", "2026-12-06T12:00:00"):
        assert client.get(URL, params={"hour": value}).status_code == 422


def test_no_scans_gives_a_null_hour_and_no_signals():
    body = _client(FakeDB(())).get(URL).json()
    assert body["hour"] is None and body["scanned"] is False
    assert body["signals"] == [] and body["prev_hour"] is None
    assert body["enabled_count"] == 0 and body["condition_count"] == 0
