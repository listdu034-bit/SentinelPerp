"""Live ranking SQL against Postgres, with jsonb left as text.

Skipped unless TEST_DATABASE_URL is set. One active model per kind stays in
place: a retired move model must not supply other_rank.
"""

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities.ranking import read_lookback, read_ranking, read_symbol

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="Disposable database required"
)
ROOT = Path(__file__).parents[1]
UTC = timezone.utc
T = datetime(2026, 12, 7, 14, tzinfo=UTC)
L = T - timedelta(hours=24)
NOW = datetime(2026, 12, 7, 16, tzinfo=UTC)
NOV1 = datetime(2026, 11, 1, tzinfo=UTC)
UP = "up-v1-rank"
MOVE = "move-v1-rank"
RETIRED = "move-v1-retired"
SOL = "SOL-USDT-SWAP"
ETH = "ETH-USDT-SWAP"
HOT = "HOT-USDT-SWAP"
NEW = "NEW-USDT-SWAP"
SKIP = "SKIP-USDT-SWAP"
GAP = "GAP-USDT-SWAP"
WIDE = "WIDE-USDT-SWAP"
LEAD = "LEAD-USDT-SWAP"
MID = "MID-USDT-SWAP"
NONE = "NONE-USDT-SWAP"
BOUND = "BOUND-USDT-SWAP"
FILLED = datetime(2026, 12, 8, 14, tzinfo=UTC)


def stamp(month, day, hour, minute=0, second=0):
    return datetime(2026, month, day, hour, minute, second, tzinfo=UTC)


def feature(hour, symbol, close, high, low):
    return (
        hour,
        symbol,
        close,
        high,
        low,
        0.0,
        0.0,
        60,
        60,
        60,
        60,
        60,
        60,
        60,
    )


def filled(up20, down20, up_first, max_up, max_down, at):
    return {
        "max_up": max_up,
        "max_down": max_down,
        "up20": up20,
        "down20": down20,
        "up_first": up_first,
        "outcome_at": at,
    }


def pending(max_up=0.99):
    return {
        "max_up": max_up,
        "max_down": -0.5,
        "up20": True,
        "down20": True,
        "up_first": True,
        "outcome_at": None,
    }


async def database():
    schema = "opp_rank_" + uuid4().hex
    conn = await asyncpg.connect(os.environ["TEST_DATABASE_URL"])
    try:
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET search_path TO "{schema}", public')
        await conn.execute(
            "CREATE TABLE market_features_1m ("
            "time TIMESTAMPTZ NOT NULL, symbol TEXT NOT NULL, "
            "PRIMARY KEY (symbol, time))"
        )
        for name in (
            "migrate_case_library.sql",
            "migrate_mover_events.sql",
            "migrate_opportunity_score.sql",
            "migrate_feature_hourly.sql",
        ):
            await conn.execute((ROOT / "scripts" / name).read_text())
        yield conn
    finally:
        if not conn.is_closed():
            if conn.is_in_transaction():
                await conn.execute("ROLLBACK")
            await conn.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await conn.close()


async def insert_model(conn, version, kind, active, created_at):
    calibration = {
        "bands": [
            {
                "band": "1-3",
                "count": 10,
                "up_first": 0.42,
                "up20": 0.3,
                "down20": 0.1,
            }
        ],
        "base": {"count": 100, "up20": 0.1},
    }
    metrics = {
        "folds": [
            {
                "start": "2026-02-01T00:00:00+00:00",
                "end": "2026-02-08T00:00:00+00:00",
            },
            {
                "start": "2026-10-01T00:00:00+00:00",
                "end": "2026-11-01T00:00:00+00:00",
            },
        ]
    }
    await conn.execute(
        "INSERT INTO opportunity_models ("
        "version, kind, label, features, weights, intercept, mean, sd, "
        "trained_from, trained_until, calibration, metrics, active, created_at"
        ") VALUES ("
        "$1, $2, $3, '[]'::jsonb, '[]'::jsonb, 0, '[]'::jsonb, '[]'::jsonb, "
        "$4, $5, $6::jsonb, $7::jsonb, $8, $9)",
        version,
        kind,
        "up_first" if kind == "up" else "up20_or_down20",
        L,
        T,
        json.dumps(calibration),
        json.dumps(metrics),
        active,
        created_at,
    )


async def insert_prediction(
    conn,
    hour,
    symbol,
    version,
    kind,
    rank,
    *,
    score=0.5,
    eligible=True,
    already_moving=False,
    contributions=None,
    outcome=None,
):
    fields = outcome or pending(None)
    payload = None if contributions is None else json.dumps(contributions)
    await conn.execute(
        "INSERT INTO opportunity_predictions ("
        "hour, symbol, model_version, kind, score, rank, eligible, "
        "already_moving, contributions, max_up, max_down, up20, down20, "
        "up_first, outcome_at"
        ") VALUES ("
        "$1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,$11,$12,$13,$14,$15)",
        hour,
        symbol,
        version,
        kind,
        score,
        rank,
        eligible,
        already_moving,
        payload,
        fields["max_up"],
        fields["max_down"],
        fields["up20"],
        fields["down20"],
        fields["up_first"],
        fields["outcome_at"],
    )


async def insert_features(conn, rows):
    await conn.executemany(
        "INSERT INTO feature_hourly ("
        "hour, symbol, close, high, low, long_liq_usd, short_liq_usd, "
        "minutes, final_minutes, trade_minutes, oi_minutes, "
        "funding_minutes, basis_minutes, obi_minutes"
        ") VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
        rows,
    )


async def insert_event(conn, symbol, opened_at, status="ended", open_cycle=False):
    await conn.execute(
        "INSERT INTO mover_events ("
        "symbol, opened_at, last_trigger_at, max_change_24h, low_at, "
        "low_price, peak_at, peak_price, last_at, last_price, status, ended_at"
        ") VALUES ($1,$2,$2,0.25,$2,1,$2,2,$2,1.5,$3,$4)",
        symbol,
        opened_at,
        status,
        None if open_cycle else opened_at,
    )


def sol_features():
    start = T - timedelta(hours=24)
    rows = []
    for offset in range(25):
        hour = start + timedelta(hours=offset)
        close = None if offset == 2 else (110.0 if offset == 24 else 100.0)
        # T−24h is outside (T−24h, T]; T is inside. A spike only at the open
        # edge must not move the range, and the bar at T must.
        if offset == 0:
            high = 100.0
        elif offset == 24:
            high = 15.0
        else:
            high = 10.0
        rows.append(feature(hour, SOL, close, high, 10.0))
    rows.append(feature(T - timedelta(hours=48), SOL, 1.0, 1.0, 1.0))
    rows.append(feature(T - timedelta(hours=47), SOL, 2.0, 2.0, 2.0))
    rows.append(feature(T + timedelta(hours=24), SOL, 3.0, 3.0, 3.0))
    rows.append(feature(T + timedelta(hours=25), SOL, 4.0, 4.0, 4.0))
    return rows


def find(movers, symbol, opened_at):
    return next(
        mover
        for mover in movers
        if mover.symbol == symbol and mover.opened_at == opened_at
    )


def assert_partition(payload):
    movers = payload.movers
    counts = payload.counts
    assert counts.total == len(movers)
    top = sum(m.best_rank is not None and m.best_rank <= 10 for m in movers)
    mid = sum(m.best_rank is not None and 11 <= m.best_rank <= 30 for m in movers)
    assert counts.best_le_10 == top
    assert counts.best_11_30 == mid
    assert counts.worse_or_never == counts.total - top - mid
    ordered = sorted(
        movers,
        key=lambda mover: (
            mover.best_rank is None,
            0 if mover.best_rank is None else mover.best_rank,
            mover.opened_at,
            mover.symbol,
        ),
    )
    assert movers == ordered


async def test_ranking_sql_windows_other_rank_and_lookback_lead():
    async for conn in database():
        await insert_model(conn, UP, "up", True, T)
        await insert_model(conn, MOVE, "move", True, T)
        await insert_model(conn, RETIRED, "move", False, L)
        bare = [
            {"feature": "r24", "rank": 0.2, "weight_times_value": 0.1},
            {
                "feature": "range24",
                "rank": 0.4,
                "weight_times_value": 0.05,
                "value": 0.5,
            },
        ]
        valued = [
            {
                "feature": "oi24",
                "rank": 0.3,
                "weight_times_value": 0.2,
                "value": 0.516,
            }
        ]
        sol_outcome = filled(True, False, True, 0.25, -0.04, FILLED)
        await insert_prediction(
            conn,
            T,
            SOL,
            UP,
            "up",
            1,
            score=0.8,
            contributions=bare,
            outcome=sol_outcome,
        )
        await insert_prediction(
            conn,
            T,
            ETH,
            UP,
            "up",
            2,
            score=0.7,
            contributions=valued,
            outcome=pending(0.99),
        )
        await insert_prediction(
            conn,
            T,
            NEW,
            UP,
            "up",
            40,
            score=0.1,
            contributions=None,
            outcome=pending(None),
        )
        await insert_prediction(
            conn,
            T,
            HOT,
            UP,
            "up",
            None,
            eligible=False,
            already_moving=True,
            outcome=pending(None),
        )
        await insert_prediction(conn, T, SKIP, UP, "up", None, outcome=pending(None))
        await insert_prediction(conn, T, SOL, MOVE, "move", 4, outcome=pending(None))
        await insert_prediction(conn, T, SOL, RETIRED, "move", 9, outcome=pending(None))
        await insert_prediction(
            conn, T - timedelta(hours=23), SOL, UP, "up", 5, outcome=pending(None)
        )
        await insert_prediction(
            conn, T - timedelta(hours=1), SOL, UP, "up", None, outcome=pending(None)
        )
        await insert_prediction(conn, NOV1, SOL, UP, "up", 50, outcome=pending(None))
        look_sol = filled(False, False, True, 0.3, -0.05, T)
        look_gap = filled(True, False, False, 0.21, -0.02, T)
        look_wide = filled(False, False, True, 0.5, -0.1, T)
        await insert_prediction(
            conn, L, SOL, UP, "up", 1, contributions=bare, outcome=look_sol
        )
        await insert_prediction(conn, L, ETH, UP, "up", 2, outcome=pending(0.99))
        await insert_prediction(conn, L, GAP, UP, "up", 3, outcome=look_gap)
        await insert_prediction(conn, L, WIDE, UP, "up", 11, outcome=look_wide)
        move_hit = filled(False, True, False, 0.05, -0.22, T)
        move_miss = filled(False, False, True, 0.4, -0.01, T)
        await insert_prediction(conn, L, SOL, MOVE, "move", 2, outcome=move_hit)
        await insert_prediction(conn, L, ETH, MOVE, "move", 3, outcome=move_miss)
        # [opened−24h, opened−1h] = [Dec 5 16:30, Dec 6 15:30].
        await insert_prediction(
            conn, stamp(12, 5, 16), LEAD, UP, "up", 4, outcome=pending(None)
        )
        await insert_prediction(
            conn, stamp(12, 5, 17), LEAD, UP, "up", 20, outcome=pending(None)
        )
        await insert_prediction(
            conn, stamp(12, 6, 10), LEAD, UP, "up", 8, outcome=pending(None)
        )
        await insert_prediction(
            conn, stamp(12, 6, 16), LEAD, UP, "up", 3, outcome=pending(None)
        )
        await insert_prediction(
            conn, stamp(12, 6, 11), MID, UP, "up", 15, outcome=pending(None)
        )
        await insert_features(
            conn,
            [
                *sol_features(),
                feature(T, ETH, 80.0, 80.0, 80.0),
                feature(L, ETH, 100.0, 100.0, 100.0),
                feature(L, GAP, 50.0, 50.0, 50.0),
            ],
        )
        list_winner = stamp(12, 7, 14, 59)
        for opened_at, status, open_cycle in (
            (stamp(11, 30, 13, 59, 59), "ended", False),
            (stamp(11, 30, 14), "ended", False),
            (stamp(11, 30, 14, 59), "ended", False),
            (stamp(11, 30, 15), "ended", False),
            (list_winner, "rising", True),
            (stamp(12, 7, 15), "ended", False),
            (stamp(12, 8, 14), "ended", False),
            (stamp(12, 8, 14, 0, 1), "ended", False),
        ):
            await insert_event(conn, SOL, opened_at, status, open_cycle)
        lead_at = stamp(12, 6, 16, 30)
        mid_at = stamp(12, 6, 12)
        none_at = stamp(12, 6, 18)
        bound_early = stamp(11, 30, 15, 59, 59)
        bound_week = stamp(11, 30, 16)
        bound_before_first = stamp(12, 5, 15, 59, 59)
        bound_at_first = stamp(12, 5, 16)
        for symbol, opened_at in (
            (LEAD, lead_at),
            (MID, mid_at),
            (NONE, none_at),
            (BOUND, bound_early),
            (BOUND, bound_week),
            (BOUND, bound_before_first),
            (BOUND, bound_at_first),
            (BOUND, NOW),
        ):
            await insert_event(conn, symbol, opened_at)

        raw = await conn.fetchval(
            "SELECT contributions FROM opportunity_predictions "
            "WHERE model_version = $1 AND hour = $2 AND symbol = $3",
            UP,
            T,
            SOL,
        )
        assert isinstance(raw, str)
        assert "value" not in json.loads(raw)[0]
        stored_max = await conn.fetchval(
            "SELECT max_up FROM opportunity_predictions "
            "WHERE model_version = $1 AND hour = $2 AND symbol = $3",
            UP,
            L,
            ETH,
        )
        assert stored_max == pytest.approx(0.99)
        retired_rank = await conn.fetchval(
            "SELECT rank FROM opportunity_predictions "
            "WHERE model_version = $1 AND hour = $2 AND symbol = $3",
            RETIRED,
            T,
            SOL,
        )
        assert retired_rank == 9

        payload, latest = await read_ranking(conn, kind="up", hour=T, limit=30, now=NOW)
        assert latest == T
        assert payload.hour == T
        assert payload.prev_hour == T - timedelta(hours=1)
        assert payload.next_hour is None
        assert payload.ranked == 3
        assert payload.already_moving == [HOT]
        assert payload.next_score_at == stamp(12, 7, 16, 13, 30)
        assert payload.model.version == UP
        assert payload.model.fold_start == stamp(2, 1, 0)
        assert payload.model.fold_end == stamp(11, 1, 0)
        band = next(item for item in payload.bands if item.band == "1-3")
        assert band.up_first == pytest.approx(0.42)
        assert band.either20 is None
        assert payload.base.up20 == pytest.approx(0.1)
        assert [row.symbol for row in payload.rows] == [SOL, ETH]
        sol, eth = payload.rows
        assert sol.other_rank == 4
        assert sol.r24 == pytest.approx(0.1)
        assert sol.range24 == pytest.approx(0.5)
        range_term = next(
            item for item in sol.contributions if item.feature == "range24"
        )
        assert sol.range24 == pytest.approx(range_term.value)
        assert sol.closes[0] == pytest.approx(100)
        assert sol.closes[1] is None
        assert sol.closes[2] == pytest.approx(100)
        assert sol.closes[23] == pytest.approx(110)
        assert sol.rank_hist[0] == 5
        assert sol.rank_hist[21] is None
        assert sol.rank_hist[22] is None
        assert sol.rank_hist[23] == 1
        assert sol.contributions[0].value is None
        assert sol.mover is not None
        assert sol.mover.opened_at == list_winner
        assert sol.mover.status == "rising"
        assert eth.other_rank is None
        assert eth.r24 == pytest.approx(-0.2)
        assert eth.range24 is None
        assert eth.closes[-1] == pytest.approx(80)
        assert eth.closes[:-1] == [None] * 23
        assert eth.contributions[0].value == pytest.approx(0.516)
        wide, _latest = await read_ranking(conn, kind="up", hour=T, limit=None, now=NOW)
        assert [row.symbol for row in wide.rows] == [SOL, ETH, NEW]
        assert wide.rows[2].r24 is None
        assert wide.rows[2].range24 is None
        assert wide.rows[2].closes == [None] * 24
        assert wide.ranked == 3
        early, _latest = await read_ranking(
            conn, kind="up", hour=NOV1, limit=30, now=NOW
        )
        assert early.prev_hour is None
        assert early.next_hour == stamp(12, 5, 16)
        assert early.ranked == 1
        assert early.rows == []
        omitted, _latest = await read_ranking(
            conn, kind="up", hour=None, limit=30, now=NOW
        )
        assert omitted.hour == T

        detail = await read_symbol(conn, kind="up", symbol=SOL, hour=T)
        assert detail is not None
        assert detail.other_rank == 4
        assert detail.outcome is not None
        assert detail.outcome.up_first is True
        assert detail.outcome.filled_at == FILLED
        assert detail.band is not None
        assert detail.band.band == "1-3"
        assert detail.rank_hist.up[23] == 1
        assert detail.rank_hist.move[23] == 4
        bar_hours = [bar.hour for bar in detail.bars]
        assert T - timedelta(hours=47) in bar_hours
        assert T + timedelta(hours=24) in bar_hours
        assert T - timedelta(hours=48) not in bar_hours
        assert T + timedelta(hours=25) not in bar_hours
        opened = {mover.opened_at for mover in detail.movers}
        assert stamp(11, 30, 14) in opened
        assert stamp(12, 8, 14) in opened
        assert stamp(11, 30, 13, 59, 59) not in opened
        assert stamp(12, 8, 14, 0, 1) not in opened
        assert list_winner in opened
        assert stamp(12, 7, 15) in opened
        eth_detail = await read_symbol(conn, kind="up", symbol=ETH, hour=T)
        assert eth_detail is not None
        assert eth_detail.outcome is None
        assert eth_detail.other_rank is None
        missing = await read_symbol(conn, kind="up", symbol="NOPE-USDT-SWAP", hour=T)
        assert missing is None

        lookback = await read_lookback(conn, kind="up", hour=None, now=NOW)
        assert lookback.hour == L
        assert lookback.prev_hour == stamp(12, 6, 11)
        assert lookback.next_hour == T - timedelta(hours=23)
        assert [row.symbol for row in lookback.rows] == [SOL, ETH, GAP]
        up_sol, up_eth, gap = lookback.rows
        assert up_sol.hit is True
        assert up_sol.up_first is True
        assert up_sol.up20 is False
        assert up_sol.down20 is False
        assert up_sol.pending is False
        assert up_sol.change_24h == pytest.approx(0.1)
        assert up_sol.max_up == pytest.approx(0.3)
        assert up_eth.pending is True
        assert up_eth.hit is None
        assert up_eth.max_up is None
        assert up_eth.up_first is None
        assert up_eth.change_24h == pytest.approx(-0.2)
        assert gap.hit is False
        assert gap.pending is False
        assert gap.change_24h is None
        lead = find(lookback.movers, LEAD, lead_at)
        assert lead.best_rank == 8
        assert lead.lead_hours == pytest.approx(6.5)
        mid = find(lookback.movers, MID, mid_at)
        assert mid.best_rank == 15
        assert mid.lead_hours is None
        never = find(lookback.movers, NONE, none_at)
        assert never.best_rank is None
        assert never.lead_hours is None
        assert find(lookback.movers, BOUND, bound_week).best_rank is None
        assert find(lookback.movers, BOUND, bound_before_first)
        assert find(lookback.movers, BOUND, bound_at_first)
        assert all(mover.opened_at != bound_early for mover in lookback.movers)
        assert all(mover.opened_at != NOW for mover in lookback.movers)
        assert_partition(lookback)

        move_back = await read_lookback(conn, kind="move", hour=L, now=NOW)
        assert [row.symbol for row in move_back.rows] == [SOL, ETH]
        assert move_back.rows[0].hit is True
        assert move_back.rows[0].down20 is True
        assert move_back.rows[0].up20 is False
        assert move_back.rows[0].up_first is False
        assert move_back.rows[1].hit is False
        assert move_back.rows[1].up_first is True

        await conn.execute(
            "DELETE FROM opportunity_predictions "
            "WHERE hour = $1 AND model_version = $2",
            NOV1,
            UP,
        )
        later = await read_lookback(conn, kind="up", hour=L, now=NOW)
        assert all(mover.opened_at != bound_week for mover in later.movers)
        assert all(mover.opened_at != bound_before_first for mover in later.movers)
        assert find(later.movers, BOUND, bound_at_first)
        assert find(later.movers, LEAD, lead_at).best_rank == 8
        assert_partition(later)
        break
