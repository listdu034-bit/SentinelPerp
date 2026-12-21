"""Unit and integration tests for squeeze_danger and rocket_fade paper observers."""

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from backend.opportunities import cycle_watch as cw
from backend.opportunities.cycle_watch import (
    DAY,
    HOUR,
    MINUTE,
    compute_anchor_features,
    find_primary_anchor,
    in_live_insert_window,
    is_squeeze_danger,
    latest_published_hour,
    qualifies_rocket,
    resolve_fill,
    score_path,
    score_peers,
    select_random_peers,
)
from backend.opportunities.cycle_watch_read import read_cycle_watch

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
T0 = datetime(2026, 12, 15, 0, 0, tzinfo=timezone.utc)


def _hbar(
    origin,
    offset,
    high,
    close,
    *,
    open_px=None,
    low=None,
    oi_usd=10000.0,
    funding_avg=0.0001,
    funding_minutes=60,
    account_ls_last=1.1,
    basis_avg=2.0,
    short_liq_usd=0.0,
    long_liq_usd=0.0,
    volume_usd=0.0,
):
    return {
        "hour": origin + offset * HOUR,
        "open": close if open_px is None else open_px,
        "high": high,
        "low": close if low is None else low,
        "close": close,
        "oi_usd": oi_usd,
        "funding_avg": funding_avg,
        "funding_minutes": funding_minutes,
        "account_ls_last": account_ls_last,
        "basis_avg": basis_avg,
        "short_liq_usd": short_liq_usd,
        "long_liq_usd": long_liq_usd,
        "volume_usd": volume_usd,
    }


def _mbar(stamp, close, *, high=None, low=None, funding_rate=0.0):
    return {
        "time": stamp,
        "price_close": close,
        "price_high": close if high is None else high,
        "price_low": close if low is None else low,
        "funding_rate": funding_rate,
    }


def test_anchor_finder_parity_fast_slow_and_no_pause():
    # Fast rocket: start=0, trigger=1, high at hour 1, 3 closed hours later at hour 4
    # (bar close T = 5h).
    fast = [
        _hbar(T0, 0, 100, 100),
        _hbar(T0, 1, 160, 150),
        _hbar(T0, 2, 155, 145),
        _hbar(T0, 3, 150, 140),
        _hbar(T0, 4, 145, 138),
    ]
    anchor = find_primary_anchor(fast, T0, T0 + HOUR)
    assert anchor is not None
    assert anchor.time == T0 + 5 * HOUR
    assert anchor.price == 138
    assert anchor.running_high == 160
    assert anchor.high_hour == T0 + HOUR

    # Respects max_close: truncating before T=5h yields None.
    assert find_primary_anchor(fast, T0, T0 + HOUR, max_close=T0 + 4 * HOUR) is None

    # Slow grind: keeps making new highs until hour 6, pauses at hour 9 (close 10h).
    slow = [
        _hbar(T0, 0, 100, 100),
        _hbar(T0, 1, 125, 125),
        _hbar(T0, 3, 140, 138),
        _hbar(T0, 6, 170, 165),
        _hbar(T0, 7, 160, 155),
        _hbar(T0, 8, 158, 152),
        _hbar(T0, 9, 155, 150),
    ]
    slow_anchor = find_primary_anchor(slow, T0, T0 + HOUR)
    assert slow_anchor is not None
    assert slow_anchor.time == T0 + 10 * HOUR
    assert slow_anchor.high_hour == T0 + 6 * HOUR
    assert slow_anchor.running_high == 170

    # No pause yet: only 2 hours since high.
    no_pause = fast[:-1]
    assert find_primary_anchor(no_pause, T0, T0 + HOUR) is None


def test_publication_timing_and_live_insert_window():
    # Bar h=09:00 is published only when 09:00 + 1h + 13m = 10:13 <= now.
    assert latest_published_hour(T0 + 10 * HOUR + 12 * MINUTE) == T0 + 8 * HOUR
    assert latest_published_hour(T0 + 10 * HOUR + 13 * MINUTE) == T0 + 9 * HOUR

    anchor_at = T0 + 10 * HOUR
    assert not in_live_insert_window(anchor_at, anchor_at + 15 * MINUTE)
    assert in_live_insert_window(anchor_at, anchor_at + 16 * MINUTE)
    assert in_live_insert_window(anchor_at, anchor_at + 30 * MINUTE)
    assert not in_live_insert_window(anchor_at, anchor_at + 31 * MINUTE)


def test_qualify_and_blocked_logic():
    # base30 NULL never qualifies.
    assert not qualifies_rocket(None, 200, 1, 80)
    # Below 1.3 * base30 fails even with fast hours_up and huge rise_pct.
    assert not qualifies_rocket(100, 129.9, 1, 80)
    # Rocket speed (<= 3h) qualifies even with rise_pct < 50.
    assert qualifies_rocket(100, 130, 3, 30)
    # Large amplitude (>= 50%) qualifies even with hours_up > 3.
    assert qualifies_rocket(100, 150, 12, 50)
    # Slow and small rise fails.
    assert not qualifies_rocket(100, 135, 4, 49.9)

    assert is_squeeze_danger(-5.01)
    assert not is_squeeze_danger(-5.0)
    assert not is_squeeze_danger(None)


def test_anchor_features_coin_oi_and_weighted_funding():
    bars = [
        _hbar(
            T0,
            0,
            100,
            100,
            oi_usd=10000,
            funding_avg=-0.001,
            funding_minutes=60,
            account_ls_last=1.2,
            basis_avg=-10.0,
        ),
        _hbar(
            T0,
            1,
            150,
            150,
            oi_usd=18000,
            funding_avg=0.0002,
            funding_minutes=30,
            account_ls_last=0.75,
            basis_avg=-14.5,
        ),
        _hbar(
            T0,
            4,
            140,
            140,
            oi_usd=16800,
            funding_avg=-0.0005,
            funding_minutes=30,
            account_ls_last=0.82,
            basis_avg=-12.0,
        ),
    ]
    anchor = find_primary_anchor(bars, T0, T0 + HOUR)
    assert anchor is not None
    feats = compute_anchor_features(bars, T0, 100.0, anchor, 100.0)
    assert feats["rise_pct"] == pytest.approx(50.0)
    assert feats["hours_up"] == pytest.approx(1.0)
    # Coin OI: start = 10000/100 = 100, end = 16800/140 = 120 -> +20% (not +68% USD).
    assert feats["oi_change_pct"] == pytest.approx(20.0)
    # Weighted funding bps: (-10*60 + 2*30 + -5*30) / 120 = -690 / 120 = -5.75 bps.
    assert feats["funding_bps"] == pytest.approx(-5.75)
    assert feats["retail_ls"] == pytest.approx(0.82)
    assert feats["basis_bps"] == pytest.approx(-12.0)


def test_fill_rules_exact_pending_fallback_and_no_fill():
    anchor = T0 + 10 * HOUR
    bar17 = _mbar(anchor + 17 * MINUTE, 100.0)
    bar20 = _mbar(anchor + 20 * MINUTE, 98.5)

    # Exact bar T+17m fills immediately with fill_at = T+18m.
    assert resolve_fill(anchor, anchor + 18 * MINUTE, [bar17, bar20]) == (
        "filled",
        anchor + 17 * MINUTE,
        anchor + 18 * MINUTE,
        100.0,
    )
    # Missing T+17m before T+30m stays pending even if T+20m exists.
    assert resolve_fill(anchor, anchor + 25 * MINUTE, [bar20]) == (
        "pending",
        None,
        None,
        None,
    )
    # At T+30m falls back to first valid bar in [T+17m, T+30m].
    assert resolve_fill(anchor, anchor + 30 * MINUTE, [bar20]) == (
        "filled",
        anchor + 20 * MINUTE,
        anchor + 21 * MINUTE,
        98.5,
    )
    # No valid bar by T+30m -> no_fill.
    assert resolve_fill(anchor, anchor + 30 * MINUTE, []) == (
        "no_fill",
        None,
        None,
        None,
    )


def test_score_path_fill_bar_excluded_sl_funding_floor_and_coverage():
    fill_bar = T0 + 7 * HOUR + 17 * MINUTE  # fill_at = 07:18 UTC
    # 1) High spike on fill bar must NOT trigger SL; clean 72h time exit + funding.
    rows = [_mbar(fill_bar, 100.0, high=150.0, low=95.0, funding_rate=0.001)]
    for i in range(1, 72 * 60 + 1):
        stamp = fill_bar + i * MINUTE
        # Set funding rate at 07:57 (within [08:00-5m, 08:00]); leave later settles None
        # except 16:00 exact.
        if stamp == T0 + 7 * HOUR + 57 * MINUTE:
            rate = 0.002
        elif stamp == T0 + 16 * HOUR:
            rate = -0.001
        else:
            rate = None
        close = 90.0 if i <= 48 * 60 else 80.0
        rows.append(_mbar(stamp, close, high=110.0, low=75.0, funding_rate=rate))

    outcome = score_path(100.0, fill_bar, rows)
    assert outcome["status"] == "scored"
    assert outcome["x1_reason"] == "time"
    assert not outcome["x1_censored"] and not outcome["x2_censored"]
    # 9 settlements in 72h; 2 present (0.002, -0.001), 7 missing.
    assert outcome["x1_funding"] == pytest.approx(0.001)
    assert outcome["x1_funding_missing"] == 7
    assert outcome["x1_ret"] == pytest.approx(0.20 - 0.003 + 0.001)
    # 6 settlements in 48h; 2 present, 4 missing.
    assert outcome["x2_funding"] == pytest.approx(0.001)
    assert outcome["x2_funding_missing"] == 4
    assert outcome["x2_ret"] == pytest.approx(0.10 - 0.003 + 0.001)
    assert outcome["max_up_72h"] == pytest.approx(0.10)
    assert outcome["max_down_72h"] == pytest.approx(-0.25)

    # 2) SL hit at minute 120 with a huge data gap after hour 5:
    # x1 stays SCORED because (fill_bar, stop_bar] has 100% coverage; x2 is censored!
    sl_rows = [_mbar(fill_bar, 100.0)]
    for i in range(1, 121):
        sl_rows.append(
            _mbar(
                fill_bar + i * MINUTE,
                115.0 if i < 120 else 121.0,
                high=115.0 if i < 120 else 125.0,
                low=99.0,
                funding_rate=0.001,
            )
        )
    sl_outcome = score_path(100.0, fill_bar, sl_rows)
    assert sl_outcome["status"] == "scored"
    assert sl_outcome["x1_reason"] == "sl"
    assert not sl_outcome["x1_censored"]
    assert sl_outcome["x1_exit_at"] == fill_bar + 121 * MINUTE
    # 08:00 UTC is inside (07:18, 09:18] with rate 0.001.
    assert sl_outcome["x1_ret"] == pytest.approx(-0.20 - 0.003 + 0.001)
    assert sl_outcome["x2_censored"] is True
    assert sl_outcome["x2_ret"] is None

    # 3) Both exits censored -> status == "censored".
    sparse = [_mbar(fill_bar, 100.0), _mbar(fill_bar + MINUTE, 101.0)]
    censored = score_path(100.0, fill_bar, sparse)
    assert censored["status"] == "censored"
    assert censored["x1_censored"] and censored["x2_censored"]
    assert censored["x1_ret"] is None and censored["x2_ret"] is None

    # 4) x2 floor at -0.95 when coin triples by 48h.
    floor_rows = [_mbar(fill_bar, 100.0)]
    for i in range(1, 48 * 60 + 1):
        floor_rows.append(_mbar(fill_bar + i * MINUTE, 300.0, high=310.0, low=100.0))
    floored = score_path(100.0, fill_bar, floor_rows)
    assert floored["x2_ret"] == pytest.approx(-0.95)


def test_random_peers_deterministic_and_peer_scoring():
    universe = [
        "BTC-USDT-SWAP",
        "ETH-USDT-SWAP",
        "SIG-USDT-SWAP",
        *[f"ALT{i:02d}-USDT-SWAP" for i in range(15)],
    ]
    a = select_random_peers(42, "SIG-USDT-SWAP", universe)
    b = select_random_peers(42, "SIG-USDT-SWAP", list(reversed(universe)))
    assert a == b and len(a) == 10
    assert "BTC-USDT-SWAP" not in a and "ETH-USDT-SWAP" not in a
    assert "SIG-USDT-SWAP" not in a

    fill_bar = T0 + 17 * MINUTE
    # Peer 1: full data, triples -> x1 SL (-0.203), x2 floored (-0.95).
    p1 = [_mbar(fill_bar, 100.0)] + [
        _mbar(fill_bar + i * MINUTE, 300.0, high=300.0, low=100.0)
        for i in range(1, 72 * 60 + 1)
    ]
    # Peer 2: missing data after minute 5 -> forced close at last available (90.0).
    p2 = [_mbar(fill_bar, 100.0), _mbar(fill_bar + 5 * MINUTE, 90.0)]
    rand_x1, rand_x2, rand_forced = score_peers(
        ["P1-USDT-SWAP", "P2-USDT-SWAP"],
        fill_bar,
        {"P1-USDT-SWAP": p1, "P2-USDT-SWAP": p2},
    )
    assert rand_forced == 1
    assert rand_x1 == pytest.approx((-0.203 + (0.10 - 0.003)) / 2)
    assert rand_x2 == pytest.approx((-0.95 + (0.10 - 0.003)) / 2)


@pytest.fixture
async def db():
    dsn = os.getenv("TEST_M2_DATABASE_URL")
    if not dsn:
        pytest.skip("Requires dedicated M2 test database")
    conn = await asyncpg.connect(dsn)
    schema = "cycle_watch_" + uuid4().hex
    try:
        await conn.execute(f"CREATE SCHEMA {schema}")
        await conn.execute(f"SET search_path TO {schema}")
        for table in ("market_features_1m", "feature_hourly"):
            await conn.execute(
                f"CREATE TABLE {table} (LIKE public.{table} "
                "INCLUDING DEFAULTS INCLUDING INDEXES)"
            )
        await conn.execute((SCRIPTS / "migrate_cycle_library.sql").read_text())
        await conn.execute((SCRIPTS / "migrate_complete_cycles.sql").read_text())
        for _ in range(2):
            await conn.execute((SCRIPTS / "migrate_cycle_watch.sql").read_text())
        for _ in range(2):
            await conn.execute((SCRIPTS / "migrate_cycle_watch_kind.sql").read_text())
        for _ in range(2):
            await conn.execute((SCRIPTS / "migrate_squeeze_types.sql").read_text())
        for _ in range(2):
            await conn.execute((SCRIPTS / "migrate_cycle_type_events.sql").read_text())
        for _ in range(2):
            await conn.execute((SCRIPTS / "migrate_paper_short.sql").read_text())
        yield conn
    finally:
        await conn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        await conn.close()


async def _insert_hourly(db, symbol, rows):
    await db.executemany(
        """INSERT INTO feature_hourly
           (symbol, hour, open, high, low, close, oi_usd, funding_avg, funding_minutes,
            account_ls_last, basis_avg, long_liq_usd, short_liq_usd, volume_usd,
            minutes, final_minutes, trade_minutes, oi_minutes, basis_minutes,
            obi_minutes)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,60,60,0,60,60,0)""",
        [
            (
                symbol,
                r["hour"],
                r.get("open", r["close"]),
                r["high"],
                r.get("low", r["close"]),
                r["close"],
                r["oi_usd"],
                r["funding_avg"],
                r["funding_minutes"],
                r["account_ls_last"],
                r["basis_avg"],
                r.get("long_liq_usd", 0.0),
                r.get("short_liq_usd", 0.0),
                r.get("volume_usd", 0.0),
            )
            for r in rows
        ],
    )


async def test_squeeze_on_off_re_on_idempotent_and_cycle_end_closes(db):
    base = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) - DAY
    # Open up-cycle on altcoin + BTC (BTC must be ignored).
    alt_id = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('ALT-USDT-SWAP','up','fast','open',$1,100,$2,$2,150,100,
                   ARRAY['detector'])
           RETURNING id""",
        base,
        base + HOUR,
    )
    await db.execute(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('BTC-USDT-SWAP','up','fast','open',$1,100,$2,$2,150,100,
                   ARRAY['detector'])""",
        base,
        base + HOUR,
    )
    await _insert_hourly(
        db,
        "ALT-USDT-SWAP",
        [_hbar(base, 0, 150, 140, funding_avg=-0.0008, account_ls_last=0.7)],
    )
    await _insert_hourly(
        db,
        "BTC-USDT-SWAP",
        [_hbar(base, 0, 150, 140, funding_avg=-0.0010, account_ls_last=0.7)],
    )

    # Before publication (base + 1h + 12m): bar 0 not usable -> no squeeze yet.
    await cw.run(db, base + HOUR + 12 * MINUTE)
    assert await db.fetchval("SELECT count(*) FROM cycle_watch_squeeze") == 0

    # At publication (base + 1h + 13m): activates once; repeated run is idempotent.
    t_on = base + HOUR + 13 * MINUTE
    await cw.run(db, t_on)
    await cw.run(db, t_on + MINUTE)
    rows = await db.fetch("SELECT * FROM cycle_watch_squeeze ORDER BY id")
    assert len(rows) == 1
    assert rows[0]["cycle_id"] == alt_id and rows[0]["off_at"] is None
    assert rows[0]["funding_bps_on"] == pytest.approx(-8.0)

    # Funding turns strongly positive on a new high at hour 1 -> pump avg > -5 -> off.
    await _insert_hourly(
        db,
        "ALT-USDT-SWAP",
        [_hbar(base, 1, 155, 150, funding_avg=0.0010, account_ls_last=0.9)],
    )
    t_off = base + 2 * HOUR + 13 * MINUTE
    await cw.run(db, t_off)
    await cw.run(db, t_off + MINUTE)
    rows = await db.fetch("SELECT * FROM cycle_watch_squeeze ORDER BY id")
    assert len(rows) == 1 and rows[0]["kind"] == "pump" and rows[0]["off_at"] == t_off

    # Funding plunges again at hour 2 -> re-activation creates a NEW row.
    await _insert_hourly(
        db,
        "ALT-USDT-SWAP",
        [_hbar(base, 2, 160, 155, funding_avg=-0.0030, account_ls_last=0.65)],
    )
    t_reon = base + 3 * HOUR + 13 * MINUTE
    await cw.run(db, t_reon)
    rows = await db.fetch("SELECT * FROM cycle_watch_squeeze ORDER BY id")
    assert len(rows) == 2 and rows[0]["off_at"] == t_off and rows[1]["off_at"] is None
    assert rows[1]["kind"] == "pump"

    # Cycle ends -> active squeeze turns off automatically.
    await db.execute(
        """UPDATE library_cycles
           SET status='complete', end_at=$2, end_reason='round_trip'
           WHERE id=$1""",
        alt_id,
        base + 4 * HOUR,
    )
    t_end = base + 4 * HOUR + 16 * MINUTE
    await cw.run(db, t_end)
    rows = await db.fetch("SELECT * FROM cycle_watch_squeeze ORDER BY id")
    assert len(rows) == 2 and rows[1]["off_at"] == t_end


async def test_squeeze_pump_fall_mutually_exclusive_and_migration_roundtrip(db):
    now_hr = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    base = now_hr - 2 * DAY
    cid = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('EDEN2-USDT-SWAP','up','fast','open',$1,10,$2,$2,100,10,
                   ARRAY['detector'])
           RETURNING id""",
        base,
        base + HOUR,
    )
    # Near high (hour 0 high=100, pump funding -8 bps) -> kind='pump' active.
    await _insert_hourly(
        db,
        "EDEN2-USDT-SWAP",
        [_hbar(base, 0, 100, 95, funding_avg=-0.0008, account_ls_last=0.5)],
    )
    t0 = base + HOUR + 13 * MINUTE
    await cw.run(db, t0)
    active = await db.fetch(
        "SELECT kind, funding_bps_last FROM cycle_watch_squeeze WHERE off_at IS NULL"
    )
    assert [(r["kind"], round(r["funding_bps_last"], 1)) for r in active] == [
        ("pump", -8.0)
    ]

    # Past high: 4 hours after high_hour and price 60 (< 0.85 * 100), after-high funding
    # -40 bps -> 'pump' closes and 'fall' opens!
    await _insert_hourly(
        db,
        "EDEN2-USDT-SWAP",
        [
            _hbar(base, 1, 90, 82, funding_avg=-0.0020, account_ls_last=0.9),
            _hbar(base, 2, 82, 75, funding_avg=-0.0040, account_ls_last=1.1),
            _hbar(base, 3, 76, 68, funding_avg=-0.0050, account_ls_last=1.3),
            _hbar(base, 4, 68, 60, funding_avg=-0.0050, account_ls_last=1.5),
        ],
    )
    t4 = base + 5 * HOUR + 13 * MINUTE
    await cw.run(db, t4)
    active = await db.fetch(
        "SELECT kind, funding_bps_last FROM cycle_watch_squeeze WHERE off_at IS NULL"
    )
    assert [(r["kind"], round(r["funding_bps_last"], 1)) for r in active] == [
        ("fall", -40.0)
    ]
    pump_off = await db.fetchval(
        "SELECT off_at FROM cycle_watch_squeeze WHERE cycle_id=$1 AND kind='pump'",
        cid,
    )
    assert pump_off == t4

    # New high at hour 5 (high=110) re-enters near-high -> closes 'fall', opens 'pump'.
    await _insert_hourly(
        db,
        "EDEN2-USDT-SWAP",
        [_hbar(base, 5, 110, 108, funding_avg=-0.0020, account_ls_last=1.0)],
    )
    t5 = base + 6 * HOUR + 13 * MINUTE
    await cw.run(db, t5)
    active = await db.fetch("SELECT kind FROM cycle_watch_squeeze WHERE off_at IS NULL")
    assert [r["kind"] for r in active] == ["pump"]
    fall_off = await db.fetchval(
        "SELECT off_at FROM cycle_watch_squeeze WHERE cycle_id=$1 AND kind='fall'",
        cid,
    )
    assert fall_off == t5

    # Verify rollback_cycle_watch_kind + remigrate idempotence on live rows.
    await db.execute((SCRIPTS / "rollback_cycle_watch_kind.sql").read_text())
    await db.execute((SCRIPTS / "migrate_cycle_watch_kind.sql").read_text())
    await db.execute((SCRIPTS / "migrate_cycle_watch_kind.sql").read_text())


async def test_rocket_live_only_fill_score_and_http_contract(db):
    now_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    anchor_hour = now_hour - timedelta(days=4)
    start = anchor_hour - 5 * HOUR
    # Signal 1: unblocked fast rocket (hours_up=1, rise=60%, funding=+1 bps).
    c1 = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('ROK1-USDT-SWAP','up','fast','open',$1,100,$2,$2,160,100,
                   ARRAY['detector'])
           RETURNING id""",
        start,
        start + HOUR,
    )
    # Signal 2: blocked rocket (funding = -8 bps), must still be recorded & scored.
    c2 = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('ROK2-USDT-SWAP','up','fast','open',$1,100,$2,$2,160,100,
                   ARRAY['detector'])
           RETURNING id""",
        start,
        start + HOUR,
    )
    # Signal 3: older missed anchor (anchor was 2h earlier -> outside T+30m live window)
    c_old = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('OLD-USDT-SWAP','up','fast','open',$1,100,$2,$2,160,100,
                   ARRAY['detector'])
           RETURNING id""",
        start - 2 * HOUR,
        start - HOUR,
    )
    for sym, fund, origin in (
        ("ROK1-USDT-SWAP", 0.0001, start),
        ("ROK2-USDT-SWAP", -0.0008, start),
        ("OLD-USDT-SWAP", 0.0001, start - 2 * HOUR),
    ):
        await _insert_hourly(
            db,
            sym,
            [
                _hbar(origin, 0, 100, 100, funding_avg=fund),
                _hbar(origin, 1, 160, 150, funding_avg=fund),
                _hbar(origin, 2, 155, 145, funding_avg=fund),
                _hbar(origin, 3, 150, 140, funding_avg=fund),
                _hbar(origin, 4, 145, 138, funding_avg=fund),
            ],
        )

    # Before T+16m -> no rocket recorded yet.
    await cw.run(db, anchor_hour + 15 * MINUTE)
    assert await db.fetchval("SELECT count(*) FROM cycle_watch_rocket") == 0

    # At T+16m -> ROK1 and ROK2 inserted as pending; OLD skipped (past T+30m).
    state = {}
    await cw.run(db, anchor_hour + 16 * MINUTE, state=state)
    rows = await db.fetch("SELECT * FROM cycle_watch_rocket ORDER BY cycle_id")
    assert [r["cycle_id"] for r in rows] == [c1, c2]
    assert [r["blocked"] for r in rows] == [False, True]
    assert [r["status"] for r in rows] == ["pending", "pending"]
    assert c_old not in {r["cycle_id"] for r in rows}

    # Insert fill bar (T+17m) and full 72h minute paths for signals + 2 peers.
    fill_bar = anchor_hour + 17 * MINUTE
    minute_rows = []
    for sym, end_price in (
        ("ROK1-USDT-SWAP", 80.0),
        ("ROK2-USDT-SWAP", 130.0),
        ("PEER1-USDT-SWAP", 95.0),
        ("PEER2-USDT-SWAP", 105.0),
    ):
        minute_rows.append((sym, fill_bar, 100.0, 100.0, 100.0, 0.0))
        for i in range(1, 72 * 60 + 1):
            price = end_price if i >= 60 else 100.0
            minute_rows.append((sym, fill_bar + i * MINUTE, price, price, price, 0.0))
    await db.executemany(
        """INSERT INTO market_features_1m
           (symbol, time, price_high, price_low, price_close, funding_rate,
            is_final, quality, coverage, age_seconds, source_flags)
           VALUES ($1,$2,$3,$4,$5,$6,TRUE,1,1,0,0)""",
        minute_rows,
    )

    # At T+18m -> fills pending rows and freezes peers (state skips hourly scan).
    await cw.run(db, anchor_hour + 18 * MINUTE, state=state)
    filled = await db.fetch("SELECT * FROM cycle_watch_rocket ORDER BY cycle_id")
    assert all(r["status"] == "filled" for r in filled)
    assert all(r["fill_bar_time"] == fill_bar for r in filled)
    assert all(r["fill_at"] == fill_bar + MINUTE for r in filled)
    assert "PEER1-USDT-SWAP" in filled[0]["rand_peers"]
    assert "ROK1-USDT-SWAP" not in filled[0]["rand_peers"]

    # Score once fill_at + 72h + 5m <= now; second run does not re-score.
    score_at = fill_bar + MINUTE + 72 * HOUR + 5 * MINUTE
    await cw.run(db, score_at)
    scored = await db.fetch("SELECT * FROM cycle_watch_rocket ORDER BY cycle_id")
    assert [r["status"] for r in scored] == ["scored", "scored"]
    assert scored[0]["x1_reason"] == "time"
    assert scored[0]["x1_ret"] == pytest.approx(0.20 - 0.003)
    assert scored[1]["x1_reason"] == "sl"
    assert scored[1]["x1_ret"] == pytest.approx(-0.20 - 0.003)
    first_scored_at = scored[0]["scored_at"]
    await cw.run(db, score_at + 10 * MINUTE)
    again = await db.fetchval(
        "SELECT scored_at FROM cycle_watch_rocket WHERE cycle_id=$1", c1
    )
    assert again == first_scored_at

    # Verify read model output directly (HTTP route removed with old pages).
    snapshot = await read_cycle_watch(db, score_at + 10 * MINUTE)
    assert len(snapshot.active_squeeze) == 1
    assert snapshot.active_squeeze[0].symbol == "ROK2-USDT-SWAP"
    assert snapshot.tally.n == 1 and snapshot.tally.scored == 1
    assert snapshot.tally.win_share_x1 == pytest.approx(1.0)
    assert snapshot.blocked_tally.n == 1 and snapshot.blocked_tally.scored == 1
    assert snapshot.blocked_tally.win_share_x1 == pytest.approx(0.0)


async def test_scan_slot_forces_live_window_scan_with_unchanged_watermark(
    db, monkeypatch
):
    now_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    anchor_hour = now_hour - DAY
    start = anchor_hour - 5 * HOUR
    cycle_id = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('SLOT-USDT-SWAP','up','fast','open',$1,100,$2,$2,160,100,
                   ARRAY['detector'])
           RETURNING id""",
        start,
        start + HOUR,
    )
    await _insert_hourly(
        db,
        "SLOT-USDT-SWAP",
        [
            _hbar(start, 0, 100, 100),
            _hbar(start, 1, 160, 150),
            _hbar(start, 2, 155, 145),
            _hbar(start, 3, 150, 140),
            _hbar(start, 4, 145, 138),
        ],
    )

    real_scan = cw._scan_hourly
    scans = []
    fail_once = False

    async def tracked_scan(conn, now, latest_pub, *, venue="okx"):
        scans.append(now)
        if fail_once:
            raise RuntimeError("injected hourly scan error")
        return await real_scan(conn, now, latest_pub, venue=venue)

    monkeypatch.setattr(cw, "_scan_hourly", tracked_scan)
    state = {}

    # :13 publishes the bar (slot 0); too early for live insert.
    await cw.run(db, anchor_hour + 13 * MINUTE, state=state)
    assert len(scans) == 1
    assert state["scan_key"][2] == 0
    assert await db.fetchval("SELECT count(*) FROM cycle_watch_rocket") == 0

    # :14 stays in slot 0 with unchanged watermark -> skipped.
    await cw.run(db, anchor_hour + 14 * MINUTE, state=state)
    assert len(scans) == 1

    # :17 enters slot 1 ([16,20)) with unchanged watermark -> forces scan & inserts.
    await cw.run(db, anchor_hour + 17 * MINUTE, state=state)
    assert len(scans) == 2
    assert state["scan_key"][2] == 1
    rows = await db.fetch("SELECT cycle_id, status FROM cycle_watch_rocket")
    assert [(r["cycle_id"], r["status"]) for r in rows] == [(cycle_id, "pending")]

    # :22 enters slot 2 ([20,25)) -> forces scan, idempotent (no duplicate).
    await cw.run(db, anchor_hour + 22 * MINUTE, state=state)
    assert len(scans) == 3
    assert state["scan_key"][2] == 2
    assert await db.fetchval("SELECT count(*) FROM cycle_watch_rocket") == 1

    # Exception in _scan_hourly must NOT advance state["scan_key"].
    fail_once = True
    with pytest.raises(RuntimeError, match="injected hourly scan error"):
        await cw.run(db, anchor_hour + 26 * MINUTE, state=state)
    assert state["scan_key"][2] == 2
    fail_once = False
    await cw.run(db, anchor_hour + 27 * MINUTE, state=state)
    assert len(scans) == 5
    assert state["scan_key"][2] == 3


def test_evaluate_squeeze_phase_live_overlay_and_fall_min_minutes():
    # High at T0; now = T0 + 4h + 5m -> floor_hour(now) - high_hour = 4h > 3h
    # (even though latest_pub is only T0 + 2h).
    now = T0 + 4 * HOUR + 5 * MINUTE
    latest_pub = latest_published_hour(now)
    base_bars = [
        _hbar(T0, 0, 100, 95, funding_avg=0.0001, funding_minutes=60),
        _hbar(T0, 4, 80, 75, funding_avg=-0.0020, funding_minutes=29),
    ]
    res_short = cw.evaluate_squeeze_phase(base_bars, T0, latest_pub, now=now)
    assert res_short["near_high"] is False
    assert res_short["fall_funding_minutes"] == 29
    assert res_short["active_kind"] is None

    enough_bars = [
        _hbar(T0, 0, 100, 95, funding_avg=0.0001, funding_minutes=60),
        _hbar(T0, 4, 80, 75, funding_avg=-0.0020, funding_minutes=30),
    ]
    res_ok = cw.evaluate_squeeze_phase(enough_bars, T0, latest_pub, now=now)
    assert res_ok["near_high"] is False
    assert res_ok["fall_funding_minutes"] == 30
    assert res_ok["active_kind"] == "fall"
    assert res_ok["fall_funding_bps"] == pytest.approx(-20.0)


async def test_squeeze_minute_overlay_every_minute_and_rocket_isolated(db):
    base = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) - DAY
    # Cycle 1: squeeze activates from provisional minute overlay before hour 1 publishes
    sq_id = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('LIVE-USDT-SWAP','up','fast','open',$1,100,$2,$2,120,100,
                   ARRAY['detector'])
           RETURNING id""",
        base,
        base + HOUR,
    )
    await _insert_hourly(
        db,
        "LIVE-USDT-SWAP",
        [_hbar(base, 0, 100, 95, funding_avg=0.0001, funding_minutes=60)],
    )
    # Cycle 2: has 3 pause hours ONLY if minute overlay were leaked into rockets.
    await db.execute(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('ISO-USDT-SWAP','up','fast','open',$1,100,$2,$2,160,100,
                   ARRAY['detector'])""",
        base - 3 * HOUR,
        base - 2 * HOUR,
    )
    await _insert_hourly(
        db,
        "ISO-USDT-SWAP",
        [
            _hbar(base - 3 * HOUR, 0, 100, 100),
            _hbar(base - 3 * HOUR, 1, 160, 150),
            _hbar(base - 3 * HOUR, 2, 155, 145),
            _hbar(base - 3 * HOUR, 3, 150, 140),
        ],
    )
    # Insert 35 provisional minute rows in unpublished hour (base + 1h).
    # For LIVE: new high 120, funding -20 bps -> weighted (60*1 + 35*-20)/95 = -6.737.
    # For ISO: 3rd pause hour in unpublished hour (must NOT trigger rocket_fade).
    minute_rows = []
    for i in range(35):
        stamp = base + HOUR + i * MINUTE
        minute_rows.append(
            (
                "LIVE-USDT-SWAP",
                stamp,
                120.0,
                115.0,
                118.0,
                -0.0020,
                "VALID",
                1.35,
                "VALID",
                -18.0,
                "VALID",
            )
        )
        minute_rows.append(
            (
                "ISO-USDT-SWAP",
                stamp,
                145.0,
                138.0,
                140.0,
                0.0001,
                "VALID",
                1.0,
                "VALID",
                1.0,
                "VALID",
            )
        )
    await db.executemany(
        """INSERT INTO market_features_1m
           (symbol, time, price_high, price_low, price_close, funding_rate,
            funding_status, account_ls_ratio, account_ls_status,
            basis_mark_index_bps, basis_status,
            is_final, quality, coverage, age_seconds, source_flags)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,FALSE,1,1,0,0)""",
        minute_rows,
    )

    state = {}
    t1 = base + HOUR + 35 * MINUTE
    await cw.run(db, t1, state=state)
    sq_rows = await db.fetch(
        "SELECT cycle_id, kind, funding_bps_last, retail_ls_last, basis_bps_last "
        "FROM cycle_watch_squeeze WHERE off_at IS NULL"
    )
    assert len(sq_rows) == 1
    assert sq_rows[0]["cycle_id"] == sq_id
    assert sq_rows[0]["kind"] == "pump"
    assert sq_rows[0]["funding_bps_last"] == pytest.approx((60 * 1.0 - 35 * 20.0) / 95)
    assert sq_rows[0]["retail_ls_last"] == pytest.approx(1.35)
    assert sq_rows[0]["basis_bps_last"] == pytest.approx(-18.0)
    # Rocket must NOT see unpublished overlay hour.
    assert await db.fetchval("SELECT count(*) FROM cycle_watch_rocket") == 0

    # Add 1 more minute at +35m with deeper funding; same scan_key slot must STILL
    # update squeeze on the very next minute tick.
    await db.execute(
        """INSERT INTO market_features_1m
           (symbol, time, price_high, price_low, price_close, funding_rate,
            funding_status, account_ls_ratio, account_ls_status,
            basis_mark_index_bps, basis_status,
            is_final, quality, coverage, age_seconds, source_flags)
           VALUES ('LIVE-USDT-SWAP',$1,121,116,119,-0.0050,'VALID',
                   1.40,'VALID',-22.0,'VALID',FALSE,1,1,0,0)""",
        base + HOUR + 35 * MINUTE,
    )
    await cw.run(db, base + HOUR + 36 * MINUTE, state=state)
    updated = await db.fetchrow(
        "SELECT funding_bps_last, retail_ls_last FROM cycle_watch_squeeze "
        "WHERE cycle_id=$1 AND off_at IS NULL",
        sq_id,
    )
    assert updated["funding_bps_last"] == pytest.approx(
        (60 * 1.0 - 35 * 20.0 - 50.0) / 96
    )
    assert updated["retail_ls_last"] == pytest.approx(1.40)

    # Verify shared reference_high matches cycle_watch's minute high and ignores
    # any open cycle with trigger_at > now.
    from backend.opportunities import reference_high as rh

    t_check = base + HOUR + 36 * MINUTE
    await db.execute(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('FUTURE-USDT-SWAP','up','fast','open',$1,100,$2,$2,150,100,
                   ARRAY['detector'])""",
        base,
        t_check + HOUR,
    )
    await _insert_hourly(
        db,
        "FUTURE-USDT-SWAP",
        [_hbar(base, 0, 150, 145, funding_avg=-0.0020, funding_minutes=60)],
    )
    await cw.run(db, t_check + MINUTE, state=state)
    refs = await rh.read_open_cycle_highs(
        db, t_check + MINUTE, ["LIVE-USDT-SWAP", "FUTURE-USDT-SWAP"]
    )
    assert refs["LIVE-USDT-SWAP"].high == pytest.approx(121.0)
    assert refs["LIVE-USDT-SWAP"].high_at == base + HOUR + 35 * MINUTE
    assert "FUTURE-USDT-SWAP" not in refs
    assert (
        await db.fetchval(
            "SELECT count(*) FROM cycle_watch_squeeze WHERE symbol='FUTURE-USDT-SWAP'"
        )
        == 0
    )


def test_squeeze_types_migration_mirrored_in_init_db():
    mig = (SCRIPTS / "migrate_squeeze_types.sql").read_text().strip()
    assert mig in (SCRIPTS / "init_db.sql").read_text()


def test_classify_squeeze_type_edges_6h_near_high_ls1_oi_liq_ake_and_null_funding():
    # 1) NOT NULL funding guard: None funding -> never classifies (prevents DB error).
    assert (
        cw.classify_squeeze_type(
            hours_up=3.0,
            rise_pct=45.0,
            funding_bps=None,
            funding_sq=False,
            ls_start=1.3,
            ls_min=0.8,
            ls_now=0.85,
            oi_chg_pct=2.0,
            liq_dom=True,
        )
        is None
    )

    # 2) S2 6h boundary + OI < +15% + liq_dom + squeeze confirmation.
    s2_base = dict(
        hours_up=6.0,
        rise_pct=30.0,
        funding_bps=1.0,
        funding_sq=False,
        ls_start=1.3,
        ls_min=0.95,
        ls_now=1.1,
        oi_chg_pct=14.9,
        liq_dom=True,
    )
    assert cw.classify_squeeze_type(**s2_base) == "s2_rocket"
    # OI == +15% fails S2 (< +15% strict).
    assert cw.classify_squeeze_type(**{**s2_base, "oi_chg_pct": 15.0}) is None
    # liq_dom False fails S2.
    assert cw.classify_squeeze_type(**{**s2_base, "liq_dom": False}) is None
    # hours_up > 6 fails S2.
    assert cw.classify_squeeze_type(**{**s2_base, "hours_up": 6.01}) is None
    # AKE-like long pop (retail stays heavily long & rising, non-negative funding):
    # must NOT be labeled s2_rocket even with liq_dom=True.
    assert (
        cw.classify_squeeze_type(
            hours_up=4.0,
            rise_pct=40.0,
            funding_bps=0.5,
            funding_sq=False,
            ls_start=4.5,
            ls_min=4.5,
            ls_now=4.6,
            oi_chg_pct=1.0,
            liq_dom=True,
        )
        is None
    )
    # Dropping retail (ls_now < ls_start) confirms S2 even if ls_min >= 1.0.
    assert (
        cw.classify_squeeze_type(
            hours_up=4.0,
            rise_pct=40.0,
            funding_bps=0.0,
            funding_sq=False,
            ls_start=1.5,
            ls_min=1.2,
            ls_now=1.2,
            oi_chg_pct=2.0,
            liq_dom=True,
        )
        == "s2_rocket"
    )

    # 3) S1 vs S3 vs NULL (no S1? partial badge): hours_up > 6, ls_min 1.0, OI +30%.
    s1_base = dict(
        hours_up=6.1,
        rise_pct=50.0,
        funding_bps=-8.0,
        funding_sq=True,
        ls_start=1.2,
        ls_min=0.99,
        ls_now=0.99,
        oi_chg_pct=30.0,
        liq_dom=True,
    )
    assert cw.classify_squeeze_type(**s1_base) == "s1_slow"
    # hours_up == 6.0 -> not S1; with ls_min < 1.0 and OI >= 30 -> NULL (no S1?).
    assert cw.classify_squeeze_type(**{**s1_base, "hours_up": 6.0}) is None
    # OI +29.9% -> NULL (no S1? partial badge).
    assert cw.classify_squeeze_type(**{**s1_base, "oi_chg_pct": 29.9}) is None
    # liq_dom False -> NULL.
    assert cw.classify_squeeze_type(**{**s1_base, "liq_dom": False}) is None
    # ls_min == 1.0 -> S3 (not S1!).
    assert cw.classify_squeeze_type(**{**s1_base, "ls_min": 1.0}) == "s3_retail_long"

    # 4) Near-high 0.85 / 3h boundary + min hourly <= -10 bps widens funding_sq.
    now = T0 + 4 * HOUR + 5 * MINUTE
    latest_pub = latest_published_hour(now)
    # 4h after high at T0, price 85 (>= 0.85*100) -> near_high; min hourly -10bp -> pump
    bars_85 = [
        _hbar(T0, 0, 100, 100, funding_avg=-0.0010, account_ls_last=1.2),
        _hbar(T0, 4, 90, 85, funding_avg=0.0004, account_ls_last=1.3),
    ]
    res_85 = cw.evaluate_squeeze_phase(
        bars_85, T0, latest_pub, now=now, start_price=80.0
    )
    assert res_85["near_high"] is True
    assert res_85["funding_sq"] is True
    assert res_85["active_kind"] == "pump"
    assert res_85["squeeze_type"] == "s3_retail_long"

    # Price 84.9 (< 0.85*100) and 4h past high -> past high, NOT pump.
    bars_84 = [
        _hbar(T0, 0, 100, 100, funding_avg=-0.0010, account_ls_last=1.2),
        _hbar(T0, 4, 86, 84.9, funding_avg=-0.0008, account_ls_last=1.3),
    ]
    res_84 = cw.evaluate_squeeze_phase(
        bars_84, T0, latest_pub, now=now, start_price=80.0
    )
    assert res_84["near_high"] is False
    assert res_84["active_kind"] == "fall"
    assert res_84["squeeze_type"] is None

    # S2 with no valid funding at all -> NOT NULL guard keeps active_kind=None.
    bars_no_fund = [
        _hbar(
            T0,
            0,
            100,
            100,
            oi_usd=10000,
            funding_avg=None,
            funding_minutes=0,
            account_ls_last=0.8,
            short_liq_usd=50000,
            long_liq_usd=1000,
        ),
        _hbar(
            T0,
            2,
            140,
            138,
            oi_usd=14000,
            funding_avg=None,
            funding_minutes=0,
            account_ls_last=0.75,
            short_liq_usd=50000,
            long_liq_usd=1000,
        ),
    ]
    res_nf = cw.evaluate_squeeze_phase(
        bars_no_fund,
        T0,
        latest_published_hour(T0 + 3 * HOUR + 15 * MINUTE),
        now=T0 + 3 * HOUR + 15 * MINUTE,
        start_price=100.0,
    )
    assert res_nf["active_kind"] is None


async def test_squeeze_type_updates_in_place_and_rollback_roundtrip(db):
    base = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0) - DAY
    cid = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('EVO-USDT-SWAP','up','fast','open',$1,100,$2,$2,140,100,
                   ARRAY['detector'])
           RETURNING id""",
        base,
        base + HOUR,
    )
    # Hour 0..2: fast rocket (+40%, 2h, flat coin-OI 100->100, short liq dom,
    # funding +1bp, retail < 1) -> opens kind='pump' as s2_rocket!
    await _insert_hourly(
        db,
        "EVO-USDT-SWAP",
        [
            _hbar(
                base,
                0,
                100,
                100,
                oi_usd=10000,
                funding_avg=0.0001,
                account_ls_last=0.9,
                short_liq_usd=10000,
                long_liq_usd=1000,
            ),
            _hbar(
                base,
                2,
                140,
                140,
                oi_usd=14000,
                funding_avg=0.0001,
                account_ls_last=0.85,
                short_liq_usd=40000,
                long_liq_usd=2000,
            ),
        ],
    )
    t2 = base + 3 * HOUR + 15 * MINUTE
    await cw.run(db, t2)
    rows_t2 = await db.fetch(
        "SELECT id, kind, squeeze_type, metrics FROM cycle_watch_squeeze "
        "WHERE cycle_id=$1 AND off_at IS NULL",
        cid,
    )
    assert len(rows_t2) == 1
    first_id = rows_t2[0]["id"]
    assert rows_t2[0]["kind"] == "pump"
    assert rows_t2[0]["squeeze_type"] == "s2_rocket"

    # Hour 7: matures into slow squeeze (hours_up=7 > 6, coin-OI 100 -> 160 = +60%,
    # negative funding -12bp, ls_min=0.75, short liq dom) -> updates SAME row in place!
    await _insert_hourly(
        db,
        "EVO-USDT-SWAP",
        [
            _hbar(
                base,
                7,
                180,
                180,
                oi_usd=28800,
                funding_avg=-0.0018,
                account_ls_last=0.75,
                short_liq_usd=90000,
                long_liq_usd=5000,
            )
        ],
    )
    t7 = base + 8 * HOUR + 15 * MINUTE
    await cw.run(db, t7)
    rows_t7 = await db.fetch(
        "SELECT id, kind, squeeze_type, off_at FROM cycle_watch_squeeze "
        "WHERE cycle_id=$1 ORDER BY id",
        cid,
    )
    assert len(rows_t7) == 1
    assert rows_t7[0]["id"] == first_id
    assert rows_t7[0]["off_at"] is None
    assert rows_t7[0]["squeeze_type"] == "s1_slow"

    active_models = await read_cycle_watch(db, t7)
    assert len(active_models.active_squeeze) == 1
    assert active_models.active_squeeze[0].squeeze_type == "s1_slow"
    assert active_models.active_squeeze[0].metrics is not None
    assert active_models.active_squeeze[0].metrics["oi_chg_pct"] >= 30.0

    # Rollback + remigrate idempotence on live rows.
    await db.execute((SCRIPTS / "rollback_squeeze_types.sql").read_text())
    await db.execute((SCRIPTS / "migrate_squeeze_types.sql").read_text())
    await db.execute((SCRIPTS / "migrate_squeeze_types.sql").read_text())


def test_cycle_type_events_migration_mirrored_in_init_db():
    mig = (SCRIPTS / "migrate_cycle_type_events.sql").read_text().strip()
    assert mig in (SCRIPTS / "init_db.sql").read_text()


def test_rise_s4_and_top_types_t1_t2_t3_t4_boundaries_and_precedence():
    # S4 boundaries: not funding_sq, coin-OI >= +15%, hours_up > 6.
    assert (
        cw.classify_rise_type(
            squeeze_type=None, funding_sq=False, hours_up=6.1, oi_chg_pct=15.0
        )
        == "s4_build"
    )
    assert (
        cw.classify_rise_type(
            squeeze_type=None, funding_sq=False, hours_up=6.0, oi_chg_pct=20.0
        )
        is None
    )
    assert (
        cw.classify_rise_type(
            squeeze_type=None, funding_sq=False, hours_up=8.0, oi_chg_pct=14.9
        )
        is None
    )
    assert (
        cw.classify_rise_type(
            squeeze_type=None, funding_sq=True, hours_up=8.0, oi_chg_pct=40.0
        )
        is None
    )

    # T1 boundaries: climax + within 6h + price <= 0.90 * H.
    t1_base = dict(
        elapsed_h=6.0,
        running_high=100.0,
        cur_price=90.0,
        is_climax=True,
        fall_funding_bps=1.0,
        fall_funding_minutes=60,
        oi_chg_from_h=-20.0,
        min_low_since_h=90.0,
        ls_at_h=0.9,
        funding_at_h_bps=-1.0,
        after_long_liq=0.0,
        after_short_liq=0.0,
    )
    assert cw.classify_top_type(**t1_base) == "t1_blowoff"
    assert cw.classify_top_type(**{**t1_base, "elapsed_h": 6.01}) is None
    assert cw.classify_top_type(**{**t1_base, "cur_price": 90.01}) is None
    assert cw.classify_top_type(**{**t1_base, "is_climax": False}) is None

    # T2 boundaries: >= 3h, price < 0.85 * H (strict), funding < -5bp (>=30m), OI >= -10
    t2_base = dict(
        elapsed_h=3.0,
        running_high=100.0,
        cur_price=84.99,
        is_climax=False,
        fall_funding_bps=-5.1,
        fall_funding_minutes=30,
        oi_chg_from_h=-10.0,
        min_low_since_h=84.0,
        ls_at_h=0.9,
        funding_at_h_bps=-2.0,
        after_long_liq=0.0,
        after_short_liq=0.0,
    )
    assert cw.classify_top_type(**t2_base) == "t2_post_short"
    assert cw.classify_top_type(**{**t2_base, "cur_price": 85.0}) is None
    assert cw.classify_top_type(**{**t2_base, "elapsed_h": 2.99}) is None
    assert cw.classify_top_type(**{**t2_base, "fall_funding_minutes": 29}) is None
    assert cw.classify_top_type(**{**t2_base, "oi_chg_from_h": -10.1}) is None

    # T3 boundaries: >= 12h, not climax, lows >= 0.90*H, OI <= +10% (negative allowed).
    t3_base = dict(
        elapsed_h=12.0,
        running_high=100.0,
        cur_price=92.0,
        is_climax=False,
        fall_funding_bps=1.0,
        fall_funding_minutes=720,
        oi_chg_from_h=10.0,
        min_low_since_h=90.0,
        ls_at_h=0.9,
        funding_at_h_bps=-1.0,
        after_long_liq=0.0,
        after_short_liq=0.0,
    )
    assert cw.classify_top_type(**t3_base) == "t3_platform"
    assert cw.classify_top_type(**{**t3_base, "oi_chg_from_h": -25.0}) == "t3_platform"
    assert cw.classify_top_type(**{**t3_base, "oi_chg_from_h": 10.1}) is None
    assert cw.classify_top_type(**{**t3_base, "elapsed_h": 11.99}) is None
    assert cw.classify_top_type(**{**t3_base, "min_low_since_h": 89.99}) is None
    assert cw.classify_top_type(**{**t3_base, "is_climax": True}) is None

    # T4 boundaries: ls_at_h >= 1.2, funding >= 0, >= 1h, STRICT long > short, <= 0.95*H
    t4_base = dict(
        elapsed_h=1.0,
        running_high=100.0,
        cur_price=95.0,
        is_climax=False,
        fall_funding_bps=1.0,
        fall_funding_minutes=60,
        oi_chg_from_h=20.0,
        min_low_since_h=94.0,
        ls_at_h=1.2,
        funding_at_h_bps=0.0,
        after_long_liq=100.0,
        after_short_liq=0.0,
    )
    assert cw.classify_top_type(**t4_base) == "t4_long_crowd"
    # Both sides $0 MUST NOT trigger T4 (strict >).
    assert (
        cw.classify_top_type(
            **{**t4_base, "after_long_liq": 0.0, "after_short_liq": 0.0}
        )
        is None
    )
    assert (
        cw.classify_top_type(
            **{**t4_base, "after_long_liq": 50.0, "after_short_liq": 50.0}
        )
        is None
    )
    assert cw.classify_top_type(**{**t4_base, "elapsed_h": 0.99}) is None
    assert cw.classify_top_type(**{**t4_base, "cur_price": 95.01}) is None
    assert cw.classify_top_type(**{**t4_base, "ls_at_h": 1.19}) is None
    assert cw.classify_top_type(**{**t4_base, "funding_at_h_bps": -0.01}) is None

    # Precedence T1 > T2 > T3 > T4.
    all_t1_t2_t4 = dict(
        elapsed_h=4.0,
        running_high=100.0,
        cur_price=80.0,
        is_climax=True,
        fall_funding_bps=-8.0,
        fall_funding_minutes=120,
        oi_chg_from_h=5.0,
        min_low_since_h=80.0,
        ls_at_h=1.5,
        funding_at_h_bps=2.0,
        after_long_liq=500.0,
        after_short_liq=100.0,
    )
    assert cw.classify_top_type(**all_t1_t2_t4) == "t1_blowoff"
    assert (
        cw.classify_top_type(**{**all_t1_t2_t4, "is_climax": False}) == "t2_post_short"
    )
    t3_and_t4 = {
        **t3_base,
        "cur_price": 94.0,
        "ls_at_h": 1.5,
        "funding_at_h_bps": 1.0,
        "after_long_liq": 500.0,
        "after_short_liq": 100.0,
    }
    assert cw.classify_top_type(**t3_and_t4) == "t3_platform"
    t4_only = {**t3_and_t4, "min_low_since_h": 89.0}
    assert cw.classify_top_type(**t4_only) == "t4_long_crowd"

    # Full evaluate_squeeze_phase: climax vol >= 3x vol_p0 and S4 never makes squeeze.
    bars_s4 = [
        _hbar(T0, 0, 100, 100, oi_usd=10000, funding_avg=0.0001, volume_usd=1000),
        _hbar(T0, 7, 130, 128, oi_usd=16000, funding_avg=0.0002, volume_usd=1500),
    ]
    res_s4 = cw.evaluate_squeeze_phase(
        bars_s4,
        T0,
        T0 + 7 * HOUR,
        now=T0 + 7 * HOUR + 30 * MINUTE,
        start_price=100.0,
        vol_p0=1000.0,
    )
    assert res_s4["active_kind"] is None
    assert res_s4["squeeze_type"] is None
    assert res_s4["rise_type"] == "s4_build"

    bars_t1 = [
        _hbar(T0, 0, 100, 100, oi_usd=10000, volume_usd=1000),
        _hbar(
            T0,
            2,
            150,
            148,
            oi_usd=15000,
            short_liq_usd=50000,
            long_liq_usd=5000,
            volume_usd=3000,
        ),
        _hbar(T0, 4, 140, 135, low=134, oi_usd=14000, volume_usd=1200),
    ]
    res_t1 = cw.evaluate_squeeze_phase(
        bars_t1,
        T0,
        T0 + 4 * HOUR,
        now=T0 + 4 * HOUR + 15 * MINUTE,
        start_price=100.0,
        vol_p0=1000.0,
    )
    assert res_t1["top_type"] == "t1_blowoff"
    assert res_t1["top_metrics"]["vol_ratio"] == pytest.approx(3.0)
    # vol_h = 2999 < 3 * 1000 -> no climax -> no T1.
    bars_t1_miss = [bars_t1[0], {**bars_t1[1], "volume_usd": 2999.0}, bars_t1[2]]
    res_t1_miss = cw.evaluate_squeeze_phase(
        bars_t1_miss,
        T0,
        T0 + 4 * HOUR,
        now=T0 + 4 * HOUR + 15 * MINUTE,
        start_price=100.0,
        vol_p0=1000.0,
    )
    assert res_t1_miss["top_type"] is None


def test_type_event_outcomes_causality_censoring_and_new_high():
    entry_bar = T0 + HOUR
    # Poison bars AT and BEFORE entry_bar must be completely ignored (causality!).
    poison = [
        _mbar(entry_bar - MINUTE, 100.0, high=999.0, low=1.0),
        _mbar(entry_bar, 100.0, high=999.0, low=1.0),
    ]
    clean_72h = [
        _mbar(
            entry_bar + i * MINUTE,
            90.0 if i == 24 * 60 else (80.0 if i == 72 * 60 else 95.0),
            high=105.0,
            low=85.0 if i <= 24 * 60 else 75.0,
        )
        for i in range(1, 72 * 60 + 1)
    ]
    scored = cw.score_type_event_outcomes(
        100.0, 110.0, entry_bar, poison + clean_72h, entry_bar + 73 * HOUR
    )
    assert scored["censored"] is False
    assert scored["ret_24h"] == pytest.approx(-0.10)
    assert scored["ret_72h"] == pytest.approx(-0.20)
    assert scored["max_drop_24h"] == pytest.approx(-0.15)
    assert scored["max_drop_72h"] == pytest.approx(-0.25)
    assert scored["new_high_72h"] is False
    assert scored["filled_at"] == entry_bar + 73 * HOUR

    # One bar strictly after entry exceeding ref_high -> new_high_72h True.
    with_breakout = list(clean_72h)
    with_breakout[10] = _mbar(entry_bar + 11 * MINUTE, 108.0, high=110.01, low=95.0)
    scored_nh = cw.score_type_event_outcomes(
        100.0, 110.0, entry_bar, poison + with_breakout, entry_bar + 73 * HOUR
    )
    assert scored_nh["new_high_72h"] is True

    # Coverage < 95% -> censored True, returns None.
    sparse = clean_72h[:100]
    censored = cw.score_type_event_outcomes(
        100.0, 110.0, entry_bar, poison + sparse, entry_bar + 73 * HOUR
    )
    assert censored["censored"] is True
    assert censored["ret_24h"] is None
    assert censored["ret_72h"] is None
    assert censored["new_high_72h"] is None


async def test_cycle_type_events_live_lifecycle_vol_p0_cache_and_rollback(db):
    from backend.opportunities.cycle_watch_read import read_active_cycle_types

    now_hr = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    base = now_hr - 4 * DAY
    # Seed 7d pre-start volume for vol_P0 = 1000.
    await _insert_hourly(
        db,
        "CYC-USDT-SWAP",
        [
            _hbar(base, -24, 100, 100, volume_usd=1000.0),
            _hbar(base, -12, 100, 100, volume_usd=1000.0),
        ],
    )
    cid = await db.fetchval(
        """INSERT INTO library_cycles
           (symbol, direction, kind, status, start_at, start_price, trigger_at,
            extreme_at, extreme_price, base30, sources)
           VALUES ('CYC-USDT-SWAP','up','multi','open',$1,100,$2,$2,140,100,
                   ARRAY['detector'])
           RETURNING id""",
        base,
        base + HOUR,
    )
    # Hours 0..7: S4 build-up (not funding_sq, hours_up=7 > 6, coin-OI +30%).
    await _insert_hourly(
        db,
        "CYC-USDT-SWAP",
        [
            _hbar(base, 0, 100, 100, oi_usd=10000, funding_avg=0.0001, volume_usd=1000),
            _hbar(base, 7, 140, 138, oi_usd=17940, funding_avg=0.0001, volume_usd=1200),
        ],
    )

    class CountingDB:
        def __init__(self, inner):
            self.inner = inner
            self.vol_p0_queries = 0

        async def fetch(self, sql, *args, **kwargs):
            if sql == cw.VOL_P0_BATCH_SQL:
                self.vol_p0_queries += 1
            return await self.inner.fetch(sql, *args, **kwargs)

        async def fetchval(self, sql, *args, **kwargs):
            return await self.inner.fetchval(sql, *args, **kwargs)

        async def execute(self, sql, *args, **kwargs):
            return await self.inner.execute(sql, *args, **kwargs)

    wrapped = CountingDB(db)
    state: dict = {}
    t_s4 = base + 8 * HOUR + 15 * MINUTE
    await cw.run(wrapped, t_s4, state=state)
    # S4 never creates a cycle_watch_squeeze row, only a rise event.
    assert await db.fetchval("SELECT count(*) FROM cycle_watch_squeeze") == 0
    s4_rows = await db.fetch(
        "SELECT kind, type, cleared_at FROM cycle_type_events WHERE cycle_id=$1", cid
    )
    assert [(r["kind"], r["type"], r["cleared_at"]) for r in s4_rows] == [
        ("rise", "s4_build", None)
    ]
    assert wrapped.vol_p0_queries == 1

    # Second tick with same state must hit vol_P0 cache (0 new VOL_P0_BATCH_SQL calls)
    # and MUST NOT duplicate s4_build.
    await cw.run(wrapped, t_s4 + MINUTE, state=state)
    assert wrapped.vol_p0_queries == 1
    assert await db.fetchval("SELECT count(*) FROM cycle_type_events") == 1

    # Missing final entry bar past +15m -> censored=TRUE, filled_at=now.
    # (Non-final minute rows MUST NOT be used for entry_price!)
    entry_t = await db.fetchval(
        "SELECT entry_bar_time FROM cycle_type_events WHERE type='s4_build'"
    )
    await db.execute(
        """INSERT INTO market_features_1m
           (symbol, time, price_high, price_low, price_close,
            is_final, quality, coverage, age_seconds, source_flags)
           VALUES ('CYC-USDT-SWAP',$1,140,136,138,FALSE,1,1,0,0)""",
        entry_t,
    )
    await cw._fill_cycle_type_outcomes(db, entry_t + 16 * MINUTE)
    s4_filled = await db.fetchrow(
        "SELECT entry_price, censored, filled_at FROM cycle_type_events "
        "WHERE type='s4_build'"
    )
    assert s4_filled["entry_price"] is None
    assert s4_filled["censored"] is True
    assert s4_filled["filled_at"] == entry_t + 16 * MINUTE

    # Hours 8..19: T3 platform (>= 12h past h_H=7, all lows >= 0.90*140=126, OI flat).
    await _insert_hourly(
        db,
        "CYC-USDT-SWAP",
        [
            _hbar(
                base,
                h,
                136,
                132,
                low=128,
                oi_usd=17200,
                funding_avg=0.0001,
                volume_usd=900,
            )
            for h in range(8, 20)
        ],
    )
    t_t3 = base + 20 * HOUR + 15 * MINUTE
    await cw.run(wrapped, t_t3, state=state)
    await cw.run(wrapped, t_t3 + MINUTE, state=state)
    t3_rows = await db.fetch(
        "SELECT id, type, cleared_at, clear_reason FROM cycle_type_events "
        "WHERE cycle_id=$1 AND kind='top'",
        cid,
    )
    assert len(t3_rows) == 1
    assert t3_rows[0]["type"] == "t3_platform"
    assert t3_rows[0]["cleared_at"] is None

    # Hour 20: platform breaks (< 0.90*140 = 126) -> cleared with clear_reason='broke'.
    await _insert_hourly(
        db,
        "CYC-USDT-SWAP",
        [
            _hbar(
                base,
                20,
                130,
                122,
                low=120,
                oi_usd=16000,
                funding_avg=0.0001,
                volume_usd=1000,
            )
        ],
    )
    t_broke = base + 21 * HOUR + 15 * MINUTE
    await cw.run(wrapped, t_broke, state=state)
    t3_after = await db.fetchrow(
        "SELECT cleared_at, clear_reason FROM cycle_type_events WHERE id=$1",
        t3_rows[0]["id"],
    )
    assert t3_after["cleared_at"] == t_broke
    assert t3_after["clear_reason"] == "broke"

    # Hour 22: new climax high (H=180, vol=3500 >= 3*1000, short_liq > long_liq), then
    # hour 24 drops >= 10% to 160 -> T1 fires.
    await _insert_hourly(
        db,
        "CYC-USDT-SWAP",
        [
            _hbar(
                base,
                22,
                180,
                178,
                low=140,
                oi_usd=24000,
                short_liq_usd=60000,
                long_liq_usd=5000,
                volume_usd=3500,
            ),
            _hbar(base, 24, 170, 160, low=158, oi_usd=22000, volume_usd=1100),
        ],
    )
    t_t1 = base + 25 * HOUR + 15 * MINUTE
    await cw.run(wrapped, t_t1, state=state)
    t1_row = await db.fetchrow(
        "SELECT id, type, ref_high_at, cleared_at FROM cycle_type_events "
        "WHERE cycle_id=$1 AND kind='top' AND cleared_at IS NULL",
        cid,
    )
    assert t1_row is not None
    assert t1_row["type"] == "t1_blowoff"
    assert t1_row["ref_high_at"] == base + 22 * HOUR

    # Hour 26: genuine NEW high (H=200) -> clears T1 with clear_reason='new_high'!
    await _insert_hourly(
        db,
        "CYC-USDT-SWAP",
        [_hbar(base, 26, 200, 198, low=165, oi_usd=28000, volume_usd=1200)],
    )
    t_nh = base + 27 * HOUR + 15 * MINUTE
    await cw.run(wrapped, t_nh, state=state)
    t1_cleared = await db.fetchrow(
        "SELECT cleared_at, clear_reason FROM cycle_type_events WHERE id=$1",
        t1_row["id"],
    )
    assert t1_cleared["cleared_at"] == t_nh
    assert t1_cleared["clear_reason"] == "new_high"

    # Hours 27..30: drop < 0.85*200 (165), negative funding -12bp, flat OI -> T2 subtype
    # stored on squeeze 'fall' row metrics AND recorded in cycle_type_events!
    await _insert_hourly(
        db,
        "CYC-USDT-SWAP",
        [
            _hbar(
                base,
                h,
                172,
                165,
                low=164,
                oi_usd=23500,
                funding_avg=-0.0012,
                funding_minutes=60,
                volume_usd=1000,
            )
            for h in range(27, 31)
        ],
    )
    t_t2 = base + 31 * HOUR + 15 * MINUTE
    await cw.run(wrapped, t_t2, state=state)
    fall_sq = await db.fetchrow(
        "SELECT kind, metrics FROM cycle_watch_squeeze "
        "WHERE cycle_id=$1 AND off_at IS NULL",
        cid,
    )
    assert fall_sq is not None and fall_sq["kind"] == "fall"
    assert "t2_post_short" in str(fall_sq["metrics"])
    active_types = await read_active_cycle_types(db)
    assert any(ev.kind == "top" and ev.type == "t2_post_short" for ev in active_types)

    # Closing the cycle clears active type events with clear_reason='cycle_end'.
    await db.execute(
        "UPDATE library_cycles SET status='complete', end_at=$2, "
        "end_reason='round_trip' WHERE id=$1",
        cid,
        t_t2 + MINUTE,
    )
    t_end = t_t2 + 2 * MINUTE
    await cw.run(wrapped, t_end, state=state)
    assert (
        await db.fetchval(
            "SELECT count(*) FROM cycle_type_events WHERE cleared_at IS NULL"
        )
        == 0
    )
    ended_reasons = await db.fetch(
        "SELECT clear_reason FROM cycle_type_events WHERE cleared_at=$1", t_end
    )
    assert {r["clear_reason"] for r in ended_reasons} == {"cycle_end"}

    # Rollback + remigrate idempotence.
    await db.execute((SCRIPTS / "rollback_paper_short.sql").read_text())
    await db.execute((SCRIPTS / "rollback_cycle_type_events.sql").read_text())
    await db.execute((SCRIPTS / "migrate_cycle_type_events.sql").read_text())
    await db.execute((SCRIPTS / "migrate_cycle_type_events.sql").read_text())
    await db.execute((SCRIPTS / "migrate_paper_short.sql").read_text())
    await db.execute((SCRIPTS / "migrate_paper_short.sql").read_text())


def test_paper_short_migration_mirrored_in_init_db():
    mig = (SCRIPTS / "migrate_paper_short.sql").read_text().strip()
    assert mig in (SCRIPTS / "init_db.sql").read_text()


def test_cycle_watch_sql_casts_param_interval_arithmetic():
    import re

    bare_param_interval = re.compile(r"\$\d+\s*[+-]\s*interval\b", re.IGNORECASE)
    assert "$2::timestamptz - interval '5 minutes'" in cw.PAPER_SHORT_MINUTES_SQL
    for name, value in vars(cw).items():
        if name.endswith("_SQL") and isinstance(value, str):
            msg = f"{name} has untyped $N +/- interval; add ::timestamptz"
            assert bare_param_interval.search(value) is None, msg


def test_paper_short_e1a_stop_time_skip_carry_censor_and_no_lookahead():
    # Entry at 07:10 UTC -> fill_at 07:11 UTC; 6 settlements in 48h (08,16,00,...).
    entry_bar = T0 + 7 * HOUR + 10 * MINUTE
    # Poison bars at and before entry_bar MUST NOT trigger stop or affect close/cov.
    poison = [
        _mbar(entry_bar - MINUTE, 100.0, high=999.0, low=1.0, funding_rate=0.05),
        _mbar(entry_bar, 100.0, high=999.0, low=1.0, funding_rate=0.05),
    ]

    # 1) Time exit at 48h + carry sign (short RECEIVES positive funding).
    rows_time = list(poison)
    for i in range(1, 48 * 60 + 1):
        t = entry_bar + i * MINUTE
        px = 85.0 if i == 48 * 60 else 95.0
        # Positive +0.001 at first settlement (08:00), -0.0004 at second (16:00).
        rate = 0.0
        if t == T0 + 8 * HOUR:
            rate = 0.001
        elif t == T0 + 16 * HOUR:
            rate = -0.0004
        rows_time.append(_mbar(t, px, high=105.0, low=84.0, funding_rate=rate))
    res_time = cw.score_paper_short_e1a(100.0, 110.0, entry_bar, rows_time)
    assert res_time["reason"] == "time"
    assert res_time["censored"] is False
    assert res_time["gross"] == pytest.approx(0.15)
    assert res_time["carry"] == pytest.approx(0.0006)
    assert res_time["net"] == pytest.approx(0.15 - 0.003 + 0.0006)
    assert res_time["exit_at"] == entry_bar + 48 * HOUR + MINUTE

    # 2) Stop = min(ref_high, entry * 1.20): ref_high=110 tighter than 120.
    rows_stop_h = list(poison)
    for i in range(1, 121):
        t = entry_bar + i * MINUTE
        hi = 112.0 if i == 100 else 104.0
        rate = 0.002 if t == T0 + 8 * HOUR else 0.0
        rows_stop_h.append(_mbar(t, 102.0, high=hi, low=99.0, funding_rate=rate))
    res_stop_h = cw.score_paper_short_e1a(100.0, 110.0, entry_bar, rows_stop_h)
    assert res_stop_h["reason"] == "stop"
    assert res_stop_h["censored"] is False
    assert res_stop_h["gross"] == pytest.approx(-0.10)
    assert res_stop_h["carry"] == pytest.approx(0.002)
    assert res_stop_h["net"] == pytest.approx(-0.10 - 0.003 + 0.002)
    assert res_stop_h["exit_at"] == entry_bar + 101 * MINUTE

    # 3) Stop capped at +20% when ref_high = 150.
    rows_stop_cap = list(poison)
    for i in range(1, 40):
        t = entry_bar + i * MINUTE
        hi = 123.0 if i == 25 else 115.0
        rows_stop_cap.append(_mbar(t, 114.0, high=hi, low=100.0, funding_rate=0.0))
    res_stop_cap = cw.score_paper_short_e1a(100.0, 150.0, entry_bar, rows_stop_cap)
    assert res_stop_cap["reason"] == "stop"
    assert res_stop_cap["gross"] == pytest.approx(-0.20)
    assert res_stop_cap["net"] == pytest.approx(-0.20 - 0.003)

    # 4) entry >= ref_high -> skipped (no fake profit on negative stop distance).
    skip_eq = cw.score_paper_short_e1a(110.0, 110.0, entry_bar, rows_time)
    skip_gt = cw.score_paper_short_e1a(115.0, 110.0, entry_bar, rows_time)
    for skipped in (skip_eq, skip_gt):
        assert skipped["reason"] == "skipped_entry_ge_high"
        assert skipped["censored"] is False
        assert skipped["net"] is None

    # 5) Coverage < 95% -> censored.
    sparse = poison + [_mbar(entry_bar + i * MINUTE, 95.0) for i in range(1, 100)]
    res_cens = cw.score_paper_short_e1a(100.0, 110.0, entry_bar, sparse)
    assert res_cens["reason"] == "censored"
    assert res_cens["censored"] is True
    assert res_cens["net"] is None


def test_paper_short_e1b_hourly_and_alt_baseline():
    start_h = T0 + HOUR
    # Build 49 hourly bars: trough low=80 at k=4, squeeze bounce at k=7 (close=88
    # >= 1.08*80=86.4, short_liq > long_liq, funding < -5bp) -> exit at open(k=8)=89.
    bars = []
    for k in range(49):
        open_px = 89.0 if k == 8 else 95.0
        close_px = 88.0 if k == 7 else (82.0 if k == 4 else 90.0)
        low_px = 80.0 if k == 4 else 85.0
        high_px = 96.0
        s_liq = 50000.0 if k == 7 else 0.0
        l_liq = 5000.0 if k == 7 else 0.0
        fund = -0.0010 if k == 7 else 0.0
        bars.append(
            _hbar(
                start_h,
                k,
                high_px,
                close_px,
                open_px=open_px,
                low=low_px,
                funding_avg=fund,
                account_ls_last=1.1,
                short_liq_usd=s_liq,
                long_liq_usd=l_liq,
            )
        )
    e1b_sq = cw.score_paper_short_e1b_hourly(bars, start_h, 115.0, entry_price=100.0)
    assert e1b_sq["reason"] == "squeeze_exit"
    # gross = 1 - 89/100 = 0.11, carry = -0.0010/8, fee = 0.003
    assert e1b_sq["net"] == pytest.approx(0.11 - 0.003 - 0.0010 / 8.0)

    # Also triggers via ls drop (ls < ls_low and ls < 1.0) even with positive funding.
    bars_ls = [dict(b, funding_avg=0.0002) for b in bars]
    bars_ls[4]["account_ls_last"] = 1.2
    bars_ls[7]["account_ls_last"] = 0.9
    e1b_ls = cw.score_paper_short_e1b_hourly(bars_ls, start_h, 115.0, entry_price=100.0)
    assert e1b_ls["reason"] == "squeeze_exit"

    # Stop triggers before bounce when high >= min(ref_high, entry*1.20).
    bars_stop = [dict(b) for b in bars]
    bars_stop[2]["high"] = 116.0
    e1b_stop = cw.score_paper_short_e1b_hourly(
        bars_stop, start_h, 115.0, entry_price=100.0
    )
    assert e1b_stop["reason"] == "stop"
    assert e1b_stop["net"] == pytest.approx(-0.15 - 0.003)

    # Matched hourly alt baseline (+20% SL / 48h).
    alt_a = [
        _hbar(start_h, k, 105.0, 90.0, open_px=100.0, low=88.0, funding_avg=0.0008)
        for k in range(48)
    ]
    alt_b = [
        _hbar(
            start_h,
            k,
            122.0 if k == 3 else 105.0,
            102.0,
            open_px=100.0,
            low=98.0,
            funding_avg=0.0,
        )
        for k in range(48)
    ]
    alt_mean = cw.compute_paper_short_alt_baseline(
        {"ALTA-USDT-SWAP": alt_a, "ALTB-USDT-SWAP": alt_b}, start_h
    )
    # alt_a: time exit 1 - 90/100 = +0.10, carry = 48*0.0008/8 = +0.0048, -0.003
    net_a = 0.10 - 0.003 + 48 * 0.0008 / 8.0
    # alt_b: stop at k=3 -> -0.20 - 0.003
    net_b = -0.20 - 0.003
    assert alt_mean == pytest.approx((net_a + net_b) / 2.0)


async def test_paper_short_db_pre_deploy_due_time_limit_and_rollback(db):
    from backend.opportunities.cycle_watch_read import read_paper_short_summary

    base = T0  # 2026-12-15 00:00 UTC
    entry_bar = base + 10 * MINUTE  # floor_hour = 00:00 -> due at +49h 15m
    due_at = base + 49 * HOUR + 15 * MINUTE

    # 1) Pre-deploy row marked pre_deploy by migrate_paper_short.sql and excluded.
    await db.execute((SCRIPTS / "rollback_paper_short.sql").read_text())
    pre_id = await db.fetchval(
        """INSERT INTO cycle_type_events
           (symbol, cycle_id, kind, type, first_at, price_at,
            ref_high, ref_high_at, entry_bar_time, entry_price)
           VALUES ('PRE-USDT-SWAP', 1, 'top', 't4_long_crowd', $1, 95.0,
                   110.0, $2, $3, 95.0)
           RETURNING id""",
        base - 5 * DAY,
        base - 5 * DAY - HOUR,
        base - 5 * DAY + MINUTE,
    )
    await db.execute((SCRIPTS / "migrate_paper_short.sql").read_text())
    await db.execute((SCRIPTS / "migrate_paper_short.sql").read_text())
    pre_row = await db.fetchrow(
        "SELECT short_filled_at, short_exit_reason FROM cycle_type_events WHERE id=$1",
        pre_id,
    )
    assert pre_row["short_filled_at"] is not None
    assert pre_row["short_exit_reason"] == "pre_deploy"

    # 2) Seed 3 post-deploy events: T4 (time win), T2 (stop + E1b squeeze), T4 skip.
    t4_id = await db.fetchval(
        """INSERT INTO cycle_type_events
           (symbol, cycle_id, kind, type, first_at, price_at,
            ref_high, ref_high_at, entry_bar_time, entry_price)
           VALUES ('PS1-USDT-SWAP', 10, 'top', 't4_long_crowd', $1, 100.0,
                   112.0, $2, $3, 100.0)
           RETURNING id""",
        entry_bar - MINUTE,
        base - HOUR,
        entry_bar,
    )
    t2_id = await db.fetchval(
        """INSERT INTO cycle_type_events
           (symbol, cycle_id, kind, type, first_at, price_at,
            ref_high, ref_high_at, entry_bar_time, entry_price)
           VALUES ('PS2-USDT-SWAP', 11, 'top', 't2_post_short', $1, 100.0,
                   110.0, $2, $3, 100.0)
           RETURNING id""",
        entry_bar - MINUTE,
        base - 4 * HOUR,
        entry_bar,
    )
    skip_id = await db.fetchval(
        """INSERT INTO cycle_type_events
           (symbol, cycle_id, kind, type, first_at, price_at,
            ref_high, ref_high_at, entry_bar_time, entry_price)
           VALUES ('PS3-USDT-SWAP', 12, 'top', 't4_long_crowd', $1, 115.0,
                   110.0, $2, $3, 115.0)
           RETURNING id""",
        entry_bar - MINUTE,
        base - HOUR,
        entry_bar,
    )

    # Seed 48h of final 1m bars for PS1 (wins -10% drop + positive carry at 08:00)
    # and PS2 (hits stop 110 at minute 90).
    mrows = []
    for i in range(1, 48 * 60 + 1):
        t = entry_bar + i * MINUTE
        px1 = 90.0 if i == 48 * 60 else 96.0
        rate1 = 0.001 if t == base + 8 * HOUR else 0.0
        mrows.append(("PS1-USDT-SWAP", t, 104.0, 89.0, px1, rate1, "VALID"))
        if i <= 120:
            hi2 = 111.0 if i == 90 else 104.0
            mrows.append(("PS2-USDT-SWAP", t, hi2, 95.0, 102.0, -0.001, "VALID"))
    await db.executemany(
        """INSERT INTO market_features_1m
           (symbol, time, price_high, price_low, price_close, funding_rate,
            funding_status, is_final, quality, coverage, age_seconds, source_flags)
           VALUES ($1,$2,$3,$4,$5,$6,$7,TRUE,1,1,0,0)""",
        mrows,
    )

    # Seed 48h hourly bars for ALT1 (alt baseline) and PS2 (hourly E1b squeeze_exit).
    start_h = base + HOUR
    await _insert_hourly(
        db,
        "ALT1-USDT-SWAP",
        [
            _hbar(start_h, k, 104.0, 98.0, open_px=100.0, low=96.0, funding_avg=0.0)
            for k in range(48)
        ],
    )
    ps2_hourly = []
    for k in range(49):
        ps2_hourly.append(
            _hbar(
                start_h,
                k,
                104.0,
                92.0 if k == 6 else (84.0 if k == 3 else 95.0),
                open_px=93.0 if k == 7 else 96.0,
                low=82.0 if k == 3 else 88.0,
                funding_avg=-0.0010 if k == 6 else 0.0,
                account_ls_last=1.1,
                short_liq_usd=40000.0 if k == 6 else 0.0,
                long_liq_usd=5000.0 if k == 6 else 0.0,
            )
        )
    await _insert_hourly(db, "PS2-USDT-SWAP", ps2_hourly)

    # 3) Due-time gate: 1 minute early -> 0 rows filled!
    assert await cw._fill_paper_short_outcomes(db, due_at - MINUTE) == 0

    # 4) At due_at: LIMIT 2 fills PS1 and PS2, leaving PS3 pending for next tick!
    assert await cw._fill_paper_short_outcomes(db, due_at) == 2
    t4_res = await db.fetchrow(
        "SELECT short_exit_reason, short_gross, short_carry, short_net, "
        "short_alt_net, short_censored, short_e1b_reason FROM cycle_type_events "
        "WHERE id=$1",
        t4_id,
    )
    assert t4_res["short_exit_reason"] == "time"
    assert t4_res["short_censored"] is False
    assert t4_res["short_gross"] == pytest.approx(0.10)
    assert t4_res["short_carry"] == pytest.approx(0.001)
    assert t4_res["short_net"] == pytest.approx(0.10 - 0.003 + 0.001)
    assert t4_res["short_alt_net"] is not None
    assert t4_res["short_e1b_reason"] is None

    t2_res = await db.fetchrow(
        "SELECT short_exit_reason, short_net, short_e1b_reason, short_e1b_net "
        "FROM cycle_type_events WHERE id=$1",
        t2_id,
    )
    assert t2_res["short_exit_reason"] == "stop"
    assert t2_res["short_e1b_reason"] == "squeeze_exit"
    assert t2_res["short_e1b_net"] == pytest.approx(0.07 - 0.003 - 0.0010 / 8.0)

    # PS3 still unfilled before second tick; second tick fills it as skipped.
    assert (
        await db.fetchval(
            "SELECT short_filled_at FROM cycle_type_events WHERE id=$1", skip_id
        )
        is None
    )
    assert await cw._fill_paper_short_outcomes(db, due_at + MINUTE) == 1
    assert (
        await db.fetchval(
            "SELECT short_exit_reason FROM cycle_type_events WHERE id=$1", skip_id
        )
        == "skipped_entry_ge_high"
    )

    # 5) Summary excludes pre_deploy, reports n/win_rate/mean_net/mean_excess/badge.
    summary = await read_paper_short_summary(db)
    assert summary.review_date == "2027-01-25"
    by_key = {g.key: g for g in summary.groups}
    assert by_key["t4"].n == 1
    assert by_key["t4"].skipped == 1
    assert by_key["t4"].pending == 0
    assert by_key["t4"].win_rate == pytest.approx(1.0)
    assert by_key["t4"].sample_insufficient is True
    assert by_key["t4"].badge == "样本不足"
    assert by_key["t2_e1a"].n == 1
    assert by_key["t2_e1a"].win_rate == pytest.approx(0.0)
    assert by_key["t2_e1b"].n == 1
    assert by_key["t2_e1b"].win_rate == pytest.approx(1.0)

    # Rollback + remigrate idempotence.
    await db.execute((SCRIPTS / "rollback_paper_short.sql").read_text())
    await db.execute((SCRIPTS / "migrate_paper_short.sql").read_text())
    await db.execute((SCRIPTS / "migrate_paper_short.sql").read_text())


async def test_vol_p0_and_type_event_entry_time_bounds():
    for sql in (cw.VOL_P0_BATCH_SQL, cw.VOL_P0_BINANCE_BATCH_SQL):
        assert "AND f.hour >= $4" in sql
        assert "AND f.hour < $5" in sql
    assert "AND time >= $3 AND time <= $4" in cw.TYPE_EVENT_ENTRY_SQL

    t0 = T0
    t1 = T0 + 12 * HOUR

    class FakeVolDB:
        def __init__(self):
            self.calls: list[tuple[str, tuple]] = []

        async def fetch(self, sql, *args):
            self.calls.append((sql, args))
            return [{"cycle_id": cid, "vol_p0": 500.0} for cid in args[0]]

    open_cycles = [
        {"id": 1, "symbol": "AAA-USDT-SWAP", "start_at": t1},
        {"id": 2, "symbol": "BBB-USDT-SWAP", "start_at": t0},
    ]
    for venue, expected_sql in (
        ("okx", cw.VOL_P0_BATCH_SQL),
        ("binance", cw.VOL_P0_BINANCE_BATCH_SQL),
    ):
        vdb = FakeVolDB()
        res = await cw._load_vol_p0(vdb, open_cycles, state={}, venue=venue)
        assert res == {1: 500.0, 2: 500.0}
        sql, args = vdb.calls[0]
        assert sql == expected_sql
        assert args[3] == t0 - timedelta(days=7)
        assert args[4] == t1

    e0 = T0 + HOUR
    e1 = T0 + 5 * HOUR

    class FakeOutcomeDB:
        def __init__(self):
            self.executed: list[str] = []
            self.entry_calls: list[tuple] = []

        async def execute(self, sql, *args):
            self.executed.append(sql)

        async def fetch(self, sql, *args):
            if sql == cw.UNFILLED_TYPE_EVENTS_SQL:
                return [
                    {
                        "id": 10,
                        "symbol": "AAA-USDT-SWAP",
                        "ref_high": 2.0,
                        "entry_bar_time": e1,
                        "entry_price": None,
                        "ret_24h": None,
                        "ret_72h": None,
                        "max_drop_24h": None,
                        "max_drop_72h": None,
                        "new_high_72h": None,
                        "censored": False,
                    },
                    {
                        "id": 11,
                        "symbol": "BBB-USDT-SWAP",
                        "ref_high": 3.0,
                        "entry_bar_time": e0,
                        "entry_price": None,
                        "ret_24h": None,
                        "ret_72h": None,
                        "max_drop_24h": None,
                        "max_drop_72h": None,
                        "new_high_72h": None,
                        "censored": False,
                    },
                ]
            if sql == cw.UNFILLED_PAPER_SHORT_SQL:
                return [
                    {
                        "id": 20,
                        "symbol": "AAA-USDT-SWAP",
                        "type": "t4_long_crowd",
                        "ref_high": 2.0,
                        "entry_bar_time": e1,
                        "entry_price": None,
                    },
                    {
                        "id": 21,
                        "symbol": "BBB-USDT-SWAP",
                        "type": "t2_post_short",
                        "ref_high": 3.0,
                        "entry_bar_time": e0,
                        "entry_price": None,
                    },
                ]
            if sql == cw.TYPE_EVENT_ENTRY_SQL:
                self.entry_calls.append(args)
                return []
            return []

    odb = FakeOutcomeDB()
    await cw._fill_cycle_type_outcomes(odb, e1 + 20 * MINUTE)
    assert cw.FORCE_CUSTOM_PLAN_SQL in odb.executed
    assert odb.entry_calls[-1] == (
        ["AAA-USDT-SWAP", "BBB-USDT-SWAP"],
        [e0, e1],
        e0,
        e1,
    )

    await cw._fill_paper_short_outcomes(odb, e1 + 50 * HOUR)
    assert odb.entry_calls[-1] == (
        ["AAA-USDT-SWAP", "BBB-USDT-SWAP"],
        [e0, e1],
        e0,
        e1,
    )
