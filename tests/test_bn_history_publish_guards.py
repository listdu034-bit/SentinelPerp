"""Unit tests for S6 v2 publish guards:
- Point 2: top_warning_live no false lit_at = now events on venue='binance'
- Point 4: library/cycles stores only start_at >= LIVE_HOURLY_START on venue='binance'
  (preserving 30d historical lookback), keeping downstream jobs clean after publish
- runtime.py cycle_library_tick passes venue=self._venue to run_cycle_library
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from backend.binance.features import LIVE_HOURLY_START
from backend.config.settings import Settings
from backend.features import runtime as runtime_mod
from backend.features.hourly import HOUR
from backend.library import case_anchors, cycles
from backend.opportunities import (
    chooser,
    cycle_watch,
    reference_high,
    slots,
    top_warning_live,
)

UTC = timezone.utc


def _trunc_min(ts: datetime) -> datetime:
    return ts.astimezone(UTC).replace(second=0, microsecond=0)


class TopWarningFakeDB:
    """Stateful fake DB implementing top_warning_live + top_warning_events SQL."""

    def __init__(
        self,
        *,
        hourly_rows: list[dict],
        minute_rows: list[dict],
        initial_live: dict[str, dict] | None = None,
    ):
        self.hourly_rows = hourly_rows
        self.minute_rows = minute_rows
        self.live: dict[str, dict] = {
            sym: dict(row) for sym, row in (initial_live or {}).items()
        }
        self.events: list[dict] = []
        self.sql_log: list[str] = []

    def _insert_event(
        self,
        symbol: str,
        lit_at: datetime,
        price: float,
        ls: float,
        tp: float,
        low30: float,
        ls_min: float,
        tp_max: float,
    ) -> None:
        # idx_top_warning_events_open (symbol) WHERE cleared_at IS NULL
        if any(e["symbol"] == symbol and e["cleared_at"] is None for e in self.events):
            return
        # PRIMARY KEY (lit_at, symbol)
        if any(e["symbol"] == symbol and e["lit_at"] == lit_at for e in self.events):
            return
        self.events.append(
            {
                "symbol": symbol,
                "lit_at": lit_at,
                "cleared_at": None,
                "price": price,
                "ls": ls,
                "tp": tp,
                "low30": low30,
                "ls_min": ls_min,
                "tp_max": tp_max,
            }
        )

    async def fetch(self, sql: str, *args):
        self.sql_log.append(sql)
        if sql in (top_warning_live.HISTORY_BINANCE_SQL, top_warning_live.HISTORY_SQL):
            return list(self.hourly_rows)
        if sql == top_warning_live.MINUTES_SQL:
            return list(self.minute_rows)
        if sql == reference_high.OPEN_CYCLE_HIGHS_SQL:
            return []
        raise AssertionError(f"Unexpected fetch SQL: {sql}")

    async def executemany(self, sql: str, rows):
        self.sql_log.append(sql)
        if sql != top_warning_live.UPSERT_SQL:
            raise AssertionError(f"Unexpected executemany SQL: {sql}")
        for row in rows:
            (
                symbol,
                state,
                price,
                ls,
                tp,
                low30,
                ls_min,
                tp_max,
                minute_at,
                updated_at,
            ) = row
            excl_unlit = (
                _trunc_min(updated_at)
                if state in top_warning_live.KNOWN_NON_LIT_STATES
                else None
            )
            prev = self.live.get(symbol)
            if prev is None:
                self.live[symbol] = {
                    "symbol": symbol,
                    "state": state,
                    "price": price,
                    "ls": ls,
                    "tp": tp,
                    "low30": low30,
                    "ls_min": ls_min,
                    "tp_max": tp_max,
                    "minute_at": minute_at,
                    "updated_at": updated_at,
                    "unlit_since": excl_unlit,
                }
            elif prev["updated_at"] <= updated_at:
                if excl_unlit is not None and _trunc_min(
                    prev["updated_at"]
                ) >= excl_unlit - timedelta(minutes=1):
                    unlit_since = prev["unlit_since"] or excl_unlit
                else:
                    unlit_since = excl_unlit
                self.live[symbol] = {
                    "symbol": symbol,
                    "state": state,
                    "price": price,
                    "ls": ls,
                    "tp": tp,
                    "low30": low30,
                    "ls_min": ls_min,
                    "tp_max": tp_max,
                    "minute_at": minute_at,
                    "updated_at": updated_at,
                    "unlit_since": unlit_since,
                }

    async def execute(self, sql: str, *args):
        self.sql_log.append(sql)
        if sql.startswith("SET LOCAL") or sql == cycles.CYCLE_HISTORY_SQL:
            return None
        if sql == top_warning_live.OPEN_BINANCE_SQL:
            now, syms, prices, lss, tps, low30s, ls_mins, tp_maxs = args
            lit_at = _trunc_min(now)
            for sym, price, ls, tp, low30, ls_min, tp_max in zip(
                syms, prices, lss, tps, low30s, ls_mins, tp_maxs, strict=True
            ):
                prev = self.live.get(sym)
                if (
                    prev is not None
                    and prev["state"] in top_warning_live.KNOWN_NON_LIT_STATES
                    and prev["updated_at"] <= now
                ):
                    self._insert_event(
                        sym, lit_at, price, ls, tp, low30, ls_min, tp_max
                    )
            return None
        if sql == top_warning_live.OPEN_SQL:
            (now,) = args
            for row in self.live.values():
                if row["updated_at"] == now and row["state"] == "lit":
                    self._insert_event(
                        row["symbol"],
                        _trunc_min(row["updated_at"]),
                        row["price"],
                        row["ls"],
                        row["tp"],
                        row["low30"],
                        row["ls_min"],
                        row["tp_max"],
                    )
            return None
        if sql == top_warning_live.CLOSE_SQL:
            (now,) = args
            for ev in self.events:
                if ev["cleared_at"] is not None:
                    continue
                live_row = self.live.get(ev["symbol"])
                if (
                    live_row is not None
                    and live_row["updated_at"] == now
                    and live_row["unlit_since"] is not None
                    and _trunc_min(live_row["updated_at"])
                    >= live_row["unlit_since"] + timedelta(minutes=60)
                ):
                    ev["cleared_at"] = _trunc_min(live_row["updated_at"])
            return None
        raise AssertionError(f"Unexpected execute SQL: {sql}")


def _lit_inputs(symbols: list[str], now: datetime) -> tuple[list[dict], list[dict]]:
    hourly = [
        {
            "symbol": sym,
            "low_hours": 720,
            "low30": 1.0,
            "low30_at": now - timedelta(days=10),
            "high_since_low": 2.6,
            "ls_min": 0.5,
            "tp_max": 1.2,
            "onboard_at": now - timedelta(days=120),
        }
        for sym in symbols
    ]
    minutes = [
        {
            "symbol": sym,
            "low": 2.2,
            "low_at": now - timedelta(minutes=10),
            "high_all": 2.6,
            "high_since_min_low": 2.6,
            "time": now,
            "price_close": 2.5,
            "ls": 1.5,
            "tp": 0.6,
        }
        for sym in symbols
    ]
    return hourly, minutes


async def test_top_warning_binance_unknown_and_missing_to_lit_open_zero_events():
    top_warning_live.reset_history_cache()
    t0 = datetime(2026, 12, 21, 13, 0, 45, tzinfo=UTC)
    t1 = t0 + timedelta(minutes=1)
    syms = ["UNK-USDT-SWAP", "MISS-USDT-SWAP"]
    hourly, minutes = _lit_inputs(syms, t0)
    db = TopWarningFakeDB(
        hourly_rows=hourly,
        minute_rows=minutes,
        initial_live={
            "UNK-USDT-SWAP": {
                "symbol": "UNK-USDT-SWAP",
                "state": "unknown",
                "price": 2.5,
                "ls": 1.5,
                "tp": 0.6,
                "low30": None,
                "ls_min": None,
                "tp_max": None,
                "minute_at": t0 - timedelta(minutes=1),
                "updated_at": t0 - timedelta(minutes=1),
                "unlit_since": None,
            }
        },
    )

    await top_warning_live.run(db, t0, venue="binance")
    assert db.live["UNK-USDT-SWAP"]["state"] == "lit"
    assert db.live["MISS-USDT-SWAP"]["state"] == "lit"
    assert db.events == []
    assert top_warning_live.OPEN_BINANCE_SQL in db.sql_log
    assert top_warning_live.OPEN_SQL not in db.sql_log

    # Second minute (lit -> lit) still opens zero events.
    db.minute_rows = _lit_inputs(syms, t1)[1]
    await top_warning_live.run(db, t1, venue="binance")
    assert db.live["UNK-USDT-SWAP"]["state"] == "lit"
    assert db.live["MISS-USDT-SWAP"]["state"] == "lit"
    assert db.events == []
    top_warning_live.reset_history_cache()


async def test_top_warning_binance_known_non_lit_transitions_open_once_no_dup():
    top_warning_live.reset_history_cache()
    t0 = datetime(2026, 12, 21, 13, 5, 45, tzinfo=UTC)
    t1 = t0 + timedelta(minutes=1)
    prior_states = {
        "NONE-USDT-SWAP": "none",
        "PUMP-USDT-SWAP": "pump",
        "HALF-USDT-SWAP": "half",
        "PAST-USDT-SWAP": "past_top",
    }
    hourly, minutes = _lit_inputs(list(prior_states), t0)
    db = TopWarningFakeDB(
        hourly_rows=hourly,
        minute_rows=minutes,
        initial_live={
            sym: {
                "symbol": sym,
                "state": st,
                "price": 1.8,
                "ls": 0.8,
                "tp": 1.0,
                "low30": 1.0,
                "ls_min": 0.5,
                "tp_max": 1.2,
                "minute_at": t0 - timedelta(minutes=1),
                "updated_at": t0 - timedelta(minutes=1),
                "unlit_since": _trunc_min(t0 - timedelta(minutes=1)),
            }
            for sym, st in prior_states.items()
        },
    )

    await top_warning_live.run(db, t0, venue="binance")
    assert all(db.live[sym]["state"] == "lit" for sym in prior_states)
    assert {ev["symbol"] for ev in db.events} == set(prior_states)
    assert all(ev["lit_at"] == _trunc_min(t0) for ev in db.events)
    assert len(db.events) == 4

    # Subsequent tick (lit -> lit) must NOT open duplicate events.
    db.minute_rows = _lit_inputs(list(prior_states), t1)[1]
    await top_warning_live.run(db, t1, venue="binance")
    assert len(db.events) == 4
    top_warning_live.reset_history_cache()


async def test_top_warning_okx_remains_bit_identical_using_open_sql():
    top_warning_live.reset_history_cache()
    t0 = datetime(2026, 12, 21, 13, 10, 45, tzinfo=UTC)
    syms = ["UNK-USDT-SWAP", "MISS-USDT-SWAP"]
    hourly, minutes = _lit_inputs(syms, t0)
    db = TopWarningFakeDB(
        hourly_rows=hourly,
        minute_rows=minutes,
        initial_live={
            "UNK-USDT-SWAP": {
                "symbol": "UNK-USDT-SWAP",
                "state": "unknown",
                "price": 2.5,
                "ls": 1.5,
                "tp": 0.6,
                "low30": None,
                "ls_min": None,
                "tp_max": None,
                "minute_at": t0 - timedelta(minutes=1),
                "updated_at": t0 - timedelta(minutes=1),
                "unlit_since": None,
            }
        },
    )

    await top_warning_live.run(db, t0, venue="okx")
    assert top_warning_live.OPEN_SQL in db.sql_log
    assert top_warning_live.OPEN_BINANCE_SQL not in db.sql_log
    assert {ev["symbol"] for ev in db.events} == set(syms)
    top_warning_live.reset_history_cache()


class CyclePipelineFakeDB:
    """Stateful fake DB spanning feature_hourly, library_cycles, and downstream jobs."""

    def __init__(
        self, hourly_rows: list[dict], initial_cycles: list[dict] | None = None
    ):
        self.hourly = list(hourly_rows)
        self.library_cycles: list[dict] = [dict(c) for c in (initial_cycles or [])]
        self._next_cycle_id = max((c["id"] for c in self.library_cycles), default=0) + 1
        self.cycle_minutes_copied = 0
        self.library_cycle_analyses: list[int] = []
        self.cycle_watch_squeeze: list[tuple] = []
        self.cycle_type_events: list[tuple] = []
        self.cycle_watch_rocket: list[tuple] = []
        self.jev_decisions: list[tuple] = []
        self.case_anchors: list[tuple] = []
        self.case_signals: list[tuple] = []

    def _stored_cycles(self, start: datetime) -> list[dict]:
        out = []
        for row in self.library_cycles:
            if row["direction"] != "up":
                continue
            eval_or_end = row.get("evaluated_at") or row.get("end_at")
            if row["status"] == "open" or (
                eval_or_end is not None
                and eval_or_end >= start
                and row.get("end_reason") != "unverified"
            ):
                out.append(dict(row))
        return sorted(out, key=lambda r: (r["trigger_at"], r["id"]))

    async def fetch(self, sql: str, *args):
        if sql.startswith("SELECT DISTINCT symbol FROM feature_hourly"):
            lo, hi = args
            syms = sorted({r["symbol"] for r in self.hourly if lo <= r["hour"] < hi})
            return [{"symbol": s} for s in syms]
        if sql.startswith("SELECT * FROM library_cycles WHERE direction='up'"):
            (start,) = args
            return self._stored_cycles(start)
        if sql == cycles.HOURS_SQL:
            syms, lo, hi = args
            sym_set = set(syms)
            rows = [
                r
                for r in self.hourly
                if r["symbol"] in sym_set and lo <= r["hour"] < hi
            ]
            return sorted(rows, key=lambda r: (r["symbol"], r["hour"]))
        if "FROM pg_attribute" in sql:
            return [{"attname": "time", "ident": "time"}]
        if "FROM unnest($5::text[]" in sql:
            # cycle_profiles.STORED_PROFILE / REFERENCE_PROFILE
            names = args[4]
            return [
                {
                    "name": name,
                    "volume_per_hour": 1000.0,
                    "funding_bps": 1.0,
                    "basis_bps": 0.0,
                    "obi": 0.0,
                    "long_liq_usd": 0.0,
                    "short_liq_usd": 0.0,
                    "buy_sell_ratio": 1.0,
                    "price_change_pct": 10.0,
                    "oi_change_pct": 5.0,
                    "retail_start": 1.0,
                    "retail_end": 1.0,
                    "top_ls_start": 1.0,
                    "top_ls_end": 1.0,
                }
                for name in names
            ]
        # cycle_watch queries
        if sql in (
            cycle_watch.OPEN_CYCLES_SQL,
            cycle_watch.ROCKET_CANDIDATES_SQL,
        ):
            excluded = set(args[0])
            return [
                dict(c)
                for c in self.library_cycles
                if c["direction"] == "up"
                and c["status"] == "open"
                and c["symbol"] not in excluded
            ]
        if sql in (
            cycle_watch.ACTIVE_SQUEEZE_SQL,
            cycle_watch.ACTIVE_TYPE_EVENTS_SQL,
            cycle_watch.PENDING_ROCKETS_SQL,
            cycle_watch.MATURED_ROCKETS_SQL,
            cycle_watch.UNFILLED_TYPE_EVENTS_SQL,
            cycle_watch.UNFILLED_PAPER_SHORT_SQL,
        ):
            return []
        # slots queries
        if sql in (
            slots.ACTIVE_RISE_TYPES_SQL,
            slots.ACTIVE_S1_SQUEEZE_SQL,
            slots.ACTIVE_PUMP_SQUEEZE_SYMS_SQL,
            slots.ACTIVE_SHORT_T4_SQL,
            slots.ACTIVE_EXIT_TOP_TYPES_SQL,
            slots.RECENT_TOP_WATCH_SQL,
            slots.MINUTE_LIVE_SQL,
            slots.VOL_24H_SQL,
            slots.FRESH_WARNINGS_SQL,
        ):
            return []
        # case_anchors queries
        if sql == case_anchors.HOURLY_ACTIVE_CYCLES_SQL:
            excluded, latest_pub, end_floor = args
            excl = set(excluded)
            return [
                dict(c)
                for c in self.library_cycles
                if c["direction"] == "up"
                and (c.get("end_reason") or "") != "unverified"
                and c["symbol"] not in excl
                and c["trigger_at"] <= latest_pub
                and (
                    c["status"] == "open"
                    or (c["end_at"] is not None and c["end_at"] >= end_floor)
                )
            ]
        if sql in (
            case_anchors.UNLABELED_MATURED_ANCHORS_SQL,
            case_anchors.UNSCORED_RECENT_ANCHORS_SQL,
        ):
            return []
        raise AssertionError(f"Unexpected fetch SQL: {sql[:120]}")

    async def fetchrow(self, sql: str, *args):
        if sql == cycles.UPSERT:
            data = dict(zip(cycles.VALUE_COLUMNS, args, strict=True))
            existing = next(
                (
                    r
                    for r in self.library_cycles
                    if r["symbol"] == data["symbol"]
                    and r["direction"] == data["direction"]
                    and r["trigger_at"] == data["trigger_at"]
                ),
                None,
            )
            if existing is None:
                row = {
                    "id": self._next_cycle_id,
                    **data,
                    "top_at": data["extreme_at"],
                    "top_price": data["extreme_price"],
                    "rise_pct": data["move_pct"] * 100.0,
                    "profile": None,
                    "snapshot_through": None,
                    "copied_through": None,
                    "minutes_missing": True,
                    "fall_type": None,
                    "st_type_basis": None,
                }
                self._next_cycle_id += 1
                self.library_cycles.append(row)
                return dict(row)
            existing.update(data)
            existing["top_at"] = data["extreme_at"]
            existing["top_price"] = data["extreme_price"]
            existing["rise_pct"] = data["move_pct"] * 100.0
            return dict(existing)
        if sql == cycles.UPDATE_CYCLE:
            data = dict(zip(cycles.VALUE_COLUMNS, args[:-1], strict=True))
            cid = args[-1]
            row = next(r for r in self.library_cycles if r["id"] == cid)
            row.update(data)
            row["top_at"] = data["extreme_at"]
            row["top_price"] = data["extreme_price"]
            row["rise_pct"] = data["move_pct"] * 100.0
            return dict(row)
        if "INSERT INTO library_cycle_minutes" in sql:
            self.cycle_minutes_copied += 1
            return {"own": 0, "refs": 0}
        raise AssertionError(f"Unexpected fetchrow SQL: {sql[:120]}")

    async def fetchval(self, sql: str, *args):
        if "SELECT EXISTS(SELECT FROM library_cycle_minutes" in sql:
            return False
        if "SELECT min(hour) FROM feature_hourly" in sql:
            sym, lo, hi = args
            hours = [
                r["hour"]
                for r in self.hourly
                if r["symbol"] == sym and lo <= r["hour"] <= hi
            ]
            return min(hours) if hours else None
        if sql == case_anchors.LATEST_PUBLISHED_HOUR_SQL:
            (cap,) = args
            hours = [r["hour"] for r in self.hourly if r["hour"] <= cap]
            return max(hours) if hours else None
        if sql == case_anchors.INSERT_CASE_ANCHOR_SQL:
            self.case_anchors.append(args)
            return len(self.case_anchors)
        if sql == case_anchors.INSERT_CASE_SIGNAL_SQL:
            self.case_signals.append(args)
            return len(self.case_signals)
        raise AssertionError(f"Unexpected fetchval SQL: {sql[:120]}")

    async def execute(self, sql: str, *args):
        if sql.startswith("SET LOCAL") or sql == cycles.CYCLE_HISTORY_SQL:
            return None
        if sql.startswith("UPDATE library_cycles SET profile="):
            cid, payload, missing, copied, snap = args
            row = next(r for r in self.library_cycles if r["id"] == cid)
            row["profile"] = payload
            row["minutes_missing"] = missing
            row["copied_through"] = copied
            row["snapshot_through"] = snap
            return None
        if "INSERT INTO library_cycle_analyses" in sql:
            self.library_cycle_analyses.append(args[0])
            return None
        if sql == cycle_watch.INSERT_SQUEEZE_SQL:
            self.cycle_watch_squeeze.append(args)
            return None
        if sql == cycle_watch.INSERT_TYPE_EVENT_SQL:
            self.cycle_type_events.append(args)
            return None
        if sql == cycle_watch.INSERT_ROCKET_SQL:
            self.cycle_watch_rocket.append(args)
            return None
        if "INSERT INTO jev_decisions" in sql:
            self.jev_decisions.append(args)
            return None
        raise AssertionError(f"Unexpected execute SQL: {sql[:120]}")


def _make_flat_hours(
    symbol: str, start: datetime, count: int, price: float = 100.0
) -> list[dict]:
    return [
        {
            "symbol": symbol,
            "hour": start + i * HOUR,
            "close": price,
            "high": price,
            "low": price,
        }
        for i in range(count)
    ]


def _build_nov_and_dec20_history() -> list[dict]:
    """Full pump & dump in November + open pump starting 2026-12-20."""
    nov_start = datetime(2026, 11, 5, 0, 0, tzinfo=UTC)
    rows: list[dict] = []

    # 1) NOV-USDT-SWAP: flat 100 for 30h, pumps 130 -> 160 on Nov 6, round-trips to 100
    #    on Nov 7, then flat through 2026-12-21 15:00.
    total_hours = int((datetime(2026, 12, 21, 16, 0, tzinfo=UTC) - nov_start) / HOUR)
    nov_rows = _make_flat_hours("NOV-USDT-SWAP", nov_start, total_hours, 100.0)
    for idx, px in ((30, 130.0), (31, 145.0), (32, 160.0), (33, 135.0), (34, 100.0)):
        nov_rows[idx].update(close=px, high=px, low=px)
    rows.extend(nov_rows)

    # 2) DEC20-USDT-SWAP: flat 100 from Nov 5 through Dec 20 06:00, then open pump to
    #    160 through 2026-12-21 15:00 (start_at = 2026-12-20 06:00 < LIVE_HOURLY_START).
    dec20_rows = _make_flat_hours("DEC20-USDT-SWAP", nov_start, total_hours, 100.0)
    pump_start_idx = int((datetime(2026, 12, 20, 6, 0, tzinfo=UTC) - nov_start) / HOUR)
    for offset in range(1, total_hours - pump_start_idx):
        px = min(160.0, 100.0 + 10.0 * offset)
        dec20_rows[pump_start_idx + offset].update(close=px, high=px, low=px)
    rows.extend(dec20_rows)

    return rows


async def test_cycles_binance_drops_pre_cutoff_and_keeps_downstream_jobs_empty(
    monkeypatch,
):
    monkeypatch.setattr(cycles, "record_matches", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_fall_label", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_st_labels", AsyncMock())

    history = _build_nov_and_dec20_history()
    db = CyclePipelineFakeDB(history)
    now = datetime(2026, 12, 21, 15, 16, tzinfo=UTC)

    # 1) cycles.run on Binance after publish -> 0 rows stored in library_cycles.
    summary = await cycles.run(db, now, venue="binance")
    assert summary["cycles"] == 0
    assert db.library_cycles == []
    assert db.cycle_minutes_copied == 0
    assert db.library_cycle_analyses == []

    # Even if run back in November on the completed Nov pump, Binance stores 0 rows.
    nov_now = datetime(2026, 11, 7, 15, 16, tzinfo=UTC)
    await cycles.run(db, nov_now, venue="binance")
    assert db.library_cycles == []

    # 2) Downstream jobs run right after publish -> 0 false entries everywhere.
    await cycle_watch.run(db, now, venue="binance")
    assert db.cycle_watch_squeeze == []
    assert db.cycle_type_events == []
    assert db.cycle_watch_rocket == []

    slot_info = await slots.run_slots_db_tick(db, now)
    assert slot_info["slots"] == []
    assert (
        chooser.should_run_chooser(
            slots=slot_info["slots"],
            membership_changed=slot_info["membership_changed"],
            last_decided_at=None,
            open_positions_count=0,
            max_positions=4,
            now=now,
        )
        is None
    )
    assert db.jev_decisions == []

    anchor_summary = await case_anchors.run_case_anchors_hourly(db, now)
    assert anchor_summary == {"created": 0, "labeled": 0, "scored": 0}
    assert db.case_anchors == []
    assert db.case_signals == []


async def test_cycles_binance_stores_post_cutoff_with_30d_historical_lookback(
    monkeypatch,
):
    monkeypatch.setattr(cycles, "record_matches", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_fall_label", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_st_labels", AsyncMock())

    # 30+ days of historical lookback (Nov 15 .. Dec 22 00:00) at price 100,
    # then a fresh pump starting 2026-12-22 00:00 (>= LIVE_HOURLY_START).
    lookback_start = datetime(2026, 11, 15, 0, 0, tzinfo=UTC)
    end_hour = datetime(2026, 12, 22, 13, 0, tzinfo=UTC)
    total_hours = int((end_hour - lookback_start) / HOUR)
    rows = _make_flat_hours("DEC22-USDT-SWAP", lookback_start, total_hours, 100.0)
    pump_idx = int((datetime(2026, 12, 22, 0, 0, tzinfo=UTC) - lookback_start) / HOUR)
    # Set exact low at 2026-12-22 00:00 so anchor is unambiguously >= LIVE_HOURLY_START.
    rows[pump_idx].update(close=99.0, high=100.0, low=99.0)
    for offset, px in ((1, 105.0), (2, 115.0), (3, 132.0), (4, 150.0), (5, 160.0)):
        rows[pump_idx + offset].update(close=px, high=px, low=px)

    db = CyclePipelineFakeDB(rows)
    now = datetime(2026, 12, 22, 13, 16, tzinfo=UTC)
    summary = await cycles.run(db, now, venue="binance")

    assert summary["cycles"] == 1
    assert len(db.library_cycles) == 1
    saved = db.library_cycles[0]
    assert saved["symbol"] == "DEC22-USDT-SWAP"
    assert saved["start_at"] == datetime(2026, 12, 22, 0, 0, tzinfo=UTC)
    assert saved["start_at"] >= LIVE_HOURLY_START
    assert saved["status"] == "open"
    # Proves 30d historical lookback from Nov/Dec hours populated real base30 (~100).
    assert saved["base30"] is not None
    assert saved["base30"] == pytest.approx(100.0, rel=1e-3)


async def test_cycles_okx_stores_november_and_dec20_cycles_unchanged(monkeypatch):
    monkeypatch.setattr(cycles, "record_matches", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_fall_label", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_st_labels", AsyncMock())

    history = _build_nov_and_dec20_history()
    db = CyclePipelineFakeDB(history)

    # OKX stores November pump & dump cycle as before.
    nov_now = datetime(2026, 11, 7, 15, 16, tzinfo=UTC)
    await cycles.run(db, nov_now, venue="okx")
    assert any(
        c["symbol"] == "NOV-USDT-SWAP" and c["start_at"] < LIVE_HOURLY_START
        for c in db.library_cycles
    )

    # OKX also stores open Dec-20 pump cycle as before.
    dec_now = datetime(2026, 12, 21, 15, 16, tzinfo=UTC)
    await cycles.run(db, dec_now, venue="okx")
    assert any(
        c["symbol"] == "DEC20-USDT-SWAP"
        and c["start_at"] < LIVE_HOURLY_START
        and c["status"] == "open"
        for c in db.library_cycles
    )


async def test_cycles_binance_ignores_any_pre_cutoff_stored_open_cycle(monkeypatch):
    monkeypatch.setattr(cycles, "record_matches", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_fall_label", AsyncMock())
    monkeypatch.setattr(cycles, "compute_and_store_st_labels", AsyncMock())

    pre_start = LIVE_HOURLY_START - 6 * HOUR
    history = _make_flat_hours("OLD-USDT-SWAP", pre_start - 48 * HOUR, 60, 100.0)
    existing_cycle = {
        "id": 99,
        "symbol": "OLD-USDT-SWAP",
        "direction": "up",
        "start_at": pre_start,
        "start_price": 100.0,
        "trigger_at": pre_start + 2 * HOUR,
        "extreme_at": pre_start + 4 * HOUR,
        "extreme_price": 140.0,
        "base30": None,
        "end_at": None,
        "end_reason": None,
        "evaluated_at": pre_start + 4 * HOUR,
        "low_at": None,
        "low_price": None,
        "status": "open",
        "profile": None,
        "snapshot_through": None,
        "copied_through": None,
        "minutes_missing": True,
    }
    db = CyclePipelineFakeDB(history, initial_cycles=[existing_cycle])
    summary = await cycles.run(
        db, LIVE_HOURLY_START + 6 * HOUR + timedelta(minutes=16), venue="binance"
    )
    assert summary["cycles"] == 0
    assert db.cycle_minutes_copied == 0
    assert db.library_cycles[0]["evaluated_at"] == pre_start + 4 * HOUR


@pytest.mark.parametrize("venue", ["binance", "okx"])
async def test_runtime_cycle_library_tick_passes_venue(monkeypatch, venue: str):
    seen_calls: list[dict] = []

    async def fake_run_cycle_library(db, now, *, venue: str = "okx"):
        seen_calls.append({"db": db, "now": now, "venue": venue})
        return {
            "symbols": 0,
            "cycles": 0,
            "open_profiles": 0,
            "match_seconds": 0.0,
            "seconds": 0.0,
        }

    class FakeConn:
        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, sql, *args):
            return True

    class FakePool:
        @asynccontextmanager
        async def acquire(self):
            yield FakeConn()

    monkeypatch.setattr(runtime_mod, "run_cycle_library", fake_run_cycle_library)
    rt = runtime_mod.M2Runtime(FakePool(), None, Settings(_env_file=None, venue=venue))
    try:
        await rt.cycle_library_tick()
    finally:
        await rt.close()

    assert len(seen_calls) == 1
    assert seen_calls[0]["venue"] == venue
