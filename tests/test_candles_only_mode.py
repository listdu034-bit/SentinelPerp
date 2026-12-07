"""candles_only is a second stored mode. Trades stay off for every mode."""

import importlib.util
from contextlib import asynccontextmanager
from datetime import timedelta
from pathlib import Path

import pytest
from test_m2 import NOW, SYMBOL
from test_reference_symbols import ModesDB

from backend.storage.collection_modes import (
    active_symbols,
    candles_only,
    mode_at,
    reference,
    switch,
)

ETH = "ETH-USDT-SWAP"


def _intervals():
    start = NOW.replace(second=0, microsecond=0)
    return start, [
        dict(
            symbol=SYMBOL,
            mode="reference",
            valid_from=start,
            valid_to=start + timedelta(minutes=2),
        ),
        dict(
            symbol=SYMBOL,
            mode="candles_only",
            valid_from=start + timedelta(minutes=2),
            valid_to=None,
        ),
        dict(
            symbol=ETH,
            mode="reference",
            valid_from=start,
            valid_to=None,
        ),
    ]


def test_mode_at_reference_and_candles_only_over_mixed_intervals():
    start, rows = _intervals()
    before = start - timedelta(minutes=1)
    boundary = start + timedelta(minutes=2)
    assert mode_at(rows, SYMBOL, before) is None
    assert not reference(rows, SYMBOL, before)
    assert not candles_only(rows, SYMBOL, before)
    assert mode_at(rows, SYMBOL, start) == "reference"
    assert reference(rows, SYMBOL, start) and not candles_only(rows, SYMBOL, start)
    assert mode_at(rows, SYMBOL, boundary) == "candles_only"
    assert reference(rows, SYMBOL, boundary) and candles_only(rows, SYMBOL, boundary)
    bare = [dict(symbol=SYMBOL, valid_from=start, valid_to=None)]
    assert reference(bare, SYMBOL, start)
    assert not candles_only(bare, SYMBOL, start)


def test_active_symbols_lead_opens_early_and_resume_waits_for_valid_to():
    start, rows = _intervals()
    lead_at = start + timedelta(minutes=1)
    opened = {row["symbol"] for row in active_symbols(rows, lead_at)}
    assert opened == {SYMBOL, ETH}
    only = active_symbols(rows, lead_at, mode="candles_only")
    assert [row["symbol"] for row in only] == [SYMBOL]
    resumed = start + timedelta(minutes=2)
    still_reference = active_symbols(rows, resumed, mode="reference")
    assert [row["symbol"] for row in still_reference] == [ETH]
    resumed_candles = active_symbols(rows, resumed, mode="candles_only")
    assert [row["symbol"] for row in resumed_candles] == [SYMBOL]


async def test_switch_reference_candles_only_reference_keeps_history():
    db = ModesDB()
    first = await switch(db, SYMBOL, "reference", "context", NOW)
    with pytest.raises(ValueError, match="待生效"):
        await switch(db, SYMBOL, "candles_only", None, NOW)
    later = NOW + timedelta(minutes=5)
    narrowed = await switch(db, SYMBOL, "candles_only", "candles", later)
    assert narrowed["changed"]
    assert db.rows[0]["valid_to"] == narrowed["effective_minute"]
    assert db.rows[0]["mode"] == "reference"
    assert db.rows[1]["mode"] == "candles_only"
    assert db.rows[1]["valid_from"] == narrowed["effective_minute"]
    with pytest.raises(ValueError, match="待生效"):
        await switch(db, SYMBOL, "reference", None, later)
    restored = await switch(db, SYMBOL, "reference", None, later + timedelta(minutes=5))
    assert db.rows[1]["valid_to"] == restored["effective_minute"]
    assert db.rows[2]["mode"] == "reference"
    assert db.rows[2]["valid_from"] == restored["effective_minute"]
    same = await switch(db, SYMBOL, "reference", None, later + timedelta(minutes=5))
    assert not same["changed"] and len(db.rows) == 3
    minute = first["effective_minute"]
    assert mode_at(db.rows, SYMBOL, minute) == "reference"
    assert mode_at(db.rows, SYMBOL, narrowed["effective_minute"]) == "candles_only"
    assert reference(db.rows, SYMBOL, narrowed["effective_minute"])
    assert not candles_only(db.rows, SYMBOL, minute)


async def test_switch_full_candles_only_full_and_rejects_unknown_modes():
    db = ModesDB()
    opened = await switch(db, ETH, "candles_only", None, NOW)
    assert opened["changed"] and db.rows[0]["mode"] == "candles_only"
    assert not (await switch(db, ETH, "candles_only", None, NOW))["changed"]
    with pytest.raises(ValueError, match="unknown collection mode"):
        await switch(db, ETH, "excluded", None, NOW)
    closed = await switch(db, ETH, "full", None, NOW + timedelta(minutes=5))
    assert db.rows[0]["valid_to"] == closed["effective_minute"]
    assert mode_at(db.rows, ETH, closed["effective_minute"]) is None
    assert not reference(db.rows, ETH, closed["effective_minute"])


def test_candles_only_migration_follows_collection_modes_and_skips_init_db():
    init = Path("scripts/init_db.sql").read_text()
    assert "collection_modes" not in init
    migration = Path("scripts/migrate_candles_only_mode.sql").read_text()
    rollback = Path("scripts/rollback_candles_only_mode.sql").read_text()
    assert "lock_timeout = '2s'" in migration
    assert "candles_only" in migration and "CREATE TABLE" not in migration
    assert "INSERT" not in migration
    assert "candles_only" in rollback and "DROP TABLE" not in rollback
    bootstrap = Path("ci/backend.sh").read_text()
    ordered = bootstrap.split("local ordered=(", 1)[1].split(")", 1)[0].split()
    assert ordered.index("migrate_candles_only_mode") == (
        ordered.index("migrate_collection_modes") + 1
    )


def _load_setter():
    spec = importlib.util.spec_from_file_location(
        "set_collection_mode", Path("scripts/set_collection_mode.py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Connection:
    def __init__(self):
        self.db = ModesDB()
        self.depth = 0
        self.outcome = None

    @asynccontextmanager
    async def transaction(self):
        self.depth += 1
        try:
            yield self
        except Exception:
            if self.depth == 1:
                self.outcome = "rollback"
            self.depth -= 1
            raise
        else:
            if self.depth == 1:
                self.outcome = "commit"
            self.depth -= 1

    async def fetch(self, query, *args):
        return await self.db.fetch(query, *args)

    async def execute(self, query, *args):
        return await self.db.execute(query, *args)


def test_set_collection_mode_import_does_not_connect(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    module = _load_setter()
    assert module.asyncio.run(module.main(["not-a-symbol", "candles_only"])) == 1


async def test_set_collection_mode_dry_run_rolls_back_and_apply_commits():
    module = _load_setter()
    dry = _Connection()
    assert await module.apply_switch(dry, SYMBOL, "candles_only", None, False) == 0
    assert dry.outcome == "rollback"
    applied = _Connection()
    assert await module.apply_switch(applied, SYMBOL, "reference", None, True) == 0
    assert applied.outcome == "commit"
    assert applied.db.rows[0]["mode"] == "reference"
    with pytest.raises(ValueError, match="待生效"):
        await module.apply_switch(applied, SYMBOL, "candles_only", None, True)
    assert applied.outcome == "rollback"
