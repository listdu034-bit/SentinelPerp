"""SQL mid-rank agreement, two-statement API, and warm before/after timing."""

import json
import math
import os
import random
import statistics
import subprocess
import sys
import types
from datetime import timedelta
from pathlib import Path
from time import perf_counter
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from test_funding_percentile_7d import STATUS, VALUE, W
from test_rolling_features import T, minute

from backend.api.dependencies import get_db
from backend.api.routes.m2 import router
from backend.features.rolling import FUNDING_QUERY, ROLLING_QUERY

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Disposable M2 DB required"
)
ROOT = Path(__file__).parents[1]


def baseline_router():
    names = ("funding_baseline_rolling", "funding_baseline_route")
    for name, file in zip(
        names, ("backend/features/rolling.py", "backend/api/routes/m2.py")
    ):
        module = types.ModuleType(name)
        sys.modules[name] = module
        source = subprocess.check_output(
            ["git", "show", "adcbc01:" + file], cwd=ROOT, text=True
        )
        if name == names[1]:
            source = (
                source.replace(
                    "from backend.features.rolling import",
                    "from funding_baseline_rolling import",
                )
                .replace(
                    "from backend.analysis.models import AnalysisRequest, AnalysisTask",
                    "class AnalysisRequest(BaseModel):\n    pass\n"
                    "class AnalysisTask(BaseModel):\n    pass",
                )
                .replace(
                    "from backend.analysis.service import decode_task",
                    "decode_task = lambda row: row",
                )
                .replace(
                    "from backend.cases.representation import feature_snapshot",
                    "feature_snapshot = lambda *a, **kw: None",
                )
            )
        exec(compile(source, "adcbc01:" + file, "exec"), module.__dict__)
    return sys.modules[names[1]].router, names


async def test_sql_midrank_two_statements_and_warm_24h_latency():
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    symbol = "FUNDP" + uuid4().hex.upper() + "-USDT-SWAP"
    rng = random.Random(44192)
    rows = []
    for i in range(-W + 1, 1441):
        row = minute(
            i,
            symbol=symbol,
            oi=200000 + i,
            price_close=1000 + i * 0.0001,
            bid_depth_10bps_usd=3000 + i * 0.1,
            ask_depth_10bps_usd=4000 + i * 0.1,
        )
        row["funding_rate"] = rng.choice([-0.0001, 0, 0.0001, 0.0001, 0.0001, 0.0002])
        row["funding_status"] = (
            "STALE" if i % 137 == 0 else None if i % 197 == 0 else "VALID"
        )
        if i % 307 == 0:
            row["funding_rate"] = float("nan")
        rows.append(row)
    columns = list(rows[0])
    names = ()
    try:
        await db.copy_records_to_table(
            "market_features_1m",
            columns=[*columns, "coverage", "quality", "age_seconds", "source_flags"],
            records=[tuple(r[c] for c in columns) + (1, 1, 0, 31) for r in rows],
        )
        calls = []

        class CountedDB:
            async def fetch(self, sql, *args):
                calls.append((sql, args))
                return await db.fetch(sql, *args)

        async def connection():
            yield CountedDB()

        def app_for(routes):
            app = FastAPI()
            app.include_router(routes, prefix="/api")
            app.dependency_overrides[get_db] = connection
            return app

        old_router, names = baseline_router()
        params = dict(
            start=T.isoformat(), end=(T + 1440 * timedelta(minutes=1)).isoformat()
        )
        path = f"/api/features/{symbol}/rolling"
        old_times, new_times = [], []
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app_for(old_router)),
                base_url="http://test",
            ) as old_client,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app_for(router)), base_url="http://test"
            ) as client,
        ):
            # Warm both exact routes once; include response serialization in timings.
            calls.clear()
            old = await old_client.get(path, params=params)
            assert old.status_code == 200 and len(calls) == 1
            calls.clear()
            new = await client.get(path, params=params)
            assert new.status_code == 200, new.text
            assert len(calls) == 2 and [c[0] for c in calls] == [
                ROLLING_QUERY,
                FUNDING_QUERY,
            ]
            assert calls[1][1] == (
                symbol,
                T - timedelta(minutes=W - 1),
                T + timedelta(days=1),
            )
            payload = new.json()
            assert len(payload) == 1441
            assert [
                {k: v for k, v in r.items() if k not in (VALUE, STATUS)}
                for r in payload
            ] == old.json()
            calls.clear()
            only_15 = await client.get(path, params=params | {"windows": "15m"})
            assert only_15.status_code == 200 and len(calls) == 2
            assert [(r[VALUE], r[STATUS]) for r in only_15.json()] == [
                (r[VALUE], r[STATUS]) for r in payload
            ]
            for _ in range(3):
                began = perf_counter()
                response = await old_client.get(path, params=params)
                old_times.append((perf_counter() - began) * 1000)
                assert response.status_code == 200
                began = perf_counter()
                response = await client.get(path, params=params)
                new_times.append((perf_counter() - began) * 1000)
                assert response.status_code == 200
        eligible = [
            i
            for i in range(1441)
            if rows[W - 1 + i]["funding_status"] == "VALID"
            and math.isfinite(rows[W - 1 + i]["funding_rate"])
        ]
        for i in rng.sample(eligible, 20):
            row = rows[W - 1 + i]
            reference = await db.fetchval(
                "SELECT 100*(count(*) FILTER (WHERE funding_rate < $4) "
                "+0.5*count(*) FILTER (WHERE funding_rate=$4))/count(*) "
                "FROM market_features_1m WHERE symbol=$1 AND time > $2 AND time <= $3 "
                "AND funding_status='VALID' AND funding_rate > '-Infinity'::float8 "
                "AND funding_rate < 'Infinity'::float8",
                symbol,
                row["time"] - timedelta(minutes=W),
                row["time"],
                row["funding_rate"],
            )
            assert payload[i][STATUS] == "VALID"
            assert payload[i][VALUE] == pytest.approx(
                float(reference), abs=1e-12, rel=0
            )
        report = dict(
            input_rows=len(rows),
            outputs=len(payload),
            baseline_revision="adcbc01",
            transport=(
                "in-process ASGI, real disposable DB; "
                "includes response JSON serialization"
            ),
            baseline_sql_statements=1,
            new_sql_statements=2,
            baseline_ms=old_times,
            new_ms=new_times,
            baseline_median_ms=statistics.median(old_times),
            new_median_ms=statistics.median(new_times),
        )
        output = os.getenv("FUNDING_TIMING_REPORT")
        if output:
            Path(output).write_text(json.dumps(report, indent=2) + "\n")
    finally:
        for name in names:
            sys.modules.pop(name, None)
        await db.execute("DELETE FROM market_features_1m WHERE symbol=$1", symbol)
        await db.close()
