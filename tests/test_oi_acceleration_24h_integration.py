"""Real one-query route compared to SQL ln() on the stored DOUBLE OI endpoints."""

import os
import random
from datetime import timedelta
from math import exp
from uuid import uuid4

import asyncpg
import httpx
import pytest
from fastapi import FastAPI
from test_oi_acceleration_24h import FIELDS, T, data

from backend.api.dependencies import get_db
from backend.api.routes.m2 import router
from backend.features.rolling import ROLLING_QUERY

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_M2_DATABASE_URL"), reason="Disposable M2 DB required"
)


async def test_random_double_oi_matches_sql_ln_with_absolute_1e_9_tolerance():
    db = await asyncpg.connect(os.environ["TEST_M2_DATABASE_URL"])
    symbol = "OIA" + uuid4().hex.upper() + "-USDT-SWAP"
    rng = random.Random(7721)
    rows = data()
    template = rows[-1]
    rows += [dict(template, time=T + timedelta(minutes=i)) for i in range(1, 61)]
    for row in rows:
        row.update(
            symbol=symbol, oi=exp(rng.uniform(-12, 18)), oi_usd=rng.uniform(1, 100)
        )
    columns = list(rows[0])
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

        app = FastAPI()
        app.include_router(router, prefix="/api")
        app.dependency_overrides[get_db] = connection
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get(
                f"/api/features/{symbol}/rolling",
                params=dict(
                    start=T.isoformat(),
                    end=(T + timedelta(minutes=60)).isoformat(),
                    windows="24h",
                ),
            )
        assert response.status_code == 200, response.text
        assert len(calls) == 2 and calls[0][0] == ROLLING_QUERY
        assert calls[0][1] == (
            symbol,
            T - timedelta(minutes=1440),
            T + timedelta(minutes=60),
        )
        actual = response.json()
        assert len(actual) == 61
        reference = await db.fetch(
            "SELECT a.time,(ln(a.oi/b.oi)-ln(b.oi/c.oi))*100 AS value "
            "FROM market_features_1m a JOIN market_features_1m b "
            "ON a.symbol=b.symbol AND b.time=a.time-interval '12 hours' "
            "JOIN market_features_1m c ON a.symbol=c.symbol "
            "AND c.time=a.time-interval '24 hours' "
            "WHERE a.symbol=$1 AND a.time >= $2 AND a.time <= $3 ORDER BY a.time",
            symbol,
            T,
            T + timedelta(minutes=60),
        )
        for i in rng.sample(range(61), 30):
            assert actual[i][FIELDS[1]] == "VALID"
            assert actual[i][FIELDS[0]] == pytest.approx(
                reference[i]["value"], abs=1e-9, rel=0
            )
    finally:
        await db.execute("DELETE FROM market_features_1m WHERE symbol=$1", symbol)
        await db.close()
