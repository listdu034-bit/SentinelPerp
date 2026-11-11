"""Retired interpretive labels cannot enter features or AI observations."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from test_m2 import SYMBOL, analysis_output, feature, pool, request
from test_m2 import api as api_fixture

from backend.analysis.service import FeatureExtractionService
from backend.config.settings import Settings
from backend.features.models import MarketFeature1Min

api = api_fixture


def test_calculator_and_contract_have_no_retired_field():
    row = feature().model_dump()
    assert "oi_direction" not in row
    assert "oi_direction" not in MarketFeature1Min.model_fields
    assert row["oi"] == 50 and row["oi_usd"] == 52.5
    assert row["oi_delta"] == 10 and row["oi_change_pct"] == 25
    assert row["oi_volume_ratio"] == 2.5
    with pytest.raises(ValidationError):
        MarketFeature1Min.model_validate(row | {"oi_direction": "long_build"})


def test_api_excludes_retired_column_even_before_schema_drop(api):
    client, db, _ = api
    db.fetch.return_value = [feature().model_dump() | {"oi_direction": "long_build"}]
    response = client.get(f"/api/features/{SYMBOL}")
    assert response.status_code == 200, response.text
    assert "oi_direction" not in response.json()[0]
    assert response.json()[0]["oi_delta"] == 10


async def test_analysis_observations_exclude_retired_database_column():
    db = pool()
    db.fetch.return_value = [feature().model_dump() | {"oi_direction": "long_build"}]
    chain = SimpleNamespace(ainvoke=AsyncMock(return_value=analysis_output()))
    service = FeatureExtractionService(db, Settings(_env_file=None), chain)
    await service._run(uuid4(), request())
    observations = json.loads(chain.ainvoke.call_args.args[0]["observations"])
    assert len(observations) == 1
    assert "oi_direction" not in observations[0]
    assert observations[0]["oi_delta"] == 10
    assert "status='completed'" in db.execute.call_args.args[0]
