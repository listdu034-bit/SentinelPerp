"""Collector entry point loop selection."""

from unittest.mock import Mock

import pytest
import uvloop

from backend.collector import main as collector_main
from backend.config.settings import Settings


@pytest.mark.parametrize(
    ("configured_loop", "run_kwargs"),
    [("asyncio", {}), ("uvloop", {"loop_factory": uvloop.new_event_loop})],
)
def test_main_selects_configured_event_loop(monkeypatch, configured_loop, run_kwargs):
    settings = Settings(_env_file=None, collector_event_loop=configured_loop)
    monkeypatch.setattr(collector_main, "get_settings", lambda: settings)
    run = Mock()
    monkeypatch.setattr(collector_main, "run", run)
    asyncio_run = Mock()
    monkeypatch.setattr(collector_main.asyncio, "run", asyncio_run)

    collector_main.main()

    run.assert_called_once_with()
    asyncio_run.assert_called_once_with(run.return_value, **run_kwargs)
