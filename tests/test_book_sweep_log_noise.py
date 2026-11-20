"""Only actual sweep losses warn; in-progress write admission is not a loss."""

import asyncio
from unittest.mock import AsyncMock, patch

import structlog
from structlog.testing import capture_logs
from test_book_rest import BTC, CLOSE, ETH, sampler

from backend.collector import book_rest


async def test_only_pending_writes_emit_no_incomplete_warning_or_info():
    owner = sampler((BTC, ETH))
    admitted = asyncio.Event()

    async def publish(event):
        await admitted.wait()

    owner.publish = publish
    try:
        with (
            capture_logs() as logs,
            patch.object(book_rest, "log", structlog.get_logger()),
            patch.object(book_rest, "time", return_value=CLOSE - 1),
        ):
            await owner.sweep(CLOSE)
            assert owner.status()["fetched_write_pending"] == 2
            assert owner.counts["failures"] == owner.counts["not_reached"] == 0
            assert not logs
    finally:
        admitted.set()
        await owner.close()
    assert owner.counts["rows"] == 2


async def test_real_loss_and_pending_write_still_warn_with_original_fields():
    owner = sampler((BTC, ETH))
    admitted = asyncio.Event()
    now = [CLOSE - 1]
    grants = 0

    async def reserve(priority=0):
        nonlocal grants
        grants += 1
        if grants == 2:
            now[0] = CLOSE  # BTC was fetched; ETH can no longer start.

    async def publish(event):
        await admitted.wait()

    owner.rest.pacer.reserve = AsyncMock(side_effect=reserve)
    owner.publish = publish
    try:
        with (
            capture_logs() as logs,
            patch.object(book_rest, "log", structlog.get_logger()),
            patch.object(book_rest, "time", side_effect=lambda: now[0]),
        ):
            await owner.sweep(CLOSE)
            warnings = [r for r in logs if r["event"] == "book_sweep_incomplete"]
            assert len(warnings) == 1
            warning = warnings[0]
            assert warning["log_level"] == "warning"
            assert warning["missing"] == 2 and warning["write_pending"] == 1
            assert warning["failure_reasons"] == {"not_reached": 1}
            assert warning["failures"] == warning["not_reached"] == 1
            assert warning["fetched_write_pending"] == 1
            assert warning["diagnostics"] == owner.status()["diagnostics"]
    finally:
        admitted.set()
        await owner.close()
    assert owner.counts["rows"] == 1 and owner.counts["failures"] == 1
