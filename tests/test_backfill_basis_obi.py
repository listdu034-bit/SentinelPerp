"""Refactor parity and opt-in argument validation without any network or database."""

import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from backend.features.calculator import basis_features, calculate_features
from scripts.backfill_basis_obi import arguments, validate


@pytest.mark.parametrize(
    "basis",
    [
        {},
        {"mark": {"close": 101, "revised": False}},
        {
            "mark": {"close": 101, "revised": True},
            "index": {"close": 100, "revised": False},
        },
        {
            "mark": {"close": 101, "revised": False},
            "index": {"close": 100, "revised": False},
        },
    ],
)
def test_basis_refactor_exactly_matches_prechange_live_output(basis):
    from test_basis_feature import M

    namespace = {"__name__": "original_basis_calculator"}
    source = subprocess.check_output(
        ["git", "show", "c23722e:backend/features/calculator.py"],
        cwd=Path(__file__).parents[1],
        text=True,
    )
    exec(compile(source, "c23722e:calculator.py", "exec"), namespace)
    sources = dict(candles=[], basis=basis)
    actual = calculate_features("BTC-USDT-SWAP", M, sources, 1)
    legacy = namespace["calculate_features"]("BTC-USDT-SWAP", M, sources, 1)
    assert actual.top_position_ls_status == "MISSING"
    assert actual.model_copy(update={"top_position_ls_status": None}) == legacy
    assert actual.model_dump(include=set(basis_features(basis))) == basis_features(
        basis
    )


def test_arguments_are_dry_run_unless_explicit_apply(tmp_path):
    args = [
        "--feature",
        "basis",
        "--start",
        "2026-11-05T06:58:00Z",
        "--end",
        "2026-11-08T04:45:00Z",
    ]
    assert not arguments(args).apply
    assert arguments(args + ["--apply"]).apply
    sizes = tmp_path / "sizes.json"
    sizes.write_text('{"BTC-USDT-SWAP":0.01}')
    obi = [
        "--feature",
        "obi",
        "--start",
        "2026-11-08T12:33:00Z",
        "--end",
        "2026-11-08T15:15:00Z",
    ]
    assert arguments(obi + ["--contract-sizes", str(sizes)]).contract_sizes == {
        "BTC-USDT-SWAP": 0.01
    }
    for bad in (
        [
            "--feature",
            "basis",
            "--start",
            "2026-11-08T00:00:00",
            "--end",
            "2026-11-09T00:00:00Z",
        ],
        [
            "--feature",
            "basis",
            "--start",
            "2026-11-08T00:00:01Z",
            "--end",
            "2026-11-09T00:00:00Z",
        ],
        [
            "--feature",
            "basis",
            "--start",
            "2026-11-09T00:00:00Z",
            "--end",
            "2026-11-08T00:00:00Z",
        ],
        args + ["--batch-minutes", "0"],
        args + ["--sleep-seconds", "nan"],
        obi,
        obi + ["--start", "2026-11-08T12:32:00Z", "--contract-sizes", str(sizes)],
    ):
        with pytest.raises(SystemExit):
            arguments(bad)


def test_obi_later_dry_run_but_narrow_apply_and_no_future(tmp_path):
    sizes = tmp_path / "sizes.json"
    sizes.write_text('{"BTC-USDT-SWAP":0.01}')
    later = [
        "--feature",
        "obi",
        "--start",
        "2026-11-08T15:15:00Z",
        "--end",
        "2026-11-08T16:15:00Z",
        "--contract-sizes",
        str(sizes),
    ]
    assert not arguments(later).apply
    with pytest.raises(SystemExit):
        arguments(later + ["--apply"])
    now = datetime(2026, 11, 11, tzinfo=timezone.utc)
    start = datetime(2026, 11, 8, 15, 15, tzinfo=timezone.utc)
    validate("obi", start, now, 60, 1, now=now)
    with pytest.raises(ValueError, match="end <= now"):
        validate("obi", start, now + timedelta(minutes=1), 60, 1, now=now)
    # Basis retains its existing range policy, including no wall-clock cap.
    validate("basis", start, now + timedelta(days=1), 60, 1, apply=True, now=now)
