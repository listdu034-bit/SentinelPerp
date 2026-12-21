"""Deterministic 3-way test-file sharding for parallel backend CI."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Iterable
from pathlib import Path

# Single source of truth for Binance test files excluded from Python 3.12 backend
# jobs because they require Python 3.13 + cryptofeed 3 (covered by the dedicated
# `binance` CI job).
BINANCE_PY313_IGNORES: tuple[str, ...] = (
    "tests/test_bn_feeds.py",
    "tests/test_bn_ingest.py",
    "tests/test_bn_refill.py",
    "tests/test_bn_oi_ratios.py",
    "tests/test_bn_book.py",
    "tests/test_bn_main.py",
    "tests/test_bn_streams_integration.py",
    "tests/test_bn_oi_ratios_integration.py",
    "tests/test_bn_book_integration.py",
    "tests/test_bn_switch_quotes.py",
)

OLD_API_TEST_FILE = "tests/test_long_short_features_integration.py"
OLD_API_BUILD_OVERHEAD_S = 41.0
DEFAULT_FILE_DURATION_S = 0.5
DEFAULT_NUM_SHARDS = 3

# Measured per-file durations (> 0.5s) from:
#   origin/ci-results:feat/bn-history/50811438789-1/backend/full/junit.xml
# Files absent from this map (small or newly added test files) default to
# DEFAULT_FILE_DURATION_S.
FILE_DURATIONS_S: dict[str, float] = {
    "tests/test_book_hedge_busy.py": 75.37,
    "tests/test_bn_switch_load_integration.py": 53.08,
    "tests/test_book_pacer_drift.py": 46.89,
    "tests/test_review1.py": 45.71,
    "tests/test_bn_symbols_integration.py": 38.86,
    "tests/test_bn_symbols.py": 38.55,
    "tests/test_auth.py": 25.23,
    "tests/test_phase_hourly.py": 12.75,
    "tests/test_backfill_basis_obi_integration.py": 8.44,
    "tests/test_cycle_library.py": 7.96,
    "tests/test_long_short_features_integration.py": 7.22,
    "tests/test_bn_history_calc.py": 7.18,
    "tests/test_book_diagnostics.py": 6.80,
    "tests/test_api.py": 5.64,
    "tests/test_obi_10bps_migration.py": 5.16,
    "tests/test_feature_hourly_integration.py": 4.33,
    "tests/test_cross_section_integration.py": 4.32,
    "tests/test_final_row_audit_integration.py": 4.24,
    "tests/test_candle_live_writer_integration.py": 4.18,
    "tests/test_drop_feature_aggregates_integration.py": 3.76,
    "tests/test_rolling_features_api.py": 3.56,
    "tests/test_completeness.py": 3.12,
    "tests/test_api_logging.py": 2.92,
    "tests/test_rolling_features_integration.py": 2.81,
    "tests/test_source_status_integration.py": 2.72,
    "tests/test_okx_account.py": 2.58,
    "tests/test_book_rest.py": 2.49,
    "tests/test_book_rest_integration.py": 2.49,
    "tests/test_basis_migration.py": 2.38,
    "tests/test_book_band_migration.py": 2.28,
    "tests/test_integrity_integration.py": 2.20,
    "tests/test_consensus_bracket.py": 2.10,
    "tests/test_cvd_rollup.py": 1.98,
    "tests/test_funding_percentile_7d_integration.py": 1.85,
    "tests/test_analysis_rules_api.py": 1.75,
    "tests/test_cycle_watch.py": 1.72,
    "tests/test_bn_history_sources.py": 1.61,
    "tests/test_m2.py": 1.54,
    "tests/test_oi_acceleration_24h.py": 1.50,
    "tests/test_mark_index_candles.py": 1.18,
    "tests/test_obi_10bps_integration.py": 1.17,
    "tests/test_bn_history_runner.py": 1.04,
    "tests/test_desk.py": 1.02,
    "tests/test_api_integration.py": 1.02,
    "tests/test_hardening.py": 0.97,
    "tests/test_api_slow_request.py": 0.92,
    "tests/test_writer_review.py": 0.87,
    "tests/test_funding_percentile_7d.py": 0.83,
    "tests/test_top_watch_integration.py": 0.79,
    "tests/test_completeness_integration.py": 0.77,
    "tests/test_book_hedge.py": 0.77,
    "tests/test_bn_switch_schema_integration.py": 0.75,
    "tests/test_migrations_existing.py": 0.72,
    "tests/test_book_write_lane.py": 0.62,
    "tests/test_collector.py": 0.61,
    "tests/test_trade_batch_ingest.py": 0.57,
    "tests/test_bn_switch_runtime.py": 0.53,
    "tests/test_reference_symbols_integration.py": 0.52,
}


def _normalize_path(path: str | Path) -> str:
    text = path.as_posix() if isinstance(path, Path) else str(path).replace("\\", "/")
    while text.startswith("./"):
        text = text[2:]
    return text


def discover_test_files(root: str | Path = ".") -> list[str]:
    """Return sorted test files under `tests/`, excluding BINANCE_PY313_IGNORES."""
    root_path = Path(root)
    tests_dir = root_path / "tests"
    if not tests_dir.is_dir():
        return []
    ignored = set(BINANCE_PY313_IGNORES)
    discovered: list[str] = []
    for path in tests_dir.rglob("test_*.py"):
        if not path.is_file():
            continue
        rel = path.relative_to(root_path).as_posix()
        if "__pycache__" in path.parts or rel in ignored:
            continue
        discovered.append(rel)
    return sorted(discovered)


def file_duration_s(
    path: str,
    durations: dict[str, float] | None = None,
) -> float:
    """Return the estimated test execution duration in seconds for a test file."""
    table = FILE_DURATIONS_S if durations is None else durations
    return table.get(_normalize_path(path), DEFAULT_FILE_DURATION_S)


def effective_weight(
    path: str,
    durations: dict[str, float] | None = None,
    old_api_overhead_s: float = OLD_API_BUILD_OVERHEAD_S,
) -> float:
    """Return scheduling weight including old-API build overhead if applicable."""
    normalized = _normalize_path(path)
    weight = file_duration_s(normalized, durations=durations)
    if normalized == OLD_API_TEST_FILE:
        weight += old_api_overhead_s
    return weight


def partition_test_files(
    files: Iterable[str | Path] | None = None,
    num_shards: int = DEFAULT_NUM_SHARDS,
) -> dict[str, list[str]]:
    """Deterministically partition test files across `suite-1..suite-N` via LPT."""
    if num_shards < 1:
        raise ValueError(f"num_shards must be >= 1, got {num_shards}")
    ignored = set(BINANCE_PY313_IGNORES)
    if files is None:
        candidates = discover_test_files()
    else:
        candidates = sorted(
            {
                normalized
                for item in files
                if (normalized := _normalize_path(item)) and normalized not in ignored
            }
        )

    ordered = sorted(
        candidates,
        key=lambda path: (-effective_weight(path), path),
    )
    loads = [0.0] * num_shards
    buckets: list[list[str]] = [[] for _ in range(num_shards)]
    for path in ordered:
        shard_idx = min(range(num_shards), key=lambda idx: (loads[idx], idx))
        buckets[shard_idx].append(path)
        loads[shard_idx] += effective_weight(path)

    return {f"suite-{idx + 1}": sorted(bucket) for idx, bucket in enumerate(buckets)}


def build_plan(
    files: Iterable[str | Path] | None = None,
    num_shards: int = DEFAULT_NUM_SHARDS,
) -> dict[str, object]:
    """Return a JSON-serializable summary of the shard plan and estimated times."""
    shards = partition_test_files(files=files, num_shards=num_shards)
    shard_stats: dict[str, dict[str, object]] = {}
    for name, shard_files in shards.items():
        test_s = sum(file_duration_s(path) for path in shard_files)
        needs_old_api = OLD_API_TEST_FILE in shard_files
        overhead_s = OLD_API_BUILD_OVERHEAD_S if needs_old_api else 0.0
        shard_stats[name] = {
            "file_count": len(shard_files),
            "test_duration_s": round(test_s, 2),
            "build_overhead_s": round(overhead_s, 2),
            "effective_total_s": round(test_s + overhead_s, 2),
            "needs_old_api": needs_old_api,
        }
    return {
        "num_shards": num_shards,
        "total_files": sum(len(shard_files) for shard_files in shards.values()),
        "old_api_test_file": OLD_API_TEST_FILE,
        "old_api_build_overhead_s": OLD_API_BUILD_OVERHEAD_S,
        "shards": shard_stats,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Deterministic backend test sharding and Binance ignore source."
    )
    parser.add_argument(
        "--root",
        default=".",
        help="Repository root containing tests/ (default: current directory).",
    )
    parser.add_argument(
        "--num-shards",
        type=int,
        default=DEFAULT_NUM_SHARDS,
        help=f"Number of suite shards (default: {DEFAULT_NUM_SHARDS}).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    files_parser = subparsers.add_parser(
        "files", help="Print one test file path per line for a shard."
    )
    files_parser.add_argument(
        "part", help="Shard name (e.g. suite-1, suite-2, suite-3)"
    )

    old_api_parser = subparsers.add_parser(
        "needs-old-api",
        help="Print 'true' if OLD_API_TEST_FILE belongs to <part>, else 'false'.",
    )
    old_api_parser.add_argument("part", help="Matrix part name")

    subparsers.add_parser(
        "ignores",
        help="Print one --ignore=<path> per line for BINANCE_PY313_IGNORES.",
    )
    subparsers.add_parser(
        "plan",
        help="Print JSON summary of shard counts and estimated durations.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "ignores":
        for path in BINANCE_PY313_IGNORES:
            print(f"--ignore={path}")
        return 0

    discovered = discover_test_files(args.root)
    shards = partition_test_files(discovered, num_shards=args.num_shards)

    if args.command == "files":
        if args.part not in shards:
            valid = ", ".join(shards)
            print(
                f"Unknown shard {args.part!r} (expected one of: {valid})",
                file=sys.stderr,
            )
            return 2
        for path in shards[args.part]:
            print(path)
        return 0

    if args.command == "needs-old-api":
        print("true" if OLD_API_TEST_FILE in shards.get(args.part, ()) else "false")
        return 0

    if args.command == "plan":
        print(
            json.dumps(
                build_plan(discovered, num_shards=args.num_shards),
                indent=2,
            )
        )
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
