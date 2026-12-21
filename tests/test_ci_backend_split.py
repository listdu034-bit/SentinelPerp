"""Unit tests for backend CI test sharding and JUnit aggregation/verification."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

from ci import junit_summary, shard_tests

REPO_ROOT = Path(__file__).resolve().parent.parent


def _write_junit(
    path: Path,
    cases: list[tuple[str, str, str | None]],
    *,
    suite_name: str = "pytest",
) -> Path:
    """Write a JUnit XML with `(classname, name, status)` tuples.

    `status` is `None` (passed), `"failure"`, `"error"`, or `"skipped"`.
    """
    failures = sum(1 for _, _, st in cases if st == "failure")
    errors = sum(1 for _, _, st in cases if st == "error")
    skipped = sum(1 for _, _, st in cases if st == "skipped")

    root = ET.Element("testsuites", {"name": "pytest tests"})
    suite = ET.SubElement(
        root,
        "testsuite",
        {
            "name": suite_name,
            "tests": str(len(cases)),
            "failures": str(failures),
            "errors": str(errors),
            "skipped": str(skipped),
            "time": "1.250",
        },
    )
    for classname, name, status in cases:
        tc = ET.SubElement(
            suite,
            "testcase",
            {"classname": classname, "name": name, "time": "0.100"},
        )
        if status == "failure":
            fail = ET.SubElement(tc, "failure", {"message": "assertion failed"})
            fail.text = "AssertionError: boom"
        elif status == "error":
            err = ET.SubElement(tc, "error", {"message": "setup error"})
            err.text = "RuntimeError: fixture error"
        elif status == "skipped":
            ET.SubElement(tc, "skipped", {"message": "skipped for test"})

    path.parent.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(path, encoding="utf-8", xml_declaration=True)
    return path


def _run_cli(
    script: str,
    args: list[str],
    *,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    run_env = os.environ.copy()
    run_env.pop("CI_ARTIFACTS", None)
    run_env.pop("GITHUB_STEP_SUMMARY", None)
    if env:
        run_env.update(env)
    return subprocess.run(
        [sys.executable, str(REPO_ROOT / script), *args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        env=run_env,
        check=False,
    )


def test_partition_covers_repo_tests_disjoint_and_deterministic():
    all_repo_tests = sorted(
        p.relative_to(REPO_ROOT).as_posix()
        for p in (REPO_ROOT / "tests").rglob("test_*.py")
        if "__pycache__" not in p.parts
    )
    expected = [f for f in all_repo_tests if f not in shard_tests.BINANCE_PY313_IGNORES]
    discovered = shard_tests.discover_test_files(REPO_ROOT)
    assert discovered == expected
    assert len(shard_tests.BINANCE_PY313_IGNORES) == 10

    shards = shard_tests.partition_test_files(discovered, num_shards=3)
    assert list(shards.keys()) == ["suite-1", "suite-2", "suite-3"]

    union: list[str] = []
    for name, files in shards.items():
        assert files == sorted(files), f"{name} must be sorted alphabetically"
        assert len(files) > 0
        for path in files:
            assert path not in shard_tests.BINANCE_PY313_IGNORES
        union.extend(files)

    # Disjoint and complete
    assert len(union) == len(set(union))
    assert sorted(union) == expected

    # Deterministic regardless of input order
    shards_reversed = shard_tests.partition_test_files(
        list(reversed(discovered)), num_shards=3
    )
    assert shards_reversed == shards

    # OLD_API_TEST_FILE lands in exactly 1 shard
    old_api_shards = [
        name for name, files in shards.items() if shard_tests.OLD_API_TEST_FILE in files
    ]
    assert len(old_api_shards) == 1


def test_partition_includes_new_file_automatically():
    discovered = shard_tests.discover_test_files(REPO_ROOT)
    synthetic = "tests/test_synthetic_brand_new_feature.py"
    assert synthetic not in discovered

    shards = shard_tests.partition_test_files([*discovered, synthetic], num_shards=3)
    owners = [name for name, files in shards.items() if synthetic in files]
    assert len(owners) == 1

    # Also verify filesystem discovery picks up newly created files and ignores Binance
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / "tests").mkdir()
        (root / "tests" / "test_alpha.py").write_text("def test_ok(): pass\n")
        (root / "tests" / "test_bn_feeds.py").write_text("def test_ignored(): pass\n")
        (root / "tests" / "helper.py").write_text("VALUE = 1\n")
        found = shard_tests.discover_test_files(root)
        assert found == ["tests/test_alpha.py"]


def test_partition_effective_totals_balanced_within_20s():
    discovered = shard_tests.discover_test_files(REPO_ROOT)
    shards = shard_tests.partition_test_files(discovered, num_shards=3)

    effective_totals = {
        name: sum(shard_tests.effective_weight(path) for path in files)
        for name, files in shards.items()
    }
    spread = max(effective_totals.values()) - min(effective_totals.values())
    assert spread <= 20.0, f"Shard spread too wide: {effective_totals}"

    raw_totals = {
        name: sum(shard_tests.file_duration_s(path) for path in files)
        for name, files in shards.items()
    }
    old_api_shard = next(
        name for name, files in shards.items() if shard_tests.OLD_API_TEST_FILE in files
    )
    other_shards = [name for name in shards if name != old_api_shard]
    for other in other_shards:
        # The shard with OLD_API_TEST_FILE should have ~41s fewer raw test seconds
        assert raw_totals[other] - raw_totals[old_api_shard] > 20.0


def test_shard_tests_cli_subcommands():
    # ignores subcommand
    res_ignores = _run_cli("ci/shard_tests.py", ["ignores"])
    assert res_ignores.returncode == 0, res_ignores.stderr
    ignore_lines = [line for line in res_ignores.stdout.splitlines() if line]
    assert ignore_lines == [
        f"--ignore={path}" for path in shard_tests.BINANCE_PY313_IGNORES
    ]

    # files subcommand across all 3 shards
    seen: list[str] = []
    old_api_flags: dict[str, str] = {}
    for part in ("suite-1", "suite-2", "suite-3"):
        res_files = _run_cli("ci/shard_tests.py", ["files", part])
        assert res_files.returncode == 0, res_files.stderr
        files = [line for line in res_files.stdout.splitlines() if line]
        assert files == sorted(files)
        seen.extend(files)

        res_old = _run_cli("ci/shard_tests.py", ["needs-old-api", part])
        assert res_old.returncode == 0, res_old.stderr
        old_api_flags[part] = res_old.stdout.strip()

    assert len(seen) == len(set(seen))
    assert sorted(seen) == shard_tests.discover_test_files(REPO_ROOT)
    assert list(old_api_flags.values()).count("true") == 1
    assert list(old_api_flags.values()).count("false") == 2

    # Non-suite parts return false with exit 0
    for extra_part in ("heavy", "roundtrip"):
        res_extra = _run_cli("ci/shard_tests.py", ["needs-old-api", extra_part])
        assert res_extra.returncode == 0
        assert res_extra.stdout.strip() == "false"

    # Unknown part for `files` exits non-zero
    res_bad = _run_cli("ci/shard_tests.py", ["files", "suite-99"])
    assert res_bad.returncode != 0

    # plan subcommand outputs valid JSON summary
    res_plan = _run_cli("ci/shard_tests.py", ["plan"])
    assert res_plan.returncode == 0, res_plan.stderr
    plan = json.loads(res_plan.stdout)
    assert plan["num_shards"] == 3
    assert plan["total_files"] == len(seen)
    assert set(plan["shards"].keys()) == {"suite-1", "suite-2", "suite-3"}


def test_nodeid_to_junit_id_class_method_and_parametrized():
    assert junit_summary.nodeid_to_junit_id("tests/test_api.py::test_health") == (
        "tests.test_api",
        "test_health",
    )
    assert junit_summary.nodeid_to_junit_id(
        "tests/test_a.py::TestCls::test_m[1.5-a::b]"
    ) == (
        "tests.test_a.TestCls",
        "test_m[1.5-a::b]",
    )
    assert junit_summary.nodeid_to_junit_id(
        "tests/sub/pkg/test_nested.py::TestOuter::TestInner::test_x[k::v-1]"
    ) == (
        "tests.sub.pkg.test_nested.TestOuter.TestInner",
        "test_x[k::v-1]",
    )
    assert junit_summary.nodeid_to_junit_id("./tests/test_p.py::test_fn[a::b::c]") == (
        "tests.test_p",
        "test_fn[a::b::c]",
    )

    # parse_collected_nodeids ignores blanks, trailing summary, and warnings summary
    collected_text = "\n".join(
        [
            "tests/test_a.py::TestCls::test_m[1.5-a::b]",
            "tests/test_b.py::test_simple",
            "",
            "=================== warnings summary ===================",
            "tests/test_b.py::test_simple",
            "  /tmp/x.py:10: DeprecationWarning: ignore me",
            "",
            "-- Docs: https://docs.pytest.org/en/stable/how-to/capture-warnings.html",
            "2 tests collected, 1 warning in 0.42s",
        ]
    )
    parsed = junit_summary.parse_collected_nodeids(collected_text)
    assert parsed == [
        ("tests.test_a.TestCls", "test_m[1.5-a::b]"),
        ("tests.test_b", "test_simple"),
    ]


def test_junit_summary_happy_path_merge_verify_and_parts():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write_junit(
            root / "suite-1" / "junit.xml",
            [
                ("tests.test_a.TestCls", "test_m[1.5-a::b]", None),
                ("tests.test_a", "test_one", None),
            ],
            suite_name="suite-1",
        )
        _write_junit(
            root / "suite-2" / "junit.xml",
            [("tests.test_b", "test_two", None)],
            suite_name="suite-2",
        )
        _write_junit(
            root / "suite-3" / "junit.xml",
            [("tests.test_c", "test_three", None)],
            suite_name="suite-3",
        )
        _write_junit(
            root / "heavy" / "junit.xml",
            [("tests.test_heavy", "test_big", None)],
            suite_name="heavy",
        )
        # Empty not-applicable suite should not interfere with verification
        _write_junit(
            root / "heavy-empty" / "junit.xml",
            [],
            suite_name="heavy-not-applicable",
        )

        collected_file = root / "collected.txt"
        collected_file.write_text(
            "\n".join(
                [
                    "tests/test_a.py::TestCls::test_m[1.5-a::b]",
                    "tests/test_a.py::test_one",
                    "tests/test_b.py::test_two",
                    "tests/test_c.py::test_three",
                    "tests/test_heavy.py::test_big",
                    "",
                    "5 tests collected in 1.23s",
                ]
            )
            + "\n",
            encoding="utf-8",
        )

        status_dir = root / "status"
        for part in ("suite-1", "suite-2", "suite-3", "heavy", "roundtrip"):
            part_file = status_dir / part / "part-result.json"
            part_file.parent.mkdir(parents=True, exist_ok=True)
            part_file.write_text(
                json.dumps({"part": part, "outcome": "success"}),
                encoding="utf-8",
            )

        merged_path = root / "merged-junit.xml"
        res = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--merge-junit",
                str(merged_path),
                "--verify-collected",
                str(collected_file),
                "--part-status-dir",
                str(status_dir),
                "--expect-parts",
                "suite-1,suite-2,suite-3,heavy,roundtrip",
                str(root / "*" / "junit.xml"),
            ],
        )
        assert res.returncode == 0, res.stdout + res.stderr
        assert merged_path.is_file()
        merged_root = ET.parse(merged_path).getroot()
        assert merged_root.tag == "testsuites"
        assert merged_root.get("tests") == "5"
        assert len(list(merged_root.iter("testcase"))) == 5
        assert "Collected test ID verification" in res.stdout
        assert "Matrix part outcomes" in res.stdout

        # Also verify --part-results-json inline string works
        inline_json = json.dumps(
            {
                "suite-1": "success",
                "suite-2": "success",
                "suite-3": "success",
                "heavy": "success",
                "roundtrip": "success",
            }
        )
        res_inline = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--verify-collected",
                str(collected_file),
                "--part-results-json",
                inline_json,
                "--expect-parts",
                "suite-1,suite-2,suite-3,heavy,roundtrip",
                str(root / "*" / "junit.xml"),
            ],
        )
        assert res_inline.returncode == 0, res_inline.stdout + res_inline.stderr


def test_junit_summary_fails_on_duplicate_test_id():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write_junit(
            root / "suite-1" / "junit.xml",
            [("tests.test_a", "test_dup", None)],
        )
        _write_junit(
            root / "suite-2" / "junit.xml",
            [("tests.test_a", "test_dup", None)],
        )
        collected_file = root / "collected.txt"
        collected_file.write_text("tests/test_a.py::test_dup\n", encoding="utf-8")

        res = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--verify-collected",
                str(collected_file),
                str(root / "*" / "junit.xml"),
            ],
        )
        assert res.returncode == 1
        assert "Duplicate executed test IDs" in res.stdout
        assert "tests.test_a::test_dup" in res.stdout


def test_junit_summary_fails_on_missing_and_unexpected_test_ids():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        _write_junit(
            root / "suite-1" / "junit.xml",
            [
                ("tests.test_a", "test_present", None),
                ("tests.test_a", "test_extra", None),
            ],
        )
        collected_file = root / "collected.txt"
        collected_file.write_text(
            "tests/test_a.py::test_present\ntests/test_a.py::test_missing\n",
            encoding="utf-8",
        )

        res = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--verify-collected",
                str(collected_file),
                str(root / "*" / "junit.xml"),
            ],
        )
        assert res.returncode == 1
        assert "Missing test IDs" in res.stdout
        assert "tests.test_a::test_missing" in res.stdout
        assert "Unexpected test IDs" in res.stdout
        assert "tests.test_a::test_extra" in res.stdout


def test_junit_summary_fails_on_failure_and_no_skips():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        collected_file = root / "collected.txt"
        collected_file.write_text("tests/test_a.py::test_one\n", encoding="utf-8")

        # Failed test -> exit 1
        fail_xml = _write_junit(
            root / "fail" / "junit.xml",
            [("tests.test_a", "test_one", "failure")],
        )
        res_fail = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--verify-collected",
                str(collected_file),
                str(fail_xml),
            ],
        )
        assert res_fail.returncode == 1

        # Skipped test with --no-skips -> exit 1
        skip_xml = _write_junit(
            root / "skip" / "junit.xml",
            [("tests.test_a", "test_one", "skipped")],
        )
        res_skip = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--verify-collected",
                str(collected_file),
                str(skip_xml),
            ],
        )
        assert res_skip.returncode == 1

        # Skipped test WITHOUT --no-skips -> collected == passed + skipped -> exit 0
        res_allow_skip = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--verify-collected",
                str(collected_file),
                str(skip_xml),
            ],
        )
        assert res_allow_skip.returncode == 0, (
            res_allow_skip.stdout + res_allow_skip.stderr
        )


def test_junit_summary_fails_on_missing_or_failed_part():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        xml_path = _write_junit(
            root / "suite-1" / "junit.xml",
            [("tests.test_a", "test_one", None)],
        )

        # Missing expected part (roundtrip absent)
        missing_json = json.dumps(
            {
                "suite-1": "success",
                "suite-2": "success",
                "suite-3": "success",
                "heavy": "success",
            }
        )
        res_missing = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--part-results-json",
                missing_json,
                "--expect-parts",
                "suite-1,suite-2,suite-3,heavy,roundtrip",
                str(xml_path),
            ],
        )
        assert res_missing.returncode == 1
        assert "Missing expected parts: roundtrip" in res_missing.stdout

        # Non-success part via --part-status-dir
        status_dir = root / "status"
        outcomes = {
            "suite-1": "success",
            "suite-2": "failure",
            "suite-3": "success",
            "heavy": "success",
            "roundtrip": "success",
        }
        for part, outcome in outcomes.items():
            pfile = status_dir / part / "part-result.json"
            pfile.parent.mkdir(parents=True, exist_ok=True)
            pfile.write_text(
                json.dumps({"part": part, "outcome": outcome}),
                encoding="utf-8",
            )

        res_failed = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--part-status-dir",
                str(status_dir),
                "--expect-parts",
                "suite-1,suite-2,suite-3,heavy,roundtrip",
                str(xml_path),
            ],
        )
        assert res_failed.returncode == 1
        assert "Non-success parts: suite-2=failure" in res_failed.stdout


def test_junit_summary_backward_compatible_binance_mode():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        xml_path = _write_junit(
            root / "tests" / "junit.xml",
            [
                ("tests.test_bn_feeds", "test_feed_ok", None),
                ("tests.test_bn_ingest", "test_ingest_ok", None),
            ],
        )
        artifacts_dir = root / "artifacts"
        step_summary = root / "step_summary.md"

        res = _run_cli(
            "ci/junit_summary.py",
            ["--label", "binance", "--no-skips", str(root / "*" / "junit.xml")],
            env={
                "CI_ARTIFACTS": str(artifacts_dir),
                "GITHUB_STEP_SUMMARY": str(step_summary),
            },
        )
        assert res.returncode == 0, res.stdout + res.stderr
        assert "### binance test results" in res.stdout
        assert f"| {xml_path} | 2 | 0 | 0 | 0 |" in res.stdout
        assert (artifacts_dir / "summary.md").is_file()
        assert step_summary.is_file()
        assert "### binance test results" in (artifacts_dir / "summary.md").read_text()

        # --check-only does not write summary files
        artifacts_check = root / "artifacts_check"
        res_check = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "binance",
                "--no-skips",
                "--check-only",
                str(root / "*" / "junit.xml"),
            ],
            env={"CI_ARTIFACTS": str(artifacts_check)},
        )
        assert res_check.returncode == 0
        assert not (artifacts_check / "summary.md").exists()


def test_nodeid_to_junit_id_preserves_backslashes_unicode_and_slashes_in_params():
    # Only the file path before the first "::" has backslashes normalized to "/".
    assert junit_summary.nodeid_to_junit_id(
        r"tests/test_analysis_rules.py::test_flow_or_of_ands[-3-5-\u4e0b\u8dcc]"
    ) == (
        "tests.test_analysis_rules",
        r"test_flow_or_of_ands[-3-5-\u4e0b\u8dcc]",
    )
    assert junit_summary.nodeid_to_junit_id(
        r"tests/test_key_settings.py::test_invalid_key[sk-secret\nkey]"
    ) == (
        "tests.test_key_settings",
        r"test_invalid_key[sk-secret\nkey]",
    )
    assert junit_summary.nodeid_to_junit_id(
        r"tests\sub\test_paths.py::TestApi::test_route[/api/v1/items-中文-a\b]"
    ) == (
        "tests.sub.test_paths.TestApi",
        r"test_route[/api/v1/items-中文-a\b]",
    )

    # End-to-end verification with backslashes, unicode, and "/" in parameter IDs.
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        xml_path = _write_junit(
            root / "suite-1" / "junit.xml",
            [
                (
                    "tests.test_analysis_rules",
                    r"test_flow_or_of_ands[-3-5-\u4e0b\u8dcc]",
                    None,
                ),
                ("tests.test_key_settings", r"test_invalid_key[sk-secret\nkey]", None),
                ("tests.test_api", "test_route[/api/v1/items-中文]", None),
            ],
        )
        collected_file = root / "collected-nodeids.txt"
        collected_file.write_text(
            "\n".join(
                [
                    r"tests/test_analysis_rules.py::test_flow_or_of_ands[-3-5-\u4e0b\u8dcc]",
                    r"tests/test_key_settings.py::test_invalid_key[sk-secret\nkey]",
                    "tests/test_api.py::test_route[/api/v1/items-中文]",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        res = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--verify-collected",
                str(collected_file),
                str(xml_path),
            ],
        )
        assert res.returncode == 0, res.stdout + res.stderr

        # Missing collected nodeid list must fail red.
        res_missing = _run_cli(
            "ci/junit_summary.py",
            [
                "--label",
                "backend",
                "--no-skips",
                "--verify-collected",
                str(root / "does-not-exist.txt"),
                str(xml_path),
            ],
        )
        assert res_missing.returncode == 1
        assert "FAIL: collected nodeid file not found" in res_missing.stdout
