"""Selection for scripts/reanalyze_cases.py. No database connection."""

from scripts.reanalyze_cases import execute, parse_args, plan


def test_plan_includes_missing_and_other_prompt_versions():
    rows = [("a", None), ("b", "case-v0"), ("c", "case-v1"), ("d", "case-v2")]
    assert plan(rows, "case-v1") == ["a", "b", "d"]
    assert plan([], "case-v1") == []


def test_dry_run_is_the_default_and_does_not_enqueue():
    calls = []
    ids = execute(
        ["--prompt-version", "case-v1"],
        rows=[("a", None), ("b", "case-v1")],
        enqueue=calls.append,
    )
    assert ids == ["a"]
    assert calls == []
    assert parse_args(["--prompt-version", "case-v1"]).apply is False


def test_apply_enqueues_only_the_selected_ids():
    calls = []
    ids = execute(
        ["--prompt-version", "case-v2", "--apply"],
        rows=[("a", "case-v1"), ("b", "case-v2")],
        enqueue=calls.append,
    )
    assert ids == ["a"]
    assert calls == [["a"]]


def test_prompt_version_is_required():
    try:
        parse_args([])
    except SystemExit as exc:
        assert exc.code not in (0, None)
    else:
        raise AssertionError("expected an error")
