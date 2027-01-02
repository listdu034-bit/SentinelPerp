"""Ensure the API app imports cleanly without picks-only dependencies (e.g. numba)."""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_PKG_RE = re.compile(r"^\s*([A-Za-z0-9_.-]+)")


def _parse_requirement_names(path: Path) -> set[str]:
    names: set[str] = set()
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line or line.startswith("-"):
            continue
        match = _PKG_RE.match(line)
        if match:
            names.add(match.group(1).lower().replace("-", "_"))
    return names


def test_api_main_imports_without_picks_only_packages():
    """Subprocess import of backend.api.main succeeds with picks-only deps blocked."""
    api_pkgs = _parse_requirement_names(ROOT / "requirements.txt")
    picks_pkgs = _parse_requirement_names(ROOT / "requirements-picks.txt")
    blocked = sorted(picks_pkgs - api_pkgs)
    assert "numba" in blocked

    code = (
        "import importlib.abc, sys\n"
        f"BLOCKED = set({blocked!r})\n"
        "class _Blocker(importlib.abc.MetaPathFinder):\n"
        "    def find_spec(self, fullname, path, target=None):\n"
        "        top = fullname.split('.', 1)[0].lower().replace('-', '_')\n"
        "        if top in BLOCKED:\n"
        "            raise ModuleNotFoundError(f'Blocked: {fullname}')\n"
        "        return None\n"
        "sys.meta_path.insert(0, _Blocker())\n"
        "import backend.api.main\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, (
        f"backend.api.main failed to import without {blocked}:\n"
        f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    )
