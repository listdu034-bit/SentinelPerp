"""Select optional heavy modules from source, never import them for detection."""

import ast
import json
import sys
from pathlib import Path

candidates = {
    "tests/test_book_process_integration.py": "test_289_symbols",
    "tests/test_cross_section_integration.py": "test_289_symbols",
    "tests/test_cross_section_status_integration.py": None,
    "tests/test_cvd_invalidation_integration.py": None,
}
selected = []
report = {}
for name, prefix in candidates.items():
    path = Path(name)
    if not path.exists():
        report[name] = "not applicable: module absent on checked-out branch"
        continue
    tree = ast.parse(path.read_text(), filename=name)
    names = [
        node.name
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name.startswith(prefix or "test_")
    ]
    if not names:
        report[name] = "not applicable: matching test absent"
        continue
    selectors = [f"{name}::{test}" for test in names]
    selected.extend(selectors)
    report[name] = selectors
output = Path(sys.argv[1])
output.parent.mkdir(parents=True, exist_ok=True)
output.write_text(json.dumps(report, indent=2) + "\n")
for selector in selected:
    print(selector)
