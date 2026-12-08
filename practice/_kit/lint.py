"""The house rules (spec Section 7.8) as an ast check of the owner's modules.

Owner code is plain DataFrame code that runs unchanged on Databricks serverless (module
6) and inside Dagster assets (module 5): no Python UDFs, no RDDs, no reach into the JVM,
no caching or session settings, and none of module 3's code, which the exercises rebuild.
"""

from __future__ import annotations

import ast
from pathlib import Path

ALLOWED_FROM_EXERCISE_4 = ("ridequeues.lakehouse.sources",)
ALLOWED_KIT = ("practice._kit.stub", "practice._kit.delta")
FORBIDDEN_NAMES = {"udf", "pandas_udf"}
FORBIDDEN_ATTRIBUTES = {
    "rdd",
    "sparkContext",
    "_jdf",
    "_jvm",
    "_jsc",
    "cache",
    "persist",
    "builder",
    *FORBIDDEN_NAMES,
}


def violations(path: Path, *, exercise: int, owner: bool = True) -> list[str]:
    """Each break of the house rules in ``path``, as text; ``owner=False`` skips imports."""
    tree = ast.parse(Path(path).read_text(encoding="utf-8"), filename=str(path))
    found: list[str] = []
    for node in ast.walk(tree):
        line = getattr(node, "lineno", 0)
        if isinstance(node, ast.ImportFrom) and node.module:
            names = {alias.name for alias in node.names}
            found += [f"line {line}: imports {name}" for name in sorted(names & FORBIDDEN_NAMES)]
            if owner:
                found += _imports(node.module, names, exercise, line)
        elif isinstance(node, ast.Import) and owner:
            for alias in node.names:
                found += _imports(alias.name, set(), exercise, line)
        elif isinstance(node, ast.Attribute):
            if node.attr in FORBIDDEN_ATTRIBUTES:
                found.append(f"line {line}: uses .{node.attr}")
            settings = isinstance(node.value, ast.Attribute) and node.value.attr == "conf"
            if node.attr == "set" and settings:
                found.append(f"line {line}: uses .conf.set (session settings)")
    return found


def _imports(module: str, names: set[str], exercise: int, line: int) -> list[str]:
    imported = f"{module}: {', '.join(sorted(names))}" if names else module
    if module.startswith("practice."):
        if module.endswith(".answer_key") or "answer_key" in names:
            return [f"line {line}: imports an answer key ({imported})"]
        if module.startswith("practice._kit") and module not in ALLOWED_KIT:
            return [f"line {line}: imports the grading kit ({imported})"]
        return []
    if module == "ridequeues.lakehouse" or module.startswith("ridequeues.lakehouse."):
        if exercise >= 4 and module in ALLOWED_FROM_EXERCISE_4:
            return []
        return [f"line {line}: imports module 3's code ({imported}); the exercises rebuild it"]
    return []
