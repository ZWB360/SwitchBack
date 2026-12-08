"""Meta-tests of the practice track (spec Section 7.8): no JVM, run in both modes."""

from __future__ import annotations

import importlib
import inspect
import json
import re
from pathlib import Path
from typing import Any

import pytest

from practice._kit.lint import violations

ROOT = Path(__file__).resolve().parent.parent
PRACTICE = ROOT / "practice"
EXERCISES = sorted(path for path in PRACTICE.glob("ex*_*") if path.is_dir())
NOTEBOOKS = sorted(PRACTICE.glob("*/*.ipynb"))
WALKTHROUGH = ROOT / "docs" / "lakehouse_walkthrough.md"
NOTEBOOK_LIMIT_BYTES = 1_000_000
LINK = re.compile(r"lakehouse_walkthrough\.md#([A-Za-z0-9_\-]+)")
STEP_ROW = re.compile(r"^\| (\d[a-z]|C) \|", re.MULTILINE)


def _owner(folder: Path) -> str:
    return str(importlib.import_module(f"practice.{folder.name}").OWNER_MODULE)


def _ids(path: Path) -> str:
    return path.name


@pytest.mark.parametrize("folder", EXERCISES, ids=_ids)
def test_every_exercise_is_complete(folder: Path) -> None:
    for name in ("__init__.py", "BRIEF.md", f"{_owner(folder)}.py", "answer_key.py"):
        assert (folder / name).is_file(), f"{folder.name} has no {name}"
    assert list(folder.glob("test_*_*.py")), f"{folder.name} has no grader"
    assert len(list(folder.glob("*.ipynb"))) == 1, f"{folder.name} needs exactly one notebook"


@pytest.mark.parametrize("folder", EXERCISES, ids=_ids)
def test_your_module_matches_its_answer_key(folder: Path) -> None:
    owner = importlib.import_module(f"practice.{folder.name}.{_owner(folder)}")
    key = importlib.import_module(f"practice.{folder.name}.answer_key")
    assert sorted(owner.__all__) == sorted(key.__all__)
    for name in owner.__all__:
        mine, theirs = getattr(owner, name), getattr(key, name)
        if inspect.isfunction(mine):
            assert inspect.isfunction(theirs), name
            assert _parameters(mine) == _parameters(theirs), name


def _parameters(function: Any) -> list[tuple[str, object, object]]:
    parameters = inspect.signature(function).parameters.values()
    return [(p.name, p.kind, p.default) for p in parameters]


@pytest.mark.parametrize("folder", EXERCISES, ids=_ids)
def test_the_house_rules(folder: Path) -> None:
    exercise = int(folder.name[2])
    assert violations(folder / f"{_owner(folder)}.py", exercise=exercise) == []
    assert violations(folder / "answer_key.py", exercise=exercise, owner=False) == []


@pytest.mark.parametrize("notebook", NOTEBOOKS, ids=_ids)
def test_notebooks_are_valid_and_cleared(notebook: Path) -> None:
    assert notebook.stat().st_size < NOTEBOOK_LIMIT_BYTES
    data = json.loads(notebook.read_text(encoding="utf-8"))
    assert data["nbformat"] == 4
    for cell in data["cells"]:
        assert cell.get("id"), "every cell needs an id (nbformat 4.5)"
        if cell["cell_type"] == "code":
            assert cell.get("outputs") == [], "clear the notebook's outputs before committing"
            assert cell.get("execution_count") is None, "clear the notebook's outputs"


def test_brief_links_to_the_walkthrough_resolve() -> None:
    anchors = _anchors(WALKTHROUGH.read_text(encoding="utf-8"))
    for brief in sorted(PRACTICE.glob("*/BRIEF.md")):
        for anchor in LINK.findall(brief.read_text(encoding="utf-8")):
            assert anchor in anchors, f"{brief.parent.name}/BRIEF.md links to missing #{anchor}"


def _anchors(markdown: str) -> set[str]:
    """GitHub's heading anchors: lower case, punctuation dropped, spaces to hyphens."""
    found, in_code = set(), False
    for line in markdown.splitlines():
        if line.startswith("```"):
            in_code = not in_code
        elif not in_code and line.startswith("#"):
            text = line.lstrip("#").strip().lower()
            found.add(re.sub(r"[^\w\- ]", "", text).replace(" ", "-"))
    return found


def test_the_progress_table_lists_every_step() -> None:
    rows = set(STEP_ROW.findall((PRACTICE / "README.md").read_text(encoding="utf-8")))
    steps = {path.name.split("_")[1] for path in PRACTICE.glob("ex*_*/test_*_*.py")}
    assert steps <= rows, f"steps missing from practice/README.md: {sorted(steps - rows)}"
