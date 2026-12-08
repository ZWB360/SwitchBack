"""Notebook helpers: the scaffold writer and the cells every exercise notebook shares.

Each notebook is generated once with ``write_notebook``; it is then the owner's
scratch space. Notebooks are committed with outputs cleared (practice/test_track.py).
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

SETUP = """\
# Setup (leave it as it is). Finds the repository, reloads your edited
# .py files automatically, and starts this kernel's one Spark session.
import os
import sys
from pathlib import Path

root = next(p for p in [Path.cwd(), *Path.cwd().parents] if (p / "pyproject.toml").is_file())
os.chdir(root)
if str(root) not in sys.path:
    sys.path.insert(0, str(root))
%load_ext autoreload
%autoreload 2
from pyspark.sql import functions as F
from pyspark.sql import Window

from practice._kit.data import notebook_demo, notebook_edge, raw_rows, sandbox, values
from practice._kit.dbt import dbt_sql
from practice._kit.grade import grade
from practice._kit.notebook import display, show_plan
from practice._kit.session import practice_spark

spark = practice_spark(ui=True)"""

DATABRICKS = """\
## On Databricks (module 6)

- `spark` already exists there: skip the setup cell.
- `display(df)` is built in, with charts.
- A `%sql` cell replaces `spark.sql(...)` over a temp view.
- The parameters cell becomes job widgets (`dbutils.widgets.get`).
- Auto Loader (`cloudFiles`) replaces exercise 4's file source; deletion vectors,
  on by default there, change exercise 5's file metrics.
- No `sparkContext`, RDDs or `_jvm` on serverless compute: the house rules already
  keep them out of your code."""


def write_notebook(path: Path, cells: Sequence[tuple[str, str]]) -> None:
    """Write an nbformat 4.5 notebook with no outputs: ``cells`` are (kind, source)."""
    notebook = {
        "cells": [_cell(index, kind, source) for index, (kind, source) in enumerate(cells)],
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3 (ipykernel)",
                "language": "python",
                "name": "python3",
            },
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    path.write_text(json.dumps(notebook, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")


def _cell(index: int, kind: str, source: str) -> dict[str, object]:
    if kind not in ("markdown", "code"):
        raise ValueError(f"A cell is markdown or code, not {kind!r}")
    cell: dict[str, object] = {
        "cell_type": kind,
        "id": f"cell-{index:02d}",
        "metadata": {},
        "source": source.splitlines(keepends=True),
    }
    if kind == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    return cell


def opening_cells(title: str) -> list[tuple[str, str]]:
    """The title, the one-JVM rule, and the setup cell."""
    intro = (
        f"# {title}\n\n"
        "Your scratch space: explore the data, predict and read plans, open the Spark UI, "
        "then grade. Read [BRIEF.md](BRIEF.md) first.\n\n"
        "**One JVM.** This kernel holds one until you shut it down (`spark.stop()` does not "
        "end it). Shut the kernel down before a terminal pytest run or a lakehouse command, "
        "and when the live service's tested dbt build is due. Never `data/live`."
    )
    return [("markdown", intro), ("code", SETUP)]


def closing_cells(steps: Sequence[str]) -> list[tuple[str, str]]:
    """Grading, the pull request checklist, and what changes on Databricks."""
    grading = "\n".join(f'grade("{step}")  # grade("{step}", exam=True) adds dbt' for step in steps)
    before = (
        "## Before your pull request\n\n"
        "1. Shut this kernel down, then run the step's grader once in a terminal "
        "(BRIEF.md says how).\n"
        "2. Copy into the pull request: the `explain()` of your function's result, with one "
        "line per Exchange (its key, and why the step needs it), and the Spark UI numbers the "
        "brief asks for.\n"
        "3. Answer the brief's questions.\n"
        "4. Clear this notebook's outputs before you commit."
    )
    return [
        ("markdown", "## Grade\n\nRuns the step's grader in this kernel, on this session."),
        ("code", grading),
        ("markdown", before),
        ("markdown", DATABRICKS),
    ]


def display(frame: DataFrame, n: int = 20) -> None:
    """Show rows in full (Databricks' own ``display()`` is richer)."""
    frame.show(n, truncate=False)


def show_plan(frame: DataFrame, mode: str = "formatted") -> None:
    """``explain()`` in ``mode``. Read it bottom up: the scan first, the result last."""
    frame.explain(mode=mode)
