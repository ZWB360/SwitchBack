"""grade(): run a step's grader inside a notebook's kernel, on the kernel's own session.

One JVM (spec Section 8): pytest runs in this process, and the graders' ``spark``
fixture uses the session the setup cell started. Each run gets a fresh ``--basetemp``,
because Windows cannot delete a folder whose files the JVM still holds.
"""

from __future__ import annotations

import shutil
from datetime import UTC, datetime
from pathlib import Path

from practice._kit.session import repo_root
from ridequeues.config import Settings
from ridequeues.lakehouse import guards

# SQL settings that change plans: a notebook experiment must not leave them changed.
PLAN_SETTINGS = (
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.ansi.enabled",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.sql.session.timeZone",
)
KEEP_RUNS = 3


def grade(step: str, *, exam: bool = False, answer_key: bool = False) -> int:
    """Grade a step ("2a") or a whole exercise ("2"); return pytest's exit code (0 passed)."""
    import pytest
    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError("Run the notebook's setup cell first: grade() uses its session")
    fresh = spark.newSession()  # the factory's SQL settings, untouched by notebook cells
    changed = [k for k in PLAN_SETTINGS if spark.conf.get(k, None) != fresh.conf.get(k, None)]
    if changed:
        raise RuntimeError(
            f"A notebook cell changed {', '.join(changed)}, which changes the plans the grader "
            "checks: restart the kernel, and experiment on spark.newSession() instead"
        )
    root = repo_root()
    if guards.tested_build_running(Settings(_env_file=None, data_dir=root / "data" / "practice")):
        raise RuntimeError("The live service's tested dbt build is running: grade again later")
    runs = root / ".test-tmp" / "grade"
    _prune(runs)
    runs.mkdir(parents=True, exist_ok=True)
    basetemp = runs / datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    args = [
        str(_target(root, step)),
        "-q",
        "--tb=short",
        "-rs",
        "-p",
        "no:cacheprovider",
        "--capture=sys",
        f"--basetemp={basetemp}",
    ]
    if not exam:
        args += ["-m", "not exam"]
    if answer_key:
        args.append("--answer-key")
    return int(pytest.main(args))


def _target(root: Path, step: str) -> Path:
    if not step or not step[0].isdigit():
        raise ValueError(f"Name a step such as '1a', or an exercise such as '3', not {step!r}")
    exercise = next((root / "practice").glob(f"ex{step[0]}_*"), None)
    if exercise is None:
        raise ValueError(f"No exercise {step[0]} under practice/")
    if len(step) == 1:
        return exercise
    grader = next(exercise.glob(f"test_{step}_*.py"), None)
    if grader is None:
        raise ValueError(f"No grader for step {step!r} in {exercise.name}")
    return grader


def _prune(runs: Path) -> None:
    """Keep the newest few grading folders; a folder still in use stays (errors ignored)."""
    if not runs.is_dir():
        return
    for old in sorted(path for path in runs.iterdir() if path.is_dir())[:-KEEP_RUNS]:
        shutil.rmtree(old, ignore_errors=True)
