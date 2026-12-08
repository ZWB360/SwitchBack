"""Grader plumbing for the PySpark practice track (never edited to make a test pass).

Graders run only when named: ``pytest practice/...`` (pyproject's ``testpaths`` keeps
them out of the default suite). This file adds:

- ``--answer-key``: grade each exercise's ``answer_key.py`` (module 3) instead of your code;
- ``--strict-stubs``: fail, instead of skip, a function not started (strict RED check);
- ``spark``: one 1 GB session per run, or the notebook kernel's own session;
- ``solution``: the module under grading, with "not started" for a stub;
- ``edge`` and ``edge_warehouse``: the edge-case raw files, and their dbt warehouse.
"""

from __future__ import annotations

import functools
import importlib
import importlib.util
import inspect
from collections.abc import Callable, Iterator
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any

import pytest

pytest.register_assert_rewrite("practice._kit.check")

from practice._kit import check  # noqa: E402
from practice._kit.stub import NotStarted  # noqa: E402

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from ridequeues.config import Settings

ROOT = Path(__file__).resolve().parent.parent
SYNC = "uv sync --frozen --extra spark --extra azure --group notebook"
MARKERS = (
    "exam: compares with dbt's warehouse on the edge-case dataset (built once per run)",
    "stream: runs streaming queries or many Delta commits (seconds each on Windows)",
    "stretch: an optional extra rule",
    "kit: tests of the grading kit itself",
)


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("practice", "PySpark practice track")
    group.addoption(
        "--answer-key", action="store_true", help="grade module 3's answer keys, not your code"
    )
    group.addoption(
        "--strict-stubs", action="store_true", help="fail, instead of skip, a function not started"
    )


@pytest.hookimpl(tryfirst=True)
def pytest_configure(config: pytest.Config) -> None:
    for marker in MARKERS:
        config.addinivalue_line("markers", marker)
    if config.option.basetemp is None:  # short paths, on the worktree's drive
        default_basetemp = ROOT / ".test-tmp" / "practice"
        default_basetemp.parent.mkdir(parents=True, exist_ok=True)
        config.option.basetemp = str(default_basetemp)
    check.STRICT = bool(config.getoption("--strict-stubs"))


def pytest_report_header(config: pytest.Config) -> str:
    if config.getoption("--answer-key"):
        return "practice: grading the ANSWER KEY (module 3)"
    if config.getoption("--strict-stubs"):
        return "practice: grading YOUR code; a function not started FAILS"
    return "practice: grading YOUR code; a function not started is skipped"


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Every test in an exercise folder uses ``solution``: none may pass without your code."""
    lazy = [
        item.nodeid
        for item in items
        if _in_exercise(Path(str(item.path)))
        and "solution" not in getattr(item, "fixturenames", ())
    ]
    if lazy:
        raise pytest.UsageError(f"Graders that never use the solution fixture: {', '.join(lazy)}")


def _in_exercise(path: Path) -> bool:
    folder = path.parent
    in_track = folder.parent == ROOT / "practice"
    return in_track and folder.name.startswith(("ex", "capstone")) and path.name.startswith("test_")


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """One session for the run: the notebook kernel's inside one, else a new 1 GB session."""
    if importlib.util.find_spec("pyspark") is None:
        pytest.fail(f"PySpark is missing: run `{SYNC}`", pytrace=False)
    from practice._kit.session import SharedPcBusy, grading_session

    try:
        session, started = grading_session(tmp_path_factory.mktemp("spark"))
    except SharedPcBusy as busy:
        pytest.exit(str(busy), returncode=4)
    yield session
    if started:
        session.stop()


@pytest.fixture(scope="module")
def solution(request: pytest.FixtureRequest) -> Any:
    """The module this grader grades: your exercise module, or with --answer-key its key."""
    folder = Path(str(request.module.__file__)).parent.name
    package = importlib.import_module(f"practice.{folder}")
    if request.config.getoption("--answer-key"):
        return importlib.import_module(f"practice.{folder}.answer_key")
    module = importlib.reload(importlib.import_module(f"practice.{folder}.{package.OWNER_MODULE}"))
    return _NotStartedSkips(module, strict=bool(request.config.getoption("--strict-stubs")))


class _NotStartedSkips:
    """Your module, whose functions report a stub's ``NotStarted`` as "not started" (a skip).

    ``pytest.skip`` raises a BaseException, so not even a ``pytest.raises(Exception)``
    block can turn a stub into a pass. With ``--strict-stubs`` the error goes through.
    """

    def __init__(self, module: ModuleType, *, strict: bool) -> None:
        self._module = module
        self._strict = strict

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._module, name)
        if not inspect.isfunction(value):
            return value
        return self._guarded(name, value)

    def _guarded(self, name: str, function: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(function)
        def call(*args: Any, **kwargs: Any) -> Any:
            try:
                return function(*args, **kwargs)
            except NotStarted as stub:
                if self._strict:
                    raise
                pytest.skip(f"not started: {stub.args[0] if stub.args else name}")

        return call


@pytest.fixture(scope="session")
def edge(tmp_path_factory: pytest.TempPathFactory) -> Settings:
    """The edge-case raw files (parks 601 to 607), written once per run (about 2 s)."""
    from practice._kit.data import edge_case_raw

    return edge_case_raw(tmp_path_factory.mktemp("edge"))


@pytest.fixture(scope="session")
def edge_warehouse(edge: Settings) -> Path:
    """The edge-case dataset's dbt warehouse, built once per run (about 20 s): exams only."""
    from practice._kit.dbt import build_edge_warehouse

    return build_edge_warehouse(edge)
