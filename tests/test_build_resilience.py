"""Builds that survive status-write failures and clean up after an interrupted build.

Builds here are fast stub builds (no dbt; see support.build_stubs).
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from support import build_stubs, make_link

from ridequeues import atomic_files, warehouse
from ridequeues.build_pause import BuildPause, BuildsPaused, set_pause
from ridequeues.cleanup.interrupted import remove_interrupted_candidate
from ridequeues.cleanup.protections import add_hold
from ridequeues.config import Settings
from ridequeues.warehouse import build_warehouse, published_database, read_build_status

V = "20261003T182855_39e5cb0b"
W = "20261001T020000_aaaaaaaa"
# V with full-width digits ("２０２６１００３..."): ``\d`` matches them, ``[0-9]`` does not.
FULL_WIDTH_V = "".join(chr(ord(digit) + 0xFEE0) for digit in V[:8]) + V[8:]
OWN_FILES = [
    f"builds/{V}.duckdb",
    f"builds/{V}.duckdb.wal",
    f".{V}.canonical.tmp",
    f".{V}.pointer.tmp",
]

# A stub build that hangs, to be killed as a service stop kills a real one: during its model
# stage ("models"), or while it copies its published database for the CLI mirror
# ("publication"), after the database moved into versions/ but before current.json names it.
KILLED_BUILD = """
import sys, time
from pathlib import Path
sys.path.insert(0, sys.argv[2])
from support import build_stubs
from ridequeues import warehouse
from ridequeues.config import Settings

def hang(message):
    print(message, flush=True)
    time.sleep(120)

def slow_dbt(*args, **kwargs):
    hang("building")

real_stage = warehouse._stage_canonical_mirror

def slow_mirror_stage(source, destination):
    if str(destination).endswith(".canonical.tmp"):
        Path(destination).write_bytes(b"x" * 100)  # The first part of the mirror staging.
        hang("publishing")
    return real_stage(source, destination)

stubs = build_stubs(dbt=slow_dbt) if sys.argv[3] == "models" else build_stubs()
for name, stub in stubs.items():
    setattr(warehouse, name, stub)
warehouse._stage_canonical_mirror = slow_mirror_stage
warehouse.build_warehouse(Settings(_env_file=None, data_dir=Path(sys.argv[1]), is_demo=True))
"""
HANGS_WITH = {"models": "building\n", "publication": "publishing\n"}


@pytest.fixture
def stub_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    """Settings for a fresh dataset whose builds skip dbt (see support.build_stubs)."""
    for name, stub in build_stubs().items():
        monkeypatch.setattr(warehouse, name, stub)
    return Settings(_env_file=None, data_dir=tmp_path / "data", is_demo=True)


def warned(caplog: pytest.LogCaptureFixture, *texts: str) -> bool:
    return any(
        record.levelno == logging.WARNING and all(text in record.getMessage() for text in texts)
        for record in caplog.records
    )


def refuse_status_writes(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(settings: Settings, status: dict[str, object]) -> None:
        raise PermissionError(13, "Access is denied")

    monkeypatch.setattr(warehouse, "_write_build_status", refuse)


def test_a_published_build_stays_succeeded_when_its_last_status_write_fails(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    real = warehouse._write_build_status

    def refuse_success(settings: Settings, status: dict[str, object]) -> None:
        if status["status"] == "succeeded":
            raise PermissionError(13, "Access is denied")
        real(settings, status)

    monkeypatch.setattr(warehouse, "_write_build_status", refuse_success)
    published = build_warehouse(stub_build)
    assert published_database(stub_build) == published
    assert read_build_status(stub_build)["status"] != "failed"
    assert warned(caplog, "Could not record the warehouse build status")


def test_status_writes_that_always_fail_never_fail_a_build(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    refuse_status_writes(monkeypatch)
    build_warehouse(stub_build)
    assert list((stub_build.warehouse_dir / "builds").iterdir()) == []
    assert (stub_build.warehouse_dir / "current.json").is_file()


def test_a_failed_build_still_removes_its_candidate_when_status_writes_fail(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    refuse_status_writes(monkeypatch)

    def failing_dbt(*args: object, **kwargs: object) -> None:
        raise RuntimeError("injected dbt failure")

    monkeypatch.setattr(warehouse, "_run_dbt", failing_dbt)
    with pytest.raises(RuntimeError, match="injected"):
        build_warehouse(stub_build)
    assert list((stub_build.warehouse_dir / "builds").iterdir()) == []


def test_the_publication_pointer_replace_is_retried(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_replace = os.replace
    refused: list[Path] = []

    def replace(source: str | Path, destination: str | Path, **kwargs: object) -> None:
        if Path(destination).name == "current.json" and len(refused) < 2:
            refused.append(Path(destination))
            raise PermissionError(13, "Access is denied")
        real_replace(source, destination, **kwargs)

    monkeypatch.setattr(atomic_files.os, "replace", replace)
    monkeypatch.setattr(atomic_files, "FIRST_DELAY_SECONDS", 0.01)
    published = build_warehouse(stub_build)
    pointer = json.loads((stub_build.warehouse_dir / "current.json").read_text(encoding="utf-8"))
    assert len(refused) == 2
    assert pointer["version"] == published.stem
    assert list(stub_build.warehouse_dir.glob(".*.pointer.tmp")) == []


def running(version: object = V) -> dict[str, object]:
    """The status a build writes during its model stage, as a killed build leaves it."""
    return {
        "status": "running",
        "stage": "models",
        "version": version,
        "started_at": "2026-10-03T18:28:55+00:00",
    }


def write_status(settings: Settings, status: dict[str, object] | str) -> None:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    text = status if isinstance(status, str) else json.dumps(status)
    (settings.state_dir / "warehouse_status.json").write_text(text, encoding="utf-8")


def make_file(path: Path, size: int) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)
    return path


def interrupted_build(settings: Settings) -> dict[str, Any]:
    record = read_build_status(settings)["interrupted_build"]
    assert isinstance(record, dict)
    return record


@pytest.fixture
def builds(stub_build: Settings) -> Path:
    """warehouse/builds/, for tests that call remove_interrupted_candidate directly."""
    directory = stub_build.warehouse_dir / "builds"
    directory.mkdir(parents=True)
    return directory


def test_the_next_build_removes_exactly_the_interrupted_candidate(
    stub_build: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    root = stub_build.warehouse_dir
    write_status(stub_build, running())
    for name, size in zip(OWN_FILES, [1000, 10, 1, 1], strict=True):
        make_file(root / name, size)
    report = make_file(root / "reports" / V / "build.log", 3)
    decoys = [
        make_file(root / "builds" / f"{W}.duckdb", 5),
        make_file(root / "builds" / f"{V}.duckdb.tmp" / "spill.bin", 5),
        make_file(root / f".{W}.pointer.tmp", 5),
    ]
    build_warehouse(stub_build)
    assert [name for name in OWN_FILES if os.path.lexists(root / name)] == []
    assert all(path.is_file() for path in [*decoys, report])
    record = interrupted_build(stub_build)
    assert (record["version"], record["stage"]) == (V, "models")
    assert record["removed"] == [
        {"name": name, "bytes": size}
        for name, size in zip(OWN_FILES, [1000, 10, 1, 1], strict=True)
    ]
    assert record["removed_bytes"] == 1012
    assert record["kept"] == []
    assert warned(caplog, V, "interrupted")


def kill_a_build(settings: Settings, during: str) -> dict[str, Any]:
    """Start a stub build in a child process, kill it ``during`` a stage; return its status."""
    command = [
        sys.executable,
        "-c",
        KILLED_BUILD,
        str(settings.data_dir),
        str(Path(__file__).parent),
        during,
    ]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as child:
        try:
            assert child.stdout is not None
            line = child.stdout.readline()
        finally:
            child.kill()
            child.wait()
    assert line == HANGS_WITH[during]
    status = read_build_status(settings)
    assert status["status"] == "running"
    return status


def test_a_killed_build_is_cleaned_up_by_the_next_build(stub_build: Settings) -> None:
    build_warehouse(stub_build)
    status = kill_a_build(stub_build, "models")
    assert status["stage"] == "models"
    killed = status["version"]
    candidate = stub_build.warehouse_dir / "builds" / f"{killed}.duckdb"
    assert candidate.is_file()
    build_warehouse(stub_build)
    assert not candidate.exists()
    assert interrupted_build(stub_build)["version"] == killed


def test_a_build_killed_while_publishing_leaves_no_temporary_file(stub_build: Settings) -> None:
    first = build_warehouse(stub_build)
    killed = kill_a_build(stub_build, "publication")["version"]
    root = stub_build.warehouse_dir
    mirror_copy = root / f".{killed}.canonical.tmp"
    database = root / "versions" / f"{killed}.duckdb"
    # Killed after its database moved into versions/, before current.json named it.
    assert mirror_copy.is_file() and database.is_file()
    assert published_database(stub_build) == first
    build_warehouse(stub_build)
    assert not mirror_copy.exists()
    record = interrupted_build(stub_build)
    assert record["version"] == killed
    assert record["removed"] == [{"name": f".{killed}.canonical.tmp", "bytes": 100}]
    assert record["kept"] == []
    # Its whole database stays in versions/, where normal version pruning removes it.
    assert database.is_file()


@pytest.mark.parametrize(
    "previous",
    [
        {"status": "failed", "version": V},
        {"status": "succeeded", "version": V},
        {"status": "running"},
        {"status": "running", "version": 20261003},
        {"status": "running", "version": "20261003T182855_39E5CB0B"},
        {"status": "running", "version": V + "\n"},
        {"status": "running", "version": "../" + V},
        {"status": "running", "version": FULL_WIDTH_V},
        {},
    ],
    ids=[
        "failed",
        "succeeded",
        "no-version",
        "not-a-string",
        "upper-case",
        "trailing-newline",
        "path",
        "full-width-digits",
        "empty",
    ],
)
def test_only_a_running_status_with_a_strict_version_removes_anything(
    stub_build: Settings, builds: Path, previous: dict[str, object]
) -> None:
    candidate = make_file(builds / f"{V}.duckdb", 10)
    assert remove_interrupted_candidate(stub_build, previous) is None
    assert candidate.is_file()


def test_missing_or_corrupt_status_removes_nothing(stub_build: Settings) -> None:
    candidate = make_file(stub_build.warehouse_dir / "builds" / f"{V}.duckdb", 10)
    build_warehouse(stub_build)
    assert candidate.is_file()
    assert "interrupted_build" not in read_build_status(stub_build)
    write_status(stub_build, "{")
    build_warehouse(stub_build)
    assert candidate.is_file()
    assert "interrupted_build" not in read_build_status(stub_build)


def protect(settings: Settings, protection: str) -> None:
    """Make V a held version, the current publication, or a retained one in versions/."""
    if protection == "held":
        add_hold(settings, V, "keep for diagnosis")
    elif protection == "current":
        pointer = {"version": V, "database": f"{V}.duckdb"}
        (settings.warehouse_dir / "current.json").write_text(json.dumps(pointer), encoding="utf-8")
    else:
        make_file(settings.warehouse_dir / "versions" / f"{V}.duckdb", 10)


@pytest.mark.parametrize("protection", ["held", "current", "retained"])
def test_protected_versions_are_kept(stub_build: Settings, builds: Path, protection: str) -> None:
    candidate = make_file(builds / f"{V}.duckdb", 10)
    protect(stub_build, protection)
    record = remove_interrupted_candidate(stub_build, running())
    assert record is not None
    assert record["removed"] == []
    assert [item["name"] for item in record["kept"]] == [f"builds/{V}.duckdb"]
    assert record["kept"][0]["reason"].startswith("protected:")
    assert candidate.is_file()


@pytest.mark.parametrize(
    ("protection", "removed"), [("retained", True), ("held", False), ("current", False)]
)
def test_only_a_hold_or_the_current_publication_keeps_temporary_files(
    stub_build: Settings, builds: Path, protection: str, removed: bool
) -> None:
    # A build makes its temporary files only after moving its database into versions/, so
    # they never exist without it.
    root = stub_build.warehouse_dir
    database = make_file(root / "versions" / f"{V}.duckdb", 10)
    temporaries = [make_file(root / name, 1) for name in OWN_FILES[2:]]
    protect(stub_build, protection)
    record = remove_interrupted_candidate(stub_build, running())
    assert record is not None
    gone, kept = (OWN_FILES[2:], []) if removed else ([], OWN_FILES[2:])
    assert [item["name"] for item in record["removed"]] == gone
    assert [item["name"] for item in record["kept"]] == kept
    assert all(item["reason"].startswith("protected:") for item in record["kept"])
    assert [path.exists() for path in temporaries] == [not removed] * 2
    assert database.is_file()


def test_links_and_directories_are_never_removed(
    stub_build: Settings, builds: Path, tmp_path: Path
) -> None:
    (builds / f"{V}.duckdb").mkdir()
    record = remove_interrupted_candidate(stub_build, running())
    assert record is not None
    assert [item["name"] for item in record["kept"]] == [f"builds/{V}.duckdb"]
    assert "not a regular file" in record["kept"][0]["reason"]
    assert (builds / f"{V}.duckdb").is_dir()

    (builds / f"{V}.duckdb").rmdir()
    builds.rmdir()
    elsewhere = tmp_path / "elsewhere"
    outside = make_file(elsewhere / f"{V}.duckdb", 10)
    make_link(elsewhere, builds)
    record = remove_interrupted_candidate(stub_build, running())
    assert record is not None
    assert record["removed"] == []
    assert [item["name"] for item in record["kept"]] == [f"builds/{V}.duckdb"]
    assert "link" in record["kept"][0]["reason"]
    assert outside.is_file()


def test_unreadable_protections_keep_every_file(
    stub_build: Settings, builds: Path, caplog: pytest.LogCaptureFixture
) -> None:
    files = [make_file(builds / f"{V}.duckdb", 10), make_file(builds / f"{V}.duckdb.wal", 1)]
    (stub_build.warehouse_dir / "retention-holds.json").write_text(
        json.dumps({"holds": "all"}), encoding="utf-8"
    )
    record = remove_interrupted_candidate(stub_build, running())
    assert record is not None
    assert record["removed"] == []
    assert [item["name"] for item in record["kept"]] == OWN_FILES[:2]
    assert all("protections could not be read" in item["reason"] for item in record["kept"])
    assert all(path.is_file() for path in files)
    assert warned(caplog, V)


def test_a_file_that_cannot_be_removed_is_reported_and_the_build_continues(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_status(stub_build, running())
    builds = stub_build.warehouse_dir / "builds"
    candidate = make_file(builds / f"{V}.duckdb", 10)
    wal = make_file(builds / f"{V}.duckdb.wal", 1)
    real_unlink = os.unlink

    def unlink(path: str | Path, **kwargs: Any) -> None:
        if Path(path).name == f"{V}.duckdb":
            raise PermissionError(13, "Access is denied")
        real_unlink(path, **kwargs)

    monkeypatch.setattr("ridequeues.cleanup.interrupted.os.unlink", unlink)
    published = build_warehouse(stub_build)
    assert published_database(stub_build) == published
    record = interrupted_build(stub_build)
    assert [item["name"] for item in record["kept"]] == [f"builds/{V}.duckdb"]
    assert record["kept"][0]["reason"].startswith("could not remove")
    assert [item["name"] for item in record["removed"]] == [f"builds/{V}.duckdb.wal"]
    assert candidate.is_file()
    assert not wal.exists()


def test_an_error_while_cleaning_up_never_stops_the_build(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    write_status(stub_build, running())
    candidate = make_file(stub_build.warehouse_dir / "builds" / f"{V}.duckdb", 10)

    def broken(settings: Settings, previous: object) -> None:
        raise RuntimeError("injected self-clean failure")

    monkeypatch.setattr(warehouse, "remove_interrupted_candidate", broken)
    published = build_warehouse(stub_build)
    assert published_database(stub_build) == published
    status = read_build_status(stub_build)
    assert status["status"] == "succeeded"
    assert "interrupted_build" not in status
    assert candidate.is_file()  # Left for cleanup-preview.
    assert "Could not clean up after an interrupted build" in caplog.text


def test_a_running_status_with_nothing_left_is_recorded(stub_build: Settings, builds: Path) -> None:
    record = remove_interrupted_candidate(stub_build, running())
    assert record is not None
    assert record["version"] == V
    assert (record["removed"], record["kept"], record["removed_bytes"]) == ([], [], 0)


def pause_builds(settings: Settings) -> BuildPause:
    pause, _ = set_pause(
        settings,
        minutes=15,
        reason="cleanup-apply of manifest 699658b1c2d3",
        created_by="cleanup-apply pid 7",
    )
    return pause


def test_a_paused_automatic_build_touches_nothing(stub_build: Settings, tmp_path: Path) -> None:
    build_warehouse(stub_build)
    root = stub_build.warehouse_dir
    pointer = (root / "current.json").read_bytes()
    status = (stub_build.state_dir / "warehouse_status.json").read_bytes()
    pause = pause_builds(stub_build)
    with pytest.raises(BuildsPaused) as raised:
        build_warehouse(stub_build, honor_pause=True)
    assert raised.value.pause == pause
    assert (root / "current.json").read_bytes() == pointer
    assert (stub_build.state_dir / "warehouse_status.json").read_bytes() == status
    assert list((root / "builds").iterdir()) == []

    fresh = Settings(_env_file=None, data_dir=tmp_path / "fresh", is_demo=True)
    pause_builds(fresh)
    with pytest.raises(BuildsPaused):
        build_warehouse(fresh, honor_pause=True)
    assert not fresh.warehouse_dir.exists()


def test_a_pause_that_begins_while_waiting_for_the_lock_is_honored(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_status(stub_build, running())
    candidate = make_file(stub_build.warehouse_dir / "builds" / f"{V}.duckdb", 1000)
    status = (stub_build.state_dir / "warehouse_status.json").read_bytes()
    moment = datetime.now(UTC)
    pause = BuildPause("p", "restart", "pause-builds", moment, moment + timedelta(minutes=15))
    answers: list[BuildPause | None] = []

    def read_pause(settings: Settings, **kwargs: object) -> BuildPause | None:
        # Not paused when the build first looks; paused by the time it holds the lock.
        answers.append(None if not answers else pause)
        return answers[-1]

    monkeypatch.setattr(warehouse, "read_pause", read_pause)
    with pytest.raises(BuildsPaused):
        build_warehouse(stub_build, honor_pause=True)
    assert answers == [None, pause]
    assert (stub_build.state_dir / "warehouse_status.json").read_bytes() == status
    assert candidate.read_bytes() == b"x" * 1000


def test_a_manual_build_ignores_the_pause(stub_build: Settings) -> None:
    pause_builds(stub_build)
    published = build_warehouse(stub_build)
    assert published_database(stub_build) == published
    assert read_build_status(stub_build)["status"] == "succeeded"


@pytest.mark.parametrize(("minutes", "seconds"), [(None, 3600), (90, 5400)])
def test_each_dbt_command_gets_the_configured_time_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, minutes: int | None, seconds: int
) -> None:
    """dbt seed and dbt run each get RQ_DBT_TIMEOUT_MINUTES, 60 by default.

    The limit was a fixed 30 minutes. A live full-history run took 18 to 26
    minutes in October 2026, and the first build after a day-long stop ran out
    of time at model 29 of 38, so builds stopped publishing.
    """
    limits: list[float | None] = []

    def capture(command: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        limits.append(options.get("timeout"))
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(warehouse.subprocess, "run", capture)
    # The default case must not see a limit set in the shell, as the error message suggests.
    monkeypatch.delenv("RQ_DBT_TIMEOUT_MINUTES", raising=False)
    overrides = {} if minutes is None else {"dbt_timeout_minutes": minutes}
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", **overrides)
    warehouse._run_dbt(tmp_path / "candidate.duckdb", settings, tmp_path / "report", False)
    assert limits == [seconds, seconds]  # seed, then run


def test_a_dbt_command_out_of_time_names_the_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stopped dbt command fails the build with a message that says what to change.

    What dbt printed before it was stopped is kept in the command's log, as for
    any other failure.
    """

    def too_slow(command: list[str], **options: Any) -> subprocess.CompletedProcess[str]:
        raise subprocess.TimeoutExpired(
            command, options["timeout"], output="29 of 38 START sql table model", stderr="!"
        )

    monkeypatch.setattr(warehouse.subprocess, "run", too_slow)
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", dbt_timeout_minutes=45)
    report = tmp_path / "report"
    with pytest.raises(RuntimeError, match=r"dbt seed ran longer than 45 minutes") as caught:
        warehouse._run_dbt(tmp_path / "candidate.duckdb", settings, report, False)
    assert "RQ_DBT_TIMEOUT_MINUTES" in str(caught.value)
    assert str(report / "logs" / "dbt.log") in str(caught.value)
    assert isinstance(caught.value.__cause__, subprocess.TimeoutExpired)
    assert (report / "seed.log").read_text(encoding="utf-8") == "29 of 38 START sql table model!"


def test_the_dbt_time_limit_reads_its_environment_variable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RQ_DBT_TIMEOUT_MINUTES", "75")
    assert Settings(_env_file=None, data_dir=tmp_path).dbt_timeout_minutes == 75
    for refused in (0, 1441):  # at least a minute, at most a day
        with pytest.raises(ValueError, match="dbt_timeout_minutes"):
            Settings(_env_file=None, data_dir=tmp_path, dbt_timeout_minutes=refused)
