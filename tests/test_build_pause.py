"""The expiring build pause: its marker, lease operations, bounded lock wait and commands."""

from __future__ import annotations

import json
import logging
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from filelock import FileLock

from ridequeues import cli
from ridequeues.build_pause import (
    MAX_PAUSE_MINUTES,
    PAUSE_FILE,
    BuildPause,
    clear_pause,
    read_pause,
    renew_pause,
    set_pause,
    wait_for_lock,
)
from ridequeues.config import Settings

NOW = datetime(2026, 10, 22, 7, 0, tzinfo=UTC)
V = "20261022T060000_39e5cb0b"
HOLDER = (
    "import sys, time\nfrom filelock import FileLock\n"
    "lock = FileLock(sys.argv[1]); lock.acquire(); print('held', flush=True); "
    "time.sleep(float(sys.argv[2]))"
)


@pytest.fixture
def settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    monkeypatch.chdir(tmp_path)  # so the CLI reads no .env
    return Settings(_env_file=None, data_dir=tmp_path / "data")


def marker(settings: Settings) -> Path:
    return settings.state_dir / PAUSE_FILE


def write_marker(settings: Settings, text: str) -> None:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    marker(settings).write_text(text, encoding="utf-8")


def warned(caplog: pytest.LogCaptureFixture, text: str) -> bool:
    return any(r.levelno == logging.WARNING and text in r.getMessage() for r in caplog.records)


@contextmanager
def held(lock_path: Path, seconds: float) -> Iterator[None]:
    """Hold ``lock_path`` from a child process for ``seconds``, as a running build would."""
    with subprocess.Popen(
        [sys.executable, "-c", HOLDER, str(lock_path), str(seconds)],
        stdout=subprocess.PIPE,
        text=True,
    ) as holder:
        try:
            assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
            yield
        finally:
            holder.kill()


def run(settings: Settings, capsys: pytest.CaptureFixture[str], *arguments: str) -> tuple[int, Any]:
    """Run the CLI on ``settings``' dataset and return its exit code and printed JSON."""
    code = cli.main(["--data-dir", str(settings.data_dir), *arguments])
    output = capsys.readouterr().out
    return code, json.loads(output) if output.strip() else None


def test_a_pause_round_trips_and_clears(settings: Settings) -> None:
    pause, replaced = set_pause(
        settings, minutes=30, reason=" restart ", created_by="pause-builds", now=NOW
    )
    assert replaced is None
    assert read_pause(settings, now=NOW) == pause
    assert pause.reason == "restart"
    assert pause.created_by == "pause-builds"
    assert pause.created_at == NOW
    assert pause.expires_at == NOW + timedelta(minutes=30)
    stored = json.loads(marker(settings).read_text(encoding="utf-8"))
    assert set(stored) == {"id", "reason", "created_by", "created_at", "expires_at"}
    assert stored["expires_at"] == "2026-10-22T07:30:00+00:00"
    assert clear_pause(settings) == pause
    assert read_pause(settings, now=NOW) is None
    assert not marker(settings).exists()


def test_expired_corrupt_and_implausible_markers_mean_not_paused(
    settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    pause, _ = set_pause(settings, minutes=30, reason="restart", created_by="test", now=NOW)
    assert read_pause(settings, now=pause.expires_at) is None

    write_marker(settings, "{")
    assert read_pause(settings, now=NOW) is None
    assert warned(caplog, "Ignoring an unreadable build pause marker")

    caplog.clear()
    implausible = {**pause.to_json(), "expires_at": (NOW + timedelta(hours=30)).isoformat()}
    write_marker(settings, json.dumps(implausible))
    assert read_pause(settings, now=NOW) is None
    assert warned(caplog, "Ignoring a build pause marker that claims to last beyond 24 hours")

    caplog.clear()
    anonymous = {key: value for key, value in pause.to_json().items() if key != "id"}
    write_marker(settings, json.dumps(anonymous))
    assert read_pause(settings, now=NOW) is None
    assert warned(caplog, "Ignoring an unreadable build pause marker")

    caplog.clear()
    naive = {**pause.to_json(), "expires_at": "2026-10-22T07:30:00"}
    write_marker(settings, json.dumps(naive))
    assert read_pause(settings, now=NOW) is None
    assert warned(caplog, "Ignoring an unreadable build pause marker")


def test_pause_length_and_reason_are_validated(settings: Settings) -> None:
    for minutes in (0, -5, MAX_PAUSE_MINUTES + 1):
        with pytest.raises(ValueError, match="minutes"):
            set_pause(settings, minutes=minutes, reason="restart", created_by="test", now=NOW)
    with pytest.raises(ValueError, match="reason"):
        set_pause(settings, minutes=30, reason="  ", created_by="test", now=NOW)
    assert not marker(settings).exists()


def test_a_new_pause_replaces_and_returns_the_old_one(settings: Settings) -> None:
    first, _ = set_pause(settings, minutes=30, reason="first", created_by="test", now=NOW)
    second, replaced = set_pause(
        settings, minutes=60, reason="second", created_by="test", now=NOW + timedelta(minutes=1)
    )
    assert replaced == first
    assert second.id != first.id
    assert read_pause(settings, now=NOW + timedelta(minutes=1)) == second


def test_renew_and_clear_by_id_touch_only_their_own_pause(settings: Settings) -> None:
    first, _ = set_pause(settings, minutes=15, reason="cleanup", created_by="test", now=NOW)
    second, _ = set_pause(settings, minutes=60, reason="restart", created_by="owner", now=NOW)

    assert renew_pause(settings, first, minutes=15) is None
    assert read_pause(settings, now=NOW) == second
    assert clear_pause(settings, pause_id=first.id) is None
    assert read_pause(settings, now=NOW) == second

    renewed = renew_pause(settings, second, minutes=20, now=NOW + timedelta(minutes=10))
    assert renewed is not None
    assert renewed.id == second.id
    assert (renewed.reason, renewed.created_by, renewed.created_at) == ("restart", "owner", NOW)
    assert renewed.expires_at == NOW + timedelta(minutes=30)
    assert read_pause(settings, now=NOW) == renewed
    assert clear_pause(settings, pause_id=second.id) == renewed
    assert not marker(settings).exists()


def test_clear_without_an_id_removes_a_corrupt_marker(settings: Settings) -> None:
    write_marker(settings, "{")
    assert clear_pause(settings) is None
    assert not marker(settings).exists()


def test_wait_for_lock_returns_once_the_holder_releases(tmp_path: Path) -> None:
    lock_path = tmp_path / "writer.lock"
    calls: list[float] = []
    lock = FileLock(str(lock_path), timeout=0)
    with held(lock_path, 1.5):
        waited = wait_for_lock(lock, limit_seconds=20, report=calls.append, report_every=0.2)
    try:
        assert waited is not None and 0.5 <= waited <= 20
        assert lock.is_locked
        assert calls
    finally:
        lock.release()


def test_wait_for_lock_gives_up_at_its_limit(tmp_path: Path) -> None:
    lock_path = tmp_path / "writer.lock"
    lock = FileLock(str(lock_path), timeout=0)
    with held(lock_path, 60):
        assert wait_for_lock(lock, limit_seconds=0.5) is None
        assert not lock.is_locked


def test_pause_status_and_resume_commands(
    settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    code, paused = run(settings, capsys, "pause-builds", "--minutes", "30", "--reason", "restart")
    assert code == 0
    assert paused["paused"]["reason"] == "restart"
    assert paused["paused"]["created_by"] == "pause-builds"
    assert paused["replaced"] is None
    assert "build_running" not in paused

    code, status = run(settings, capsys, "status")
    assert code == 0
    assert status["build_pause"]["reason"] == "restart"
    assert status["build_pause"]["id"] == paused["paused"]["id"]
    assert status["build"] is None

    code, resumed = run(settings, capsys, "resume-builds")
    assert code == 0
    assert resumed["resumed"] is True
    assert resumed["removed"]["id"] == paused["paused"]["id"]

    code, status = run(settings, capsys, "status")
    assert status["build_pause"] is None

    code, resumed = run(settings, capsys, "resume-builds")
    assert code == 0
    assert resumed == {"resumed": False, "removed": None}


def test_status_shows_the_recorded_build(
    settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    recorded = {
        "status": "running",
        "stage": "models",
        "version": V,
        "started_at": "2026-10-22T06:00:00+00:00",
    }
    settings.state_dir.mkdir(parents=True)
    (settings.state_dir / "warehouse_status.json").write_text(
        json.dumps({**recorded, "incremental": True}), encoding="utf-8"
    )
    code, status = run(settings, capsys, "status")
    assert code == 0
    assert status["build"] == recorded


def test_pause_builds_wait_returns_at_once_when_no_build_runs(
    settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    settings.warehouse_dir.mkdir(parents=True)
    code, paused = run(
        settings, capsys, "pause-builds", "--minutes", "5", "--reason", "r", "--wait"
    )
    assert code == 0
    assert paused["build_running"] is False
    assert paused["waited_seconds"] < 1


def test_pause_builds_wait_waits_for_a_running_build(
    settings: Settings, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    settings.warehouse_dir.mkdir(parents=True)
    with held(settings.warehouse_dir / "writer.lock", 1.5):
        code, paused = run(
            settings, capsys, "pause-builds", "--minutes", "5", "--reason", "r", "--wait"
        )
    assert code == 0
    assert paused["build_running"] is False
    assert paused["waited_seconds"] >= 0.5
    assert any("A build is running" in record.getMessage() for record in caplog.records)
    assert any("No build is running" in record.getMessage() for record in caplog.records)


def test_pause_builds_wait_exits_1_when_the_pause_ends_first(
    settings: Settings,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings.warehouse_dir.mkdir(parents=True)
    moment = datetime.now(UTC)
    short = BuildPause("p", "r", "test", moment, moment + timedelta(seconds=0.5))
    with held(settings.warehouse_dir / "writer.lock", 60):
        assert cli._wait_for_idle_builds(settings, short) is None
    assert warned(caplog, "still running when the pause ended")

    def gives_up(settings: Settings, pause: BuildPause) -> None:
        time.sleep(0.3)

    monkeypatch.setattr(cli, "_wait_for_idle_builds", gives_up)
    code, paused = run(
        settings, capsys, "pause-builds", "--minutes", "5", "--reason", "r", "--wait"
    )
    assert code == 1
    assert paused["build_running"] is True
    assert paused["waited_seconds"] >= 0.2


def test_pause_builds_rejects_an_invalid_length(
    settings: Settings, capsys: pytest.CaptureFixture[str]
) -> None:
    code, printed = run(settings, capsys, "pause-builds", "--minutes", "0", "--reason", "r")
    assert code == 1
    assert printed is None
    assert not marker(settings).exists()
