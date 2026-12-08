from __future__ import annotations

import json
import logging
import signal
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from ridequeues import cli, service
from ridequeues.build_pause import BuildPause, BuildsPaused, set_pause
from ridequeues.config import Settings
from ridequeues.ingestion.collector import CollectionCycle, ParkResult


@pytest.fixture(autouse=True)
def isolated_configuration(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    for name in (
        "RQ_DATA_DIR",
        "RQ_IS_DEMO",
        "RQ_CONTACT_EMAIL",
        "RQ_ENABLE_COLLECTOR",
        "RQ_SEPARATE_MODEL_WORKER",
        "RQ_ENABLE_ENRICHMENT",
        "RQ_ENABLE_BACKUPS",
        "RQ_API_ENABLED",
        "RQ_API_PORT",
        "RQ_POLL_INTERVAL_SECONDS",
        "PORT",
        "RQ_BACKUP_DIR",
        "RQ_BACKUP_AZURE_ACCOUNT_URL",
        "RQ_BACKUP_AZURE_TENANT_ID",
        "RQ_BACKUP_AZURE_CLIENT_ID",
        "RQ_BACKUP_AZURE_CLIENT_CERTIFICATE_PATH",
    ):
        monkeypatch.delenv(name, raising=False)


def cycle(successes: int, failures: int, audit_failure: bool = False) -> CollectionCycle:
    return CollectionCycle(
        "test-cycle",
        [
            ParkResult(
                cycle_id="test-cycle",
                park_id=index + 1,
                observed_at=datetime.now(UTC),
                http_status=200 if index < successes else 503,
                ride_count=10 if index < successes or audit_failure else 0,
                duration_ms=1.0,
                error=None if index < successes else "test failure",
                snapshot_path="raw/snapshot.parquet"
                if index < successes or audit_failure
                else None,
            )
            for index in range(successes + failures)
        ],
    )


def test_cli_init_and_absent_status_are_graceful(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    directory = tmp_path / "new-dataset"
    assert cli.main(["--data-dir", str(directory), "init"]) == 0
    capsys.readouterr()
    assert len(list((directory / "raw").glob("*/_schema.parquet"))) == 3
    assert cli.main(["--data-dir", str(directory), "status"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["exists"] is False and status["is_demo"] is False
    assert Path(status["data_dir"]) == directory


@pytest.mark.parametrize("successful,failed,expected", [(2, 0, 0), (1, 1, 0), (0, 2, 1)])
def test_cli_collect_exit_status_and_counts(
    successful: int,
    failed: int,
    expected: int,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(
        "ridequeues.ingestion.collector.collect_cycle", lambda _: cycle(successful, failed)
    )
    assert cli.main(["collect"]) == expected
    report = json.loads(capsys.readouterr().out)
    assert report["successes"] == successful and report["failures"] == failed
    assert report["snapshots_written"] == successful


def test_cli_reports_raw_retained_when_audit_failed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr("ridequeues.ingestion.collector.collect_cycle", lambda _: cycle(0, 2, True))
    assert cli.main(["collect"]) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["successes"] == 0 and report["snapshots_written"] == 2
    assert report["ride_count"] == 20


@pytest.mark.parametrize("configured_through", ["argument", "environment", "dotenv"])
def test_cli_infers_demo_marker_from_effective_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, configured_through: str
) -> None:
    directory = tmp_path / "sample"
    directory.mkdir()
    (directory / "demo.json").write_text('{"is_demo": true}', encoding="utf-8")
    arguments = ["status"]
    if configured_through == "argument":
        arguments = ["--data-dir", str(directory), "status"]
    elif configured_through == "environment":
        monkeypatch.setenv("RQ_DATA_DIR", str(directory))
    else:
        (tmp_path / ".env").write_text(f"RQ_DATA_DIR={directory.as_posix()}\n", encoding="utf-8")
    configured = cli._settings(cli._parser().parse_args(arguments))
    assert configured.is_demo and configured.data_dir == directory
    assert cli.main([*arguments[:-1], "collect"]) == 1


def test_demo_command_defaults_to_separate_directory() -> None:
    configured = cli._settings(cli._parser().parse_args(["demo", "--no-build"]))
    assert configured.is_demo and configured.data_dir == Path("data/demo")


@pytest.mark.parametrize(
    "command,expected_test", [(["build"], False), (["build", "--test"], True), (["test"], True)]
)
def test_cli_dispatches_quality_gate(
    monkeypatch: pytest.MonkeyPatch, command: list[str], expected_test: bool
) -> None:
    calls: list[bool] = []

    def build(settings: Settings, *, run_tests: bool = False) -> Path:
        calls.append(run_tests)
        return Path("published.duckdb")

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", build)
    assert cli.main(command) == 0
    assert calls == [expected_test]


class FakeEvent:
    def __init__(self, on_wait: Any = None) -> None:
        self.stopped = False
        self.on_wait = on_wait

    def is_set(self) -> bool:
        return self.stopped

    def set(self) -> None:
        self.stopped = True

    def wait(self, timeout: float) -> bool:
        if self.on_wait:
            self.on_wait()
        return self.stopped


class FakeChild:
    def __init__(self, returncode: int | None = None, stubborn: bool = False) -> None:
        self.returncode = returncode
        self.stubborn = stubborn
        self.terminated = False
        self.killed = False
        self.waited = False
        self.pid = 12345

    def poll(self) -> int | None:
        return self.returncode

    def terminate(self) -> None:
        self.terminated = True
        if not self.stubborn:
            self.returncode = 0

    def wait(self, timeout: float | None = None) -> int:
        self.waited = True
        if self.stubborn and not self.killed:
            raise subprocess.TimeoutExpired("fake child", timeout or 0)
        return self.returncode or 0

    def kill(self) -> None:
        self.killed = True
        self.returncode = -9


@pytest.fixture
def hosting(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    monkeypatch.setenv("RQ_DATA_DIR", str(tmp_path / "host"))
    monkeypatch.setenv("RQ_IS_DEMO", "false")
    monkeypatch.setenv("RQ_CONTACT_EMAIL", "maintainer@ridequeues.dev")
    monkeypatch.setenv("RQ_ENABLE_COLLECTOR", "true")
    monkeypatch.setenv("RQ_SEPARATE_MODEL_WORKER", "false")
    published = tmp_path / "published.duckdb"
    published.touch()
    calls: dict[str, Any] = {"bootstrap": [], "handlers": {}}
    # Mock children have no real process groups, including on Linux CI.
    monkeypatch.setattr(service, "PROCESS_GROUPS", False)
    monkeypatch.setattr(service, "WINDOWS_JOBS", False)
    monkeypatch.setattr(
        "ridequeues.ingestion.storage.initialize_raw", lambda _: calls["bootstrap"].append("init")
    )
    monkeypatch.setattr(
        "ridequeues.demo.generate_demo", lambda _: calls["bootstrap"].append("demo")
    )
    monkeypatch.setattr(
        "ridequeues.warehouse.build_warehouse",
        lambda _, **kwargs: calls["bootstrap"].append("build"),
    )
    monkeypatch.setattr("ridequeues.warehouse.published_database", lambda _: published)

    def set_handler(signum: int, handler: Any) -> Any:
        previous = calls["handlers"].get(signum, signal.SIG_DFL)
        calls["handlers"][signum] = handler
        return previous

    monkeypatch.setattr(service.signal, "signal", set_handler)
    return calls


def test_service_invalid_contact_fails_before_bootstrap_or_spawn(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RQ_CONTACT_EMAIL", "")
    monkeypatch.setattr(service.subprocess, "Popen", lambda *a, **k: pytest.fail("spawned a child"))
    with pytest.raises(ValueError, match="CONTACT_EMAIL"):
        service.main()
    assert hosting["bootstrap"] == []


@pytest.mark.parametrize("port", ["0", "65536", "invalid"])
def test_service_invalid_port_fails_before_bootstrap_or_spawn(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch, port: str
) -> None:
    monkeypatch.setenv("PORT", port)
    monkeypatch.setattr(service.subprocess, "Popen", lambda *a, **k: pytest.fail("spawned a child"))
    with pytest.raises(ValueError):
        service.main()
    assert hosting["bootstrap"] == []


def test_service_second_spawn_failure_cleans_first_child_and_signals(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    first = FakeChild()
    commands: list[list[str]] = []

    def spawn(command: list[str], **kwargs: Any) -> FakeChild:
        commands.append(command)
        if len(commands) == 2:
            raise OSError("collector could not spawn")
        return first

    monkeypatch.setattr(service.subprocess, "Popen", spawn)
    with pytest.raises(OSError, match="could not spawn"):
        service.main()
    assert first.terminated and first.waited
    assert all(handler == signal.SIG_DFL for handler in hosting["handlers"].values())


def test_service_child_failure_stops_sibling(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    children = [FakeChild(), FakeChild(returncode=7)]
    remaining = iter(children)
    monkeypatch.setattr(service.subprocess, "Popen", lambda _, **kwargs: next(remaining))
    monkeypatch.setattr(service.threading, "Event", FakeEvent)
    assert service.main() == 7
    assert children[0].terminated and all(child.waited for child in children)


def test_service_signal_shutdown_kills_unresponsive_child(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    children = [FakeChild(stubborn=True), FakeChild()]
    remaining = iter(children)
    event = FakeEvent(lambda: hosting["handlers"][signal.SIGTERM](signal.SIGTERM, None))
    monkeypatch.setattr(service.subprocess, "Popen", lambda _, **kwargs: next(remaining))
    monkeypatch.setattr(service.threading, "Event", lambda: event)
    assert service.main() == 0
    assert all(child.terminated and child.waited for child in children)
    assert children[0].killed
    assert all(handler == signal.SIG_DFL for handler in hosting["handlers"].values())


def test_service_honors_dotenv_mode_and_directory(
    hosting: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("RQ_DATA_DIR")
    monkeypatch.delenv("RQ_IS_DEMO")
    (tmp_path / ".env").write_text(
        "RQ_IS_DEMO=true\nRQ_DATA_DIR=sample-from-dotenv\n", encoding="utf-8"
    )
    commands: list[list[str]] = []
    event = FakeEvent(lambda: hosting["handlers"][signal.SIGTERM](signal.SIGTERM, None))
    monkeypatch.setattr(
        service.subprocess,
        "Popen",
        lambda command, **kwargs: commands.append(command) or FakeChild(),
    )
    monkeypatch.setattr(service.threading, "Event", lambda: event)
    assert service.main() == 0
    assert hosting["bootstrap"] == ["demo"] and len(commands) == 1
    assert Settings().data_dir == Path("sample-from-dotenv")
    assert Settings().is_demo


def test_watch_publishes_failure_health_and_restores_signal_handlers(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    event = FakeEvent(lambda: hosting["handlers"][signal.SIGTERM](signal.SIGTERM, None))
    monkeypatch.setattr(cli.threading, "Event", lambda: event)
    monkeypatch.setattr("ridequeues.ingestion.collector.collect_cycle", lambda _: cycle(0, 2))
    cli.watch(Settings())
    assert hosting["bootstrap"] == ["build"]
    assert all(handler == signal.SIG_DFL for handler in hosting["handlers"].values())


def test_watch_defers_its_build_while_builds_are_paused(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)
    moment = datetime.now(UTC)
    pause = BuildPause("p", "restart", "pause-builds", moment, moment + timedelta(minutes=15))

    def build(settings: Settings, **kwargs: Any) -> Path:
        assert kwargs == {"honor_pause": True}
        raise BuildsPaused(pause)

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", build)
    event = FakeEvent(lambda: hosting["handlers"][signal.SIGTERM](signal.SIGTERM, None))
    monkeypatch.setattr(cli.threading, "Event", lambda: event)
    monkeypatch.setattr("ridequeues.ingestion.collector.collect_cycle", lambda _: cycle(0, 2))
    cli.watch(Settings())
    messages = [record.getMessage() for record in caplog.records]
    assert any("build_deferred" in message and "paused" in message for message in messages)
    assert not any("cycle_failed" in message for message in messages)


def test_a_manual_build_warns_while_builds_are_paused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    data = tmp_path / "data"
    set_pause(
        Settings(_env_file=None, data_dir=data),
        minutes=15,
        reason="service restart",
        created_by="pause-builds",
    )
    calls: list[dict[str, Any]] = []

    def build(settings: Settings, **kwargs: Any) -> Path:
        calls.append(kwargs)
        return Path("published.duckdb")

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", build)
    assert cli.main(["--data-dir", str(data), "build"]) == 0
    assert calls == [{"run_tests": False}]
    assert any(
        record.levelno == logging.WARNING and "started by hand" in record.getMessage()
        for record in caplog.records
    )


def test_watch_rejects_demo_and_fast_interval() -> None:
    with pytest.raises(ValueError, match="300"):
        cli.watch(Settings(), interval=299)
    with pytest.raises(ValueError, match="live dataset"):
        cli.watch(Settings(is_demo=True))


def test_posix_shutdown_terminates_worker_process_group(monkeypatch: pytest.MonkeyPatch) -> None:
    signals: list[tuple[int, int]] = []
    child = FakeChild()
    monkeypatch.setattr(service, "PROCESS_GROUPS", True)
    monkeypatch.setattr(
        service.os, "killpg", lambda pid, signum: signals.append((pid, signum)), raising=False
    )
    # Windows has no SIGKILL constant; emulate the POSIX branch without processes.
    monkeypatch.setattr(service.signal, "SIGKILL", 9, raising=False)
    service._stop_child(child)  # type: ignore[arg-type]
    service._stop_child(child, force=True)  # type: ignore[arg-type]
    assert signals == [(child.pid, signal.SIGTERM), (child.pid, 9)]


def test_posix_shutdown_tolerates_already_exited_group(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(service, "PROCESS_GROUPS", True)

    def absent_group(pid: int, signum: int) -> None:
        raise ProcessLookupError("already exited")

    monkeypatch.setattr(service.os, "killpg", absent_group, raising=False)
    service._stop_child(FakeChild())  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "arguments,expected", [(["watch"], 600), (["watch", "--interval", "900"], 900)]
)
def test_watch_interval_honors_environment_and_explicit_override(
    monkeypatch: pytest.MonkeyPatch, arguments: list[str], expected: int
) -> None:
    requested: list[int | None] = []
    monkeypatch.setenv("RQ_POLL_INTERVAL_SECONDS", "600")
    monkeypatch.setattr(cli, "watch", lambda settings, interval=None: requested.append(interval))
    assert cli.main(arguments) == 0
    assert requested == [expected]


def test_service_honors_collector_enable_flag_from_dotenv(
    hosting: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("RQ_ENABLE_COLLECTOR")
    (tmp_path / ".env").write_text("RQ_ENABLE_COLLECTOR=true\n", encoding="utf-8")
    commands: list[list[str]] = []
    event = FakeEvent(lambda: hosting["handlers"][signal.SIGTERM](signal.SIGTERM, None))
    monkeypatch.setattr(
        service.subprocess,
        "Popen",
        lambda command, **kwargs: commands.append(command) or FakeChild(),
    )
    monkeypatch.setattr(service.threading, "Event", lambda: event)
    assert service.main() == 0
    assert len(commands) == 2 and "watch" in commands[1]


def test_service_runs_independent_jobs_and_stops_all_on_failure(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    for variable in (
        "RQ_SEPARATE_MODEL_WORKER",
        "RQ_ENABLE_ENRICHMENT",
        "RQ_ENABLE_BACKUPS",
        "RQ_API_ENABLED",
    ):
        monkeypatch.setenv(variable, "true")
    commands: list[list[str]] = []
    children: list[FakeChild] = []

    def spawn(command: list[str], **kwargs: Any) -> FakeChild:
        commands.append(command)
        child = FakeChild(returncode=9 if command[-1] == "api" else None)
        children.append(child)
        return child

    monkeypatch.setattr(service.subprocess, "Popen", spawn)
    monkeypatch.setattr(service.threading, "Event", FakeEvent)
    assert service.main() == 9
    assert len(commands) == 6
    assert commands[1][-2:] == ["watch", "--raw-only"]
    assert [command[-1] for command in commands[2:]] == [
        "model-watch",
        "enrichment-watch",
        "backup-watch",
        "api",
    ]
    assert all(child.terminated for child in children[:-1])
    assert all(child.waited for child in children)


def test_service_rejects_shared_web_and_api_port_before_spawn(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RQ_API_ENABLED", "true")
    monkeypatch.setenv("RQ_API_PORT", "8501")
    with pytest.raises(ValueError, match="ports must be different"):
        service.main()
    assert hosting["bootstrap"] == []


def test_raw_only_watch_preserves_collection_without_building(
    hosting: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    event = FakeEvent(lambda: hosting["handlers"][signal.SIGTERM](signal.SIGTERM, None))
    monkeypatch.setattr(cli.threading, "Event", lambda: event)
    monkeypatch.setattr("ridequeues.ingestion.collector.collect_cycle", lambda _: cycle(1, 1))
    cli.watch(Settings(), raw_only=True)
    assert hosting["bootstrap"] == []


def test_api_command_rejects_zero_port() -> None:
    assert cli.main(["api", "--port", "0"]) == 1


def test_cli_backup_is_incremental_and_full_is_explicit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    data = tmp_path / "live"
    assert cli.main(["--data-dir", str(data), "init"]) == 0
    capsys.readouterr()
    assert cli.main(["--data-dir", str(data), "backup"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["state_archive"] and report["remote"] is None
    assert cli.main(["--data-dir", str(data), "backup", "--output", str(tmp_path / "x")]) == 1
    assert (
        cli.main(["--data-dir", str(data), "backup", "--full", "--output", str(tmp_path / "full")])
        == 0
    )
    assert list((tmp_path / "full").glob("ridequeues-*.zip"))


def test_cli_remote_backup_commands_require_configured_storage(tmp_path: Path) -> None:
    data = tmp_path / "live"
    assert cli.main(["--data-dir", str(data), "init"]) == 0
    assert cli.main(["--data-dir", str(data), "rebuild-backup-ledger"]) == 1
    assert cli.main(["--data-dir", str(data), "restore-remote", str(tmp_path / "out")]) == 1
    assert cli.main(["--data-dir", str(data), "import-backup-base", str(tmp_path / "a.zip")]) == 1
