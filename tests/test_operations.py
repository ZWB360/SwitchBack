from __future__ import annotations

import json
import logging
import threading
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from filelock import FileLock, Timeout

from ridequeues import operations
from ridequeues.build_pause import BuildPause, BuildsPaused, clear_pause, read_pause, set_pause
from ridequeues.config import Settings
from ridequeues.operations import enrichment_worker, job_status, model_worker, run_periodic


def test_periodic_job_records_failure_and_recovers(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)

    def failure() -> None:
        raise RuntimeError("upstream unavailable")

    with pytest.raises(RuntimeError, match="upstream unavailable"):
        run_periodic(settings, "enrichment", 1, failure, once=True, stop=threading.Event())
    failed = job_status(settings, "enrichment")
    assert failed["status"] == "failed" and "last_success_at" not in failed
    run_periodic(settings, "enrichment", 1, lambda: {"rows": 10}, once=True, stop=threading.Event())
    recovered = job_status(settings, "enrichment")
    assert recovered["status"] == "succeeded" and recovered["result"]["rows"] == 10
    assert recovered["error"] is None
    assert datetime.fromisoformat(recovered["last_success_at"]).tzinfo is not None


def test_periodic_worker_refuses_duplicate_owner(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    settings.state_dir.mkdir()
    with FileLock(str(settings.state_dir / "worker-models.lock")), pytest.raises(Timeout):
        run_periodic(
            settings,
            "models",
            1,
            lambda: pytest.fail("duplicate executed"),
            once=True,
            stop=threading.Event(),
        )


def test_quality_runs_once_per_day_without_delaying_normal_refresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    calls: list[tuple[bool, bool]] = []

    def build(_: Settings, *, run_tests: bool = False, honor_pause: bool = False) -> Path:
        calls.append((run_tests, honor_pause))
        return tmp_path / "publication.duckdb"

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", build)
    model_worker(settings, once=True)
    first_quality = job_status(settings, "models")["result"]["quality_checked_at"]
    assert datetime.fromisoformat(first_quality).date() == datetime.now(UTC).date()
    model_worker(settings, once=True)
    assert calls == [(False, True), (True, True), (False, True)]
    assert job_status(settings, "models")["result"]["quality_checked_at"] == first_quality


def test_delayed_worker_holds_ownership_and_can_stop_before_running(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)

    class StopDuringWait(threading.Event):
        def wait(self, timeout: float | None = None) -> bool:
            assert timeout == 3600
            with pytest.raises(Timeout):
                run_periodic(
                    settings, "backup", 60, lambda: None, once=True, stop=threading.Event()
                )
            self.set()
            return True

    run_periodic(
        settings,
        "backup",
        60,
        lambda: pytest.fail("ran before its due time"),
        stop=StopDuringWait(),
        initial_delay_seconds=3600,
    )
    assert job_status(settings, "backup") == {}


@pytest.mark.parametrize("failing_source", ["context", "history"])
def test_enrichment_sources_fail_independently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing_source: str
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    calls: list[str] = []

    def context(*args: object, **kwargs: object) -> dict[str, object]:
        calls.append("context")
        if failing_source == "context":
            raise RuntimeError("context unavailable")
        return {"weather_rows_written": 12, "errors": []}

    def history(*args: object, **kwargs: object) -> dict[str, object]:
        calls.append("history")
        if failing_source == "history":
            raise RuntimeError("history unavailable")
        return {"parks": {"6": {"rows": 30}}}

    monkeypatch.setattr("ridequeues.enrichment.collect_enrichment", context)
    monkeypatch.setattr("ridequeues.history.import_daily_history", history)
    enrichment_worker(settings, once=True)
    report = job_status(settings, "enrichment")["result"]
    assert calls == ["context", "history"] and report["degraded"]
    assert failing_source in report["errors"][0].lower()
    assert report.get("weather_rows_written") == (12 if failing_source == "history" else None)
    assert report.get("historical_summary_parks") == (1 if failing_source == "context" else None)


def refuse_saves(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(path: Path, record: dict[str, object]) -> None:
        raise PermissionError(13, "Access is denied")

    monkeypatch.setattr("ridequeues.operations._save", refuse)


def warned(caplog: pytest.LogCaptureFixture, text: str) -> bool:
    return any(
        record.levelno == logging.WARNING and text in record.getMessage()
        for record in caplog.records
    )


def test_a_status_save_that_keeps_failing_does_not_stop_the_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    refuse_saves(monkeypatch)
    calls: list[int] = []
    run_periodic(
        settings, "enrichment", 1, lambda: calls.append(1), once=True, stop=threading.Event()
    )
    assert calls == [1]
    assert warned(caplog, "Could not save job status")


class NoWait(threading.Event):
    """A stop event whose waits return at once, so a worker runs its cycles back to back."""

    def wait(self, timeout: float | None = None) -> bool:
        return self.is_set()


def test_status_save_failures_do_not_end_a_long_running_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    refuse_saves(monkeypatch)
    stop = NoWait()
    calls: list[int] = []

    def operation() -> None:
        calls.append(1)
        if len(calls) == 2:
            stop.set()

    run_periodic(settings, "enrichment", 1, operation, stop=stop)
    assert calls == [1, 1]


def test_an_unreadable_job_record_does_not_stop_the_worker(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    settings.state_dir.mkdir()
    (settings.state_dir / "job-enrichment.json").write_text("{", encoding="utf-8")
    run_periodic(settings, "enrichment", 1, lambda: {"rows": 1}, once=True, stop=threading.Event())
    assert job_status(settings, "enrichment")["status"] == "succeeded"
    assert warned(caplog, "Could not read job status")


def test_model_worker_defers_while_builds_are_paused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    calls: list[tuple[bool, bool]] = []

    def build(settings: Settings, *, run_tests: bool = False, honor_pause: bool = False) -> Path:
        pause = read_pause(settings)
        if honor_pause and pause is not None:
            raise BuildsPaused(pause)
        calls.append((run_tests, honor_pause))
        return tmp_path / "publication.duckdb"

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", build)
    model_worker(settings, once=True)
    first = job_status(settings, "models")
    first_success = first["last_success_at"]
    first_quality = first["result"]["quality_checked_at"]
    calls.clear()

    set_pause(settings, minutes=15, reason="service restart", created_by="pause-builds")
    model_worker(settings, once=True)
    deferred = job_status(settings, "models")
    assert deferred["status"] == "deferred"
    assert deferred["error"] is None
    assert deferred["last_success_at"] == first_success
    assert deferred["result"]["quality_checked_at"] == first_quality
    assert deferred["result"]["quality_checked"] is False
    assert "paused" in deferred["result"]["deferred"]
    assert calls == []

    clear_pause(settings)
    model_worker(settings, once=True)
    resumed = job_status(settings, "models")
    assert resumed["status"] == "succeeded"
    assert "deferred" not in resumed["result"]
    assert calls == [(False, True)]


def test_a_pause_before_the_quality_build_defers_only_that_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    moment = datetime.now(UTC)
    pause = BuildPause("p", "restart", "pause-builds", moment, moment + timedelta(minutes=15))
    fast = tmp_path / "fast.duckdb"

    def build(settings: Settings, *, run_tests: bool = False, honor_pause: bool = False) -> Path:
        # A pause that began during the fast build stops the tested build that follows.
        assert honor_pause
        if run_tests:
            raise BuildsPaused(pause)
        return fast

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", build)
    model_worker(settings, once=True)
    record = job_status(settings, "models")
    assert record["status"] == "succeeded"
    assert record["last_success_at"]
    assert record["result"]["quality_checked"] is False
    assert record["result"]["quality_checked_at"] is None
    assert "paused" in record["result"]["quality_deferred"]
    assert record["result"]["database"] == str(fast)


Build = Callable[..., Path]


def run_model_cycles(
    settings: Settings, monkeypatch: pytest.MonkeyPatch, cycles: int, build: Build
) -> None:
    """Run the model worker for ``cycles`` back-to-back cycles, with ``build`` as the builder."""
    stop = NoWait()
    fast_builds: list[bool] = []

    def counting_build(
        settings: Settings, *, run_tests: bool = False, honor_pause: bool = False
    ) -> Path:
        if not run_tests:  # Every cycle starts with a fast build.
            fast_builds.append(True)
            if len(fast_builds) == cycles:
                stop.set()  # This cycle finishes, then the worker stops.
        return build(settings, run_tests=run_tests, honor_pause=honor_pause)

    real_run_periodic = operations.run_periodic

    def with_stop(*args: Any, **kwargs: Any) -> None:
        real_run_periodic(*args, **kwargs, stop=stop)

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", counting_build)
    monkeypatch.setattr(operations, "run_periodic", with_stop)
    model_worker(settings)


def overdue_quality_record(settings: Settings) -> str:
    """Save a models record whose last quality check was two days ago; return that time."""
    stale = (datetime.now(UTC) - timedelta(days=2)).isoformat()
    record = {
        "status": "succeeded",
        "result": {"quality_checked": True, "quality_checked_at": stale},
    }
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    (settings.state_dir / "job-models.json").write_text(json.dumps(record), encoding="utf-8")
    return stale


def test_the_model_worker_trusts_its_memory_after_lost_saves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    overdue_quality_record(settings)
    refuse_saves(monkeypatch)  # As when a reader holds the file open at every save.
    calls: list[bool] = []

    def build(settings: Settings, *, run_tests: bool = False, honor_pause: bool = False) -> Path:
        calls.append(run_tests)
        return tmp_path / "publication.duckdb"

    run_model_cycles(settings, monkeypatch, 2, build)
    # The first cycle ran the overdue quality build; the second knows that, although the
    # file still holds the old time.
    assert calls == [False, True, False]


def test_a_deferred_cycle_keeps_the_newer_quality_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    stale = overdue_quality_record(settings)
    real_save = operations._save
    refusing = [True]

    def save(path: Path, record: dict[str, object]) -> None:
        if refusing[0]:
            raise PermissionError(13, "Access is denied")
        real_save(path, record)

    monkeypatch.setattr(operations, "_save", save)
    moment = datetime.now(UTC)
    pause = BuildPause("p", "restart", "pause-builds", moment, moment + timedelta(minutes=15))
    fast_builds: list[bool] = []

    def build(settings: Settings, *, run_tests: bool = False, honor_pause: bool = False) -> Path:
        if not run_tests:
            fast_builds.append(True)
            if len(fast_builds) == 2:
                refusing[0] = False  # The reader has let go by the deferred cycle's save.
                raise BuildsPaused(pause)
        return tmp_path / "publication.duckdb"

    run_model_cycles(settings, monkeypatch, 2, build)
    saved = job_status(settings, "models")
    assert saved["status"] == "deferred"
    quality = saved["result"]["quality_checked_at"]
    assert quality != stale  # The first cycle's quality build, not the file's older time.
    assert datetime.now(UTC) - datetime.fromisoformat(quality) < timedelta(minutes=5)


def test_an_unreadable_model_record_does_not_fail_the_cycle(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    settings.state_dir.mkdir()
    (settings.state_dir / "job-models.json").write_text("{", encoding="utf-8")
    # Saves fail too, so the unreadable file stays in place for the whole cycle.
    refuse_saves(monkeypatch)
    calls: list[tuple[bool, bool]] = []

    def build(settings: Settings, *, run_tests: bool = False, honor_pause: bool = False) -> Path:
        calls.append((run_tests, honor_pause))
        return tmp_path / "publication.duckdb"

    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", build)
    model_worker(settings, once=True)  # Raises if the cycle failed.
    assert calls == [(False, True), (True, True)]  # No readable record, so quality is due.
    assert warned(caplog, "Could not read job status")
