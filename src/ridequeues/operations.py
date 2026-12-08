"""Independent, single-owner periodic jobs with durable local run status."""

from __future__ import annotations

import json
import logging
import os
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from filelock import FileLock

from ridequeues.atomic_files import write_text_atomic
from ridequeues.config import Settings

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class Deferred:
    """An operation chose not to run this cycle.

    Recorded as status "deferred" with ``result``; last_success_at is left alone so a
    skipped cycle never looks like a fresh success.
    """

    reason: str
    result: dict[str, Any]


def _save(path: Path, record: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(path, json.dumps(record, indent=2, default=str))


def _try_save(path: Path, record: dict[str, Any]) -> None:
    """Save a job record, but never let a failed save stop the job (status is informational)."""
    try:
        _save(path, record)
    except OSError as error:
        LOGGER.warning(
            "Could not save job status to %s (%s); the job continues and the next save tries again",
            path.name,
            error,
        )


def job_status(settings: Settings, name: str) -> dict[str, Any]:
    if name not in {"models", "enrichment", "backup"}:
        raise ValueError("Unknown periodic job")
    path = settings.state_dir / f"job-{name}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _read_record(settings: Settings, name: str) -> dict[str, Any]:
    """The job's saved record, or an empty one when it cannot be read or is not an object."""
    try:
        record = job_status(settings, name)
    except (OSError, ValueError) as error:
        LOGGER.warning(
            "Could not read job status for %s (%s); starting from an empty record", name, error
        )
        return {}
    if not isinstance(record, dict):
        LOGGER.warning(
            "Could not read job status for %s (not a JSON object); starting from an empty record",
            name,
        )
        return {}
    return record


def _due(settings: Settings, name: str, hours: int) -> bool:
    record = job_status(settings, name)
    last = record.get("last_success_at")
    return not last or datetime.now(UTC) - datetime.fromisoformat(last) >= timedelta(hours=hours)


def run_periodic(
    settings: Settings,
    name: str,
    interval_seconds: int,
    operation: Callable[[], Any],
    *,
    once: bool = False,
    stop: threading.Event | None = None,
    initial_delay_seconds: float = 0,
) -> None:
    """Run without overlap and expose running, successful, deferred, and failed jobs to the UI.

    An operation that returns ``Deferred`` is recorded as status "deferred".
    """
    if (
        interval_seconds < 1
        or initial_delay_seconds < 0
        or name not in {"models", "enrichment", "backup"}
    ):
        raise ValueError("Invalid periodic job or interval")
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    stopping = stop or threading.Event()
    previous: dict[signal.Signals, Any] = {}
    if stop is None:

        def shutdown(signum: int, frame: object) -> None:
            stopping.set()

        previous = {
            signum: signal.signal(signum, shutdown) for signum in (signal.SIGTERM, signal.SIGINT)
        }
    try:
        with FileLock(str(settings.state_dir / f"worker-{name}.lock"), timeout=0):
            # Scheduled restarts retain ownership and honor shutdown even while
            # waiting for a previous successful backup's next due time.
            if initial_delay_seconds:
                stopping.wait(initial_delay_seconds)
            # The worker lock makes this process the record's only writer, so the copy in
            # memory is authoritative: after a lost save, the next save writes everything.
            path = settings.state_dir / f"job-{name}.json"
            record = _read_record(settings, name)
            while not stopping.is_set():
                started = time.monotonic()
                record.update(
                    name=name,
                    status="running",
                    pid=os.getpid(),
                    started_at=datetime.now(UTC).isoformat(),
                )
                _try_save(path, record)
                try:
                    result = operation()
                    if isinstance(result, Deferred):
                        record.update(
                            status="deferred",
                            result={**result.result, "deferred": result.reason},
                            error=None,
                        )
                        LOGGER.info("Periodic %s job deferred: %s", name, result.reason)
                    else:
                        record.update(
                            status="succeeded",
                            result=result,
                            error=None,
                            last_success_at=datetime.now(UTC).isoformat(),
                        )
                except Exception as exc:
                    LOGGER.exception("Periodic %s job failed", name)
                    record.update(status="failed", error=str(exc)[-2000:])
                record.update(
                    completed_at=datetime.now(UTC).isoformat(),
                    elapsed_seconds=round(time.monotonic() - started, 3),
                )
                _try_save(path, record)
                if once:
                    if record["status"] == "failed":
                        raise RuntimeError(f"{name} job failed: {record['error']}")
                    break
                stopping.wait(max(1, interval_seconds - (time.monotonic() - started)))
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def model_worker(settings: Settings, *, once: bool = False) -> None:
    from ridequeues.build_pause import BuildsPaused
    from ridequeues.warehouse import build_warehouse

    # The last cycle's result, kept in memory like run_periodic's record: the worker lock
    # makes this process the record's only writer, so after a lost save this is newer than
    # the file. A file read every cycle would bring back a stale quality time.
    last: dict[str, Any] | None = None

    def refresh() -> dict[str, Any] | Deferred:
        nonlocal last
        if last is None:
            # The first cycle runs under the worker lock, so the saved result is current.
            stored = _read_record(settings, "models").get("result")
            last = stored if isinstance(stored, dict) else {}
        outcome = cycle(last)  # A failed build raises, leaving the last result as it was.
        last = outcome.result if isinstance(outcome, Deferred) else outcome
        return outcome

    def cycle(previous: dict[str, Any]) -> dict[str, Any] | Deferred:
        last_quality = previous.get("quality_checked_at")
        due = not last_quality or datetime.now(UTC) - datetime.fromisoformat(
            last_quality
        ) >= timedelta(days=1)
        # Fast publication keeps the board current even if a later quality gate fails.
        try:
            path = build_warehouse(settings, honor_pause=True)
        except BuildsPaused as paused:
            # Carry the last result forward; quality stays due and nothing looks fresh.
            return Deferred(
                str(paused),
                {**previous, "quality_checked": False, "quality_checked_at": last_quality},
            )
        if due:
            # Checked again: a pause that began during the fast build stops this one.
            try:
                path = build_warehouse(settings, run_tests=True, honor_pause=True)
            except BuildsPaused as paused:
                return {
                    "database": str(path),
                    "quality_checked": False,
                    "quality_checked_at": last_quality,
                    "quality_deferred": str(paused),
                }
            last_quality = datetime.now(UTC).isoformat()
        return {"database": str(path), "quality_checked": due, "quality_checked_at": last_quality}

    run_periodic(settings, "models", settings.warehouse_refresh_seconds, refresh, once=once)


def enrichment_worker(settings: Settings, *, once: bool = False) -> None:
    from ridequeues.enrichment import collect_enrichment
    from ridequeues.history import import_daily_history

    def enrich() -> dict[str, Any]:
        report: dict[str, Any] = {"errors": []}
        try:
            report.update(
                collect_enrichment(settings, include_archive=True, include_schedules=True)
            )
        except Exception as exc:
            report["errors"].append(f"Public enrichment: {type(exc).__name__}: {exc}")
        try:
            history = import_daily_history(settings, settings.weather_archive_start)
            report["historical_summary_parks"] = len(history["parks"])
            report["historical_summary_failures"] = sum(
                bool(row.get("error")) for row in history["parks"].values()
            )
        except Exception as exc:
            report["errors"].append(f"Daily history: {type(exc).__name__}: {exc}")
        report["degraded"] = bool(report["errors"] or report.get("historical_summary_failures"))
        return report

    run_periodic(settings, "enrichment", settings.weather_refresh_minutes * 60, enrich, once=once)


def backup_worker(settings: Settings, *, once: bool = False) -> None:
    from ridequeues.incremental_backup import run_backup

    # Respect the last successful backup after a supervisor restart.
    remaining = 0.0
    if not once and not _due(settings, "backup", settings.backup_interval_hours):
        last = datetime.fromisoformat(job_status(settings, "backup")["last_success_at"])
        remaining = max(
            1, settings.backup_interval_hours * 3600 - (datetime.now(UTC) - last).total_seconds()
        )
    run_periodic(
        settings,
        "backup",
        settings.backup_interval_hours * 3600,
        lambda: run_backup(settings),
        once=once,
        initial_delay_seconds=remaining,
    )
