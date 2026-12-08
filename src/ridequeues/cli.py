"""Small CLI that connects ingestion, dbt, demo bootstrapping, operations, and the lakehouse."""

from __future__ import annotations

import argparse
import json
import logging
import math
import signal
import sys
import threading
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from filelock import FileLock, Timeout

from ridequeues.config import Settings
from ridequeues.logging_setup import configure_logging

if TYPE_CHECKING:
    from ridequeues.build_pause import BuildPause

# The parts of warehouse_status.json that `status` shows.
BUILD_STATUS_KEYS = ("status", "stage", "version", "started_at", "completed_at")


def _parser() -> argparse.ArgumentParser:
    from ridequeues.lakehouse import cli as lakehouse_cli

    parser = argparse.ArgumentParser(prog="ridequeues", description=__doc__)
    parser.add_argument(
        "--data-dir", type=Path, help="Dataset root (default RQ_DATA_DIR or data/live)"
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("init", help="Initialize empty, typed raw datasets")
    sub.add_parser("collect", help="Collect one live cycle, then exit")
    build = sub.add_parser("build", help="Run dbt and publish an immutable warehouse version")
    build.add_argument("--test", action="store_true", help="Gate publication on dbt tests")
    sub.add_parser("test", help="Build and run the dbt quality suite")
    demo = sub.add_parser(
        "demo", help="Create explicitly synthetic history and build its dashboard database"
    )
    demo.add_argument("--days", type=int, default=28)
    demo.add_argument("--seed", type=int, default=42)
    demo.add_argument("--no-build", action="store_true")
    watch = sub.add_parser(
        "watch", help="Collect and model repeatedly (lightweight hosting alternative to Dagster)"
    )
    watch.add_argument(
        "--interval",
        type=int,
        default=None,
        help="Polling seconds (default RQ_POLL_INTERVAL_SECONDS, minimum 300)",
    )
    watch.add_argument(
        "--raw-only", action="store_true", help="Collect without rebuilding the warehouse"
    )
    history = sub.add_parser("history", help="Import published external daily park summaries")
    history.add_argument("--since", type=date.fromisoformat)
    sub.add_parser("compact", help="Compact raw files into indexed analytical batches")
    lakehouse_cli.add_parser(sub)
    enrich = sub.add_parser("enrich", help="Collect weather, holidays, and published schedules")
    enrich.add_argument("--no-archive", action="store_true")
    for name, help_text in (
        ("model-watch", "Refresh the warehouse independently of collection"),
        ("enrichment-watch", "Refresh cached enrichment and external daily history"),
        ("backup-watch", "Create periodic checksummed backups"),
    ):
        job = sub.add_parser(name, help=help_text)
        job.add_argument("--once", action="store_true")
    backup = sub.add_parser("backup", help="Archive new evidence and a state snapshot")
    backup.add_argument("--full", action="store_true", help="Write one self-contained archive")
    backup.add_argument("--output", type=Path, help="Directory for --full archives")
    base = sub.add_parser(
        "import-backup-base", help="Upload a full archive as the remote backup chain's base"
    )
    base.add_argument("archive", type=Path)
    sub.add_parser(
        "rebuild-backup-ledger", help="Recreate the local backup ledger from remote manifests"
    )
    remote_restore = sub.add_parser(
        "restore-remote", help="Restore the remote backup chain into a new empty dataset"
    )
    remote_restore.add_argument("destination", type=Path)
    certificate = sub.add_parser(
        "backup-certificate", help="Create the backup service principal's certificate"
    )
    certificate.add_argument("--directory", type=Path, default=Path.home() / ".ridequeues")
    certificate.add_argument("--days", type=int, default=365)
    certificate.add_argument("--force", action="store_true", help="Replace (rotate) it")
    verify = sub.add_parser("verify-backup", help="Verify every archive member and checksum")
    verify.add_argument("archive", type=Path)
    restore = sub.add_parser("restore", help="Restore a backup into a new empty dataset")
    restore.add_argument("archive", type=Path)
    restore.add_argument("destination", type=Path)
    api = sub.add_parser("api", help="Serve the bounded read-only HTTP API")
    api.add_argument("--host")
    api.add_argument("--port", type=int)
    preview_cleanup = sub.add_parser(
        "cleanup-preview", help="List retention cleanup targets; deletes nothing"
    )
    preview_cleanup.add_argument(
        "--path",
        type=Path,
        action="append",
        default=[],
        help="Nominate a scratch dataset directly under data/ or .test-tmp/ (repeatable)",
    )
    preview_cleanup.add_argument("--repo-root", type=Path, default=Path("."))
    apply_cleanup = sub.add_parser(
        "cleanup-apply", help="Delete an approved preview's targets after revalidation"
    )
    apply_cleanup.add_argument("--manifest", type=Path, required=True)
    apply_cleanup.add_argument(
        "--repo-root", type=Path, default=Path("."), help="The checkout the preview scanned"
    )
    apply_cleanup.add_argument(
        "--confirm", required=True, help="The manifest digest printed by cleanup-preview"
    )
    apply_cleanup.add_argument(
        "--wait-minutes",
        type=float,
        default=90.0,  # cleanup.apply.LOCK_WAIT_SECONDS, not imported here to keep startup fast
        help="How long to wait for a running build before stopping; 0 stops at once",
    )
    hold = sub.add_parser("cleanup-hold", help="Protect a build version from retention cleanup")
    hold.add_argument("version")
    hold.add_argument("--reason", required=True)
    pause = sub.add_parser(
        "pause-builds", help="Pause automatic warehouse builds; the pause expires by itself"
    )
    pause.add_argument("--minutes", type=int, required=True, help="How long, 1 to 1440")
    pause.add_argument("--reason", required=True)
    pause.add_argument("--wait", action="store_true", help="Then wait until no build is running")
    sub.add_parser("resume-builds", help="Remove the build pause now")
    sub.add_parser("status", help="Print dataset and published-warehouse status")
    return parser


def _settings(args: argparse.Namespace) -> Settings:
    overrides: dict[str, object] = {}
    if args.data_dir:
        overrides["data_dir"] = args.data_dir
    elif args.command == "demo":
        overrides["data_dir"] = Path("data/demo")
    if args.command == "demo":
        overrides["is_demo"] = True
    settings = Settings(**overrides)  # type: ignore[arg-type]
    if (settings.data_dir / "demo.json").exists():
        settings = settings.model_copy(update={"is_demo": True})
    return settings


def watch(settings: Settings, interval: int | None = None, *, raw_only: bool = False) -> None:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    with FileLock(str(settings.state_dir / "worker-collector.lock"), timeout=0):
        _watch(settings, interval, raw_only=raw_only)


def _watch(settings: Settings, interval: int | None = None, *, raw_only: bool = False) -> None:
    from ridequeues.build_pause import BuildsPaused
    from ridequeues.ingestion.collector import collect_cycle

    interval = settings.poll_interval_seconds if interval is None else interval
    if interval < 300:
        raise ValueError("Live polling interval must be at least 300 seconds")
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError("Live polling requires a separate live dataset")
    settings.collector_user_agent()
    stop = threading.Event()

    def shutdown(signum: int, frame: object) -> None:
        stop.set()

    previous = {
        signum: signal.signal(signum, shutdown) for signum in (signal.SIGTERM, signal.SIGINT)
    }
    try:
        while not stop.is_set():
            started = time.monotonic()
            try:
                result = collect_cycle(settings)
                logging.info(
                    "cycle_complete successes=%s failures=%s snapshots_written=%s",
                    result.successes,
                    result.failures,
                    result.snapshots_written,
                )
                # Include failure logs in health marts even when all API requests fail.
                if not raw_only:
                    from ridequeues.warehouse import build_warehouse

                    build_warehouse(settings, honor_pause=True)
            except BuildsPaused as paused:
                # Collection already ran; only the build waits for the pause to end.
                logging.info("build_deferred %s", paused)
            except Exception:
                logging.exception("cycle_failed")
            stop.wait(max(1, interval - (time.monotonic() - started)))
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


def _wait_for_idle_builds(settings: Settings, pause: BuildPause) -> float | None:
    """Wait until no build holds writer.lock, for at most as long as ``pause`` lasts.

    Returns the seconds waited, or None when the pause ended while a build still ran. The
    lock, not the status file, says whether a build is running: a killed build's status
    says "running" until the next build, but the system released its lock when it died.
    """
    from ridequeues.build_pause import wait_for_lock
    from ridequeues.warehouse import read_build_status

    if not settings.warehouse_dir.exists():
        return 0.0
    lock = FileLock(str(settings.warehouse_dir.resolve() / "writer.lock"), timeout=0)
    try:
        lock.acquire()
    except Timeout:
        pass
    else:
        lock.release()
        return 0.0
    recorded = read_build_status(settings)
    logging.info(
        "A build is running (%s); builds are paused, so no new one will start. "
        "Waiting until it finishes or the pause ends at %s UTC",
        f"version {recorded.get('version', 'unknown')}, stage {recorded.get('stage', 'unknown')}"
        f", started {recorded.get('started_at', 'unknown')}",
        f"{pause.expires_at:%Y-%m-%d %H:%M}",
    )
    waited = wait_for_lock(
        lock,
        limit_seconds=(pause.expires_at - datetime.now(UTC)).total_seconds(),
        report=lambda seconds: logging.info(
            "Still waiting for the running build: %d minutes", seconds // 60
        ),
    )
    if waited is None:
        logging.warning(
            "The build was still running when the pause ended; run pause-builds again, "
            "or accept the interruption (the next build removes its leftovers)"
        )
    else:
        lock.release()
        logging.info("No build is running; you can stop the service now")
    return waited


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    configure_logging()
    try:
        settings = _settings(args)
        if args.command == "init":
            from ridequeues.ingestion.storage import initialize_raw

            initialize_raw(settings)
            print(settings.raw_dir.resolve())
        elif args.command == "collect":
            from ridequeues.ingestion.collector import collect_cycle

            result = collect_cycle(settings)
            print(
                json.dumps(
                    {
                        "cycle_id": result.cycle_id,
                        "successes": result.successes,
                        "failures": result.failures,
                        "ride_count": result.ride_count,
                        "snapshots_written": result.snapshots_written,
                        "catalogue_error": result.catalogue_error,
                    }
                )
            )
            return int(result.all_failed)
        elif args.command in {"build", "test"}:
            from ridequeues.build_pause import read_pause
            from ridequeues.warehouse import build_warehouse

            active_pause = read_pause(settings)
            if active_pause is not None:
                logging.warning(
                    "Automatic builds are %s. This build was started by hand and runs anyway.",
                    active_pause.describe(),
                )
            print(build_warehouse(settings, run_tests=args.command == "test" or args.test))
        elif args.command == "demo":
            from ridequeues.demo import generate_demo
            from ridequeues.warehouse import build_warehouse

            print(json.dumps(generate_demo(settings, days=args.days, seed=args.seed), indent=2))
            if not args.no_build:
                print(build_warehouse(settings))
        elif args.command == "watch":
            interval = settings.poll_interval_seconds if args.interval is None else args.interval
            if args.raw_only:
                watch(settings, interval, raw_only=True)
            else:
                watch(settings, interval)
        elif args.command == "lakehouse":
            from ridequeues.lakehouse import cli as lakehouse_cli

            return lakehouse_cli.run(args, settings)
        elif args.command == "history":
            from ridequeues.history import import_daily_history

            history_result = import_daily_history(settings, args.since)
            print(json.dumps(history_result, indent=2))
            return int(all(row.get("error") for row in history_result["parks"].values()))
        elif args.command == "compact":
            from ridequeues.compaction import compact_raw

            print(json.dumps(compact_raw(settings), indent=2, default=str))
        elif args.command == "enrich":
            from ridequeues.enrichment import collect_enrichment

            print(
                json.dumps(
                    collect_enrichment(
                        settings, include_archive=not args.no_archive, include_schedules=True
                    ),
                    indent=2,
                    default=str,
                )
            )
        elif args.command in {"model-watch", "enrichment-watch", "backup-watch"}:
            from ridequeues.operations import backup_worker, enrichment_worker, model_worker

            jobs = {
                "model-watch": model_worker,
                "enrichment-watch": enrichment_worker,
                "backup-watch": backup_worker,
            }
            jobs[args.command](settings, once=args.once)
        elif args.command == "backup":
            if args.full:
                from ridequeues.backup import create_backup

                print(create_backup(settings, args.output))
            else:
                if args.output:
                    raise ValueError(
                        "--output applies only to --full; set RQ_BACKUP_DIR for incremental backups"
                    )
                from ridequeues.incremental_backup import run_backup

                print(json.dumps(run_backup(settings), indent=2))
        elif args.command == "import-backup-base":
            from ridequeues.incremental_backup import import_base

            print(json.dumps(import_base(settings, args.archive), indent=2))
        elif args.command == "rebuild-backup-ledger":
            from ridequeues.incremental_backup import rebuild_ledger

            print(json.dumps(rebuild_ledger(settings), indent=2))
        elif args.command == "restore-remote":
            from ridequeues.incremental_backup import restore_remote

            print(restore_remote(settings, args.destination))
        elif args.command == "backup-certificate":
            from ridequeues.backup_identity import create_backup_certificate

            print(
                json.dumps(
                    create_backup_certificate(args.directory, days=args.days, replace=args.force),
                    indent=2,
                )
            )
        elif args.command == "verify-backup":
            from ridequeues.backup import verify_backup

            backup_manifest = verify_backup(args.archive)
            print(
                json.dumps(
                    {
                        "verified": True,
                        "files": len(backup_manifest["files"]),
                        "created_at": backup_manifest["created_at"],
                    }
                )
            )
        elif args.command == "restore":
            from ridequeues.backup import restore_backup

            print(restore_backup(args.archive, args.destination))
        elif args.command == "api":
            import uvicorn

            from ridequeues.api import create_app

            port = args.port if args.port is not None else settings.api_port
            if not 1 <= port <= 65535:
                raise ValueError("API port must be between 1 and 65535")
            uvicorn.run(create_app(settings), host=args.host or settings.api_host, port=port)
        elif args.command == "cleanup-preview":
            from ridequeues.cleanup.preview import MANIFEST, preview

            preview_result = preview(settings, repo_root=args.repo_root, nominated=args.path)
            print(
                json.dumps(
                    {
                        "directory": str(preview_result.directory),
                        "manifest": str(preview_result.directory / MANIFEST),
                        "digest": preview_result.digest,
                        "targets": preview_result.targets,
                        "bytes": preview_result.size,
                    },
                    indent=2,
                )
            )
        elif args.command == "cleanup-apply":
            # NaN and infinity would make the wait unbounded or fail after claiming result.json.
            if not math.isfinite(args.wait_minutes) or args.wait_minutes < 0:
                raise ValueError("--wait-minutes must be a number of minutes, 0 or more")
            from ridequeues.cleanup.apply import RESULT, apply_manifest

            outcomes = apply_manifest(
                settings,
                args.manifest,
                args.confirm,
                repo_root=args.repo_root,
                lock_wait_seconds=args.wait_minutes * 60,
            )
            counts = {status: 0 for status in ("deleted", "partial", "skipped", "failed")}
            for outcome in outcomes:
                counts[outcome.status] += 1
            deleted = sum(outcome.size for outcome in outcomes if outcome.status == "deleted")
            payload = {
                **counts,
                "deleted_bytes": deleted,
                "result": str(args.manifest.with_name(RESULT)),
                "run": outcomes.status,
                "lock_wait_seconds": round(outcomes.lock_wait_seconds, 1),
            }
            if outcomes.reason is not None:
                payload["reason"] = outcomes.reason
            print(json.dumps(payload, indent=2))
            failed_run = outcomes.status != "complete"
            return 1 if failed_run or counts["failed"] or counts["partial"] else 0
        elif args.command == "cleanup-hold":
            from ridequeues.cleanup.protections import add_hold

            add_hold(settings, args.version, args.reason)
        elif args.command == "pause-builds":
            from ridequeues.build_pause import set_pause

            paused, replaced = set_pause(
                settings, minutes=args.minutes, reason=args.reason, created_by="pause-builds"
            )
            pause_payload: dict[str, object] = {
                "paused": paused.to_json(),
                "replaced": replaced.to_json() if replaced else None,
            }
            waited: float | None = 0.0
            if args.wait:
                wait_started = time.monotonic()
                waited = _wait_for_idle_builds(settings, paused)
                pause_payload["build_running"] = waited is None
                pause_payload["waited_seconds"] = round(
                    time.monotonic() - wait_started if waited is None else waited, 1
                )
            print(json.dumps(pause_payload, indent=2))
            return 1 if waited is None else 0
        elif args.command == "resume-builds":
            from ridequeues.build_pause import clear_pause

            removed = clear_pause(settings)
            print(
                json.dumps(
                    {
                        "resumed": removed is not None,
                        "removed": removed.to_json() if removed else None,
                    },
                    indent=2,
                )
            )
        elif args.command == "status":
            from ridequeues.build_pause import read_pause
            from ridequeues.warehouse import published_database, read_build_status

            try:
                path = published_database(settings)
                exists = True
            except FileNotFoundError:
                path = settings.warehouse_path
                exists = False
            recorded_build = read_build_status(settings)
            build_summary = {
                key: recorded_build[key] for key in BUILD_STATUS_KEYS if key in recorded_build
            }
            active_pause = read_pause(settings)
            print(
                json.dumps(
                    {
                        "data_dir": str(settings.data_dir.resolve()),
                        "is_demo": settings.is_demo,
                        "database": str(path),
                        "exists": exists,
                        "build": build_summary or None,
                        "build_pause": active_pause.to_json() if active_pause else None,
                    },
                    indent=2,
                )
            )
        return 0
    except (ValueError, FileNotFoundError, RuntimeError, Timeout) as exc:
        logging.error("%s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
