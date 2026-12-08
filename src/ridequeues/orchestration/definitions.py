"""Independent scheduled workloads sharing immutable evidence and local ownership locks."""

from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial
from threading import Event
from typing import Any

from dagster import (
    AssetExecutionContext,
    AssetSelection,
    DagsterRunStatus,
    DefaultScheduleStatus,
    Definitions,
    Failure,
    MetadataValue,
    RunsFilter,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    asset,
    define_asset_job,
)
from filelock import FileLock

from ridequeues.config import Settings
from ridequeues.enrichment import collect_enrichment
from ridequeues.history import import_daily_history
from ridequeues.incremental_backup import run_backup
from ridequeues.ingestion.collector import collect_cycle
from ridequeues.operations import job_status, run_periodic
from ridequeues.warehouse import build_warehouse

WORKLOAD_TAG = "ridequeues/workload"


def _job_idle(context: ScheduleEvaluationContext, *, job_name: str) -> bool:
    """A slow run coalesces later scheduled ticks instead of building a backlog."""
    return not context.instance.get_runs(
        filters=RunsFilter(
            job_name=job_name,
            statuses=[
                DagsterRunStatus.NOT_STARTED,
                DagsterRunStatus.QUEUED,
                DagsterRunStatus.STARTING,
                DagsterRunStatus.STARTED,
                DagsterRunStatus.CANCELING,
            ],
        ),
        limit=1,
    )


def _run_once(settings: Settings, name: str, operation: Callable[[], Any]) -> dict[str, Any]:
    # Dagster owns termination. Reuse status and ownership without signal changes.
    run_periodic(settings, name, 1, operation, once=True, stop=Event())
    result: dict[str, Any] = job_status(settings, name).get("result", {})
    return result


@asset(group_name="ingestion", description="One immutable raw snapshot and audit record per park.")
def raw_wait_snapshots(context: AssetExecutionContext) -> None:
    settings = Settings()
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    with FileLock(str(settings.state_dir / "worker-collector.lock"), timeout=0):
        result = collect_cycle(settings)
    context.add_output_metadata(
        {
            "successful_parks": result.successes,
            "failed_parks": result.failures,
            "expected_parks": result.expected_parks,
            "ride_rows": result.ride_count,
            "cycle_id": result.cycle_id,
            "snapshots_written": result.snapshots_written,
        }
    )
    if result.all_failed:
        # The independent warehouse schedule publishes outage logs after this
        # asset fails. Collection must never acquire the warehouse writer.
        raise Failure("Every configured park failed; inspect append-only collection_log.")


def _refresh_models(settings: Settings, *, run_tests: bool) -> dict[str, Any]:
    previous = job_status(settings, "models").get("result", {})
    path = build_warehouse(settings, run_tests=run_tests)
    return {
        "database": str(path),
        "quality_checked": run_tests,
        "quality_checked_at": datetime.now(UTC).isoformat()
        if run_tests
        else previous.get("quality_checked_at"),
    }


@asset(
    group_name="warehouse",
    deps=[raw_wait_snapshots, "public_context_enrichment"],
    description="Publish a consistent warehouse independently of collection success.",
)
def dimensional_warehouse(context: AssetExecutionContext) -> None:
    settings = Settings()
    report = _run_once(settings, "models", lambda: _refresh_models(settings, run_tests=False))
    context.add_output_metadata({"database": report["database"]})


@asset(
    group_name="quality",
    deps=[dimensional_warehouse],
    description="Daily dbt build and quality gate, serialized with warehouse refreshes.",
)
def validated_warehouse(context: AssetExecutionContext) -> None:
    settings = Settings()
    report = _run_once(settings, "models", lambda: _refresh_models(settings, run_tests=True))
    context.add_output_metadata({"database": report["database"], "dbt_tests": "passed"})


def _collect_public_context(settings: Settings) -> dict[str, Any]:
    report: dict[str, Any] = {"errors": []}
    # Source outages cannot prevent the independent historical daily-summary import.
    try:
        report.update(collect_enrichment(settings, include_archive=True, include_schedules=True))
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


@asset(
    group_name="enrichment",
    description="Cached weather, holidays, published hours, and external park/day history.",
)
def public_context_enrichment(context: AssetExecutionContext) -> None:
    settings = Settings()
    report = _run_once(settings, "enrichment", lambda: _collect_public_context(settings))
    context.add_output_metadata(
        {"report": MetadataValue.json(report), "degraded": report["degraded"]}
    )
    if report["degraded"]:
        context.log.warning("Public context has unavailable sources; inspect output report.")


@asset(
    group_name="operations",
    deps=[raw_wait_snapshots, public_context_enrichment],
    description="Incremental verified backup: new evidence plus a state snapshot, uploaded "
    "to remote storage when configured.",
)
def verified_backup(context: AssetExecutionContext) -> None:
    settings = Settings()
    report = _run_once(settings, "backup", lambda: run_backup(settings))
    context.add_output_metadata(
        {
            "archive": report["archive"],
            "pending_uploads": report.get("pending_uploads", 0),
            "checksums_verified": True,
        }
    )


collection_job = define_asset_job(
    "collect_raw",
    selection=AssetSelection.assets(raw_wait_snapshots),
    tags={WORKLOAD_TAG: "collector", "dagster/max_retries": "0"},
)
warehouse_job = define_asset_job(
    "refresh_warehouse",
    selection=AssetSelection.assets(dimensional_warehouse),
    tags={WORKLOAD_TAG: "warehouse", "dagster/max_retries": "0"},
)
daily_job = define_asset_job(
    "daily_dbt_quality",
    selection=AssetSelection.assets(validated_warehouse),
    tags={WORKLOAD_TAG: "warehouse", "dagster/max_retries": "0", "dagster/priority": "10"},
)
enrichment_job = define_asset_job(
    "hourly_public_context",
    selection=AssetSelection.assets(public_context_enrichment),
    tags={WORKLOAD_TAG: "enrichment", "dagster/max_retries": "0"},
)
backup_job = define_asset_job(
    "daily_backup",
    selection=AssetSelection.assets(verified_backup),
    tags={WORKLOAD_TAG: "backup", "dagster/max_retries": "0"},
)

defs = Definitions(
    assets=[
        raw_wait_snapshots,
        dimensional_warehouse,
        validated_warehouse,
        public_context_enrichment,
        verified_backup,
    ],
    jobs=[collection_job, warehouse_job, daily_job, enrichment_job, backup_job],
    schedules=[
        ScheduleDefinition(
            job=job,
            cron_schedule=cron,
            execution_timezone="UTC",
            default_status=DefaultScheduleStatus.RUNNING,
            should_execute=partial(_job_idle, job_name=job.name),
        )
        for job, cron in (
            (collection_job, "*/5 * * * *"),
            (warehouse_job, "1-59/5 * * * *"),
            (daily_job, "15 4 * * *"),
            (enrichment_job, "7 * * * *"),
            (backup_job, "45 4 * * *"),
        )
    ],
)
