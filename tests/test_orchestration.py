from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from dagster import (
    AssetKey,
    DagsterInstance,
    DagsterRunStatus,
    DefaultScheduleStatus,
    Definitions,
    Failure,
    build_asset_context,
    build_schedule_context,
)
from dagster._core.remote_origin import (
    RegisteredCodeLocationOrigin,
    RemoteJobOrigin,
    RemoteRepositoryOrigin,
)
from dagster._core.storage.dagster_run import DagsterRun
from dagster._utils.tags import TagConcurrencyLimitsCounter
from filelock import FileLock, Timeout

from ridequeues.config import Settings
from ridequeues.ingestion.collector import CollectionCycle, ParkResult
from ridequeues.operations import job_status
from ridequeues.orchestration import definitions as orchestration


@pytest.fixture(autouse=True)
def configured(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    settings = Settings(_env_file=None, data_dir=tmp_path / "isolated", is_demo=False)
    monkeypatch.setattr(orchestration, "Settings", lambda: settings)

    def unexpected(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Unexpected real ingestion, model, enrichment, history, or backup operation")

    for name in (
        "collect_cycle",
        "build_warehouse",
        "collect_enrichment",
        "import_daily_history",
        "run_backup",
    ):
        monkeypatch.setattr(orchestration, name, unexpected)
    return settings


def test_definitions_load_and_schedule_only_intended_assets() -> None:
    Definitions.validate_loadable(orchestration.defs)
    expected = {
        "collect_raw": ("*/5 * * * *", "raw_wait_snapshots", "collector"),
        "refresh_warehouse": ("1-59/5 * * * *", "dimensional_warehouse", "warehouse"),
        "daily_dbt_quality": ("15 4 * * *", "validated_warehouse", "warehouse"),
        "hourly_public_context": ("7 * * * *", "public_context_enrichment", "enrichment"),
        "daily_backup": ("45 4 * * *", "verified_backup", "backup"),
    }
    schedules = {schedule.name: schedule for schedule in orchestration.defs.schedules or []}
    assert len(schedules) == len(expected)
    for name, (cron, asset, workload) in expected.items():
        schedule = schedules[f"{name}_schedule"]
        assert schedule.cron_schedule == cron and schedule.execution_timezone == "UTC"
        assert schedule.default_status == DefaultScheduleStatus.RUNNING
        job = orchestration.defs.resolve_job_def(name)
        assert job.asset_layer.executable_asset_keys == {AssetKey(asset)}
        assert job.tags[orchestration.WORKLOAD_TAG] == workload
        assert job.tags["dagster/max_retries"] == "0"


def park_result(park_id: int, error: str | None) -> ParkResult:
    return ParkResult(
        cycle_id="orchestration-test",
        park_id=park_id,
        observed_at=datetime.now(UTC),
        http_status=200 if error is None else 503,
        ride_count=10 if error is None else 0,
        duration_ms=1,
        error=error,
        snapshot_path="raw.parquet" if error is None else None,
    )


def test_partial_collection_materializes_without_retrying_or_modeling(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = CollectionCycle(
        "orchestration-test", [park_result(1, None), park_result(275, "503")], expected_parks=2
    )
    monkeypatch.setattr(orchestration, "collect_cycle", lambda _: result)
    with build_asset_context() as context:
        orchestration.raw_wait_snapshots(context)
        metadata = context.get_output_metadata("result")
    assert metadata and metadata["successful_parks"] == 1
    assert metadata["failed_parks"] == 1 and metadata["snapshots_written"] == 1
    assert metadata["expected_parks"] == 2


def test_all_failed_collection_fails_without_invoking_warehouse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = CollectionCycle("orchestration-test", [park_result(1, "503")])
    monkeypatch.setattr(orchestration, "collect_cycle", lambda _: result)
    with (
        build_asset_context() as context,
        pytest.raises(Failure, match="Every configured park failed"),
    ):
        orchestration.raw_wait_snapshots(context)


def test_collection_respects_standalone_worker_ownership(configured: Settings) -> None:
    configured.state_dir.mkdir(parents=True)
    with (
        FileLock(str(configured.state_dir / "worker-collector.lock"), timeout=0),
        build_asset_context() as context,
        pytest.raises(Timeout),
    ):
        orchestration.raw_wait_snapshots(context)


def test_independent_model_job_publishes_after_collection_job_failure(
    monkeypatch: pytest.MonkeyPatch, configured: Settings
) -> None:
    failed = CollectionCycle("orchestration-test", [park_result(1, "503")])
    monkeypatch.setattr(orchestration, "collect_cycle", lambda _: failed)
    builds: list[bool] = []

    def build(_: Settings, *, run_tests: bool = False) -> Path:
        builds.append(run_tests)
        return Path("outage-health.duckdb")

    monkeypatch.setattr(orchestration, "build_warehouse", build)
    with DagsterInstance.ephemeral() as instance:
        collection = orchestration.defs.resolve_job_def("collect_raw").execute_in_process(
            instance=instance, raise_on_error=False
        )
        refresh = orchestration.defs.resolve_job_def("refresh_warehouse").execute_in_process(
            instance=instance
        )
    assert not collection.success and refresh.success and builds == [False]
    assert job_status(configured, "models")["result"]["database"] == "outage-health.duckdb"


def test_daily_validation_enables_quality_and_refresh_preserves_its_timestamp(
    monkeypatch: pytest.MonkeyPatch, configured: Settings
) -> None:
    requested: list[bool] = []

    def build(_: Settings, *, run_tests: bool = False) -> Path:
        requested.append(run_tests)
        return Path("validated.duckdb")

    monkeypatch.setattr(orchestration, "build_warehouse", build)
    with build_asset_context() as context:
        orchestration.validated_warehouse(context)
    timestamp = job_status(configured, "models")["result"]["quality_checked_at"]
    with build_asset_context() as context:
        orchestration.dimensional_warehouse(context)
    assert requested == [True, False]
    assert job_status(configured, "models")["result"]["quality_checked_at"] == timestamp


def test_models_respect_standalone_worker_lock(configured: Settings) -> None:
    configured.state_dir.mkdir(parents=True)
    with (
        FileLock(str(configured.state_dir / "worker-models.lock"), timeout=0),
        build_asset_context() as context,
        pytest.raises(Timeout),
    ):
        orchestration.dimensional_warehouse(context)


def test_hourly_public_context_executes_both_sources_and_reports_partial_coverage(
    monkeypatch: pytest.MonkeyPatch, configured: Settings
) -> None:
    calls: list[str] = []

    def enrichment(_: Settings, **options: Any) -> dict[str, Any]:
        assert options == {"include_archive": True, "include_schedules": True}
        calls.append("enrichment")
        return {"weather_rows_written": 100, "errors": ["Park geography needs review"]}

    def history(_: Settings, start: Any) -> dict[str, Any]:
        assert start == configured.weather_archive_start
        calls.append("history")
        return {"parks": {"1": {"error": None}, "275": {"error": "provider unavailable"}}}

    monkeypatch.setattr(orchestration, "collect_enrichment", enrichment)
    monkeypatch.setattr(orchestration, "import_daily_history", history)
    result = orchestration.defs.resolve_job_def("hourly_public_context").execute_in_process()
    report = job_status(configured, "enrichment")["result"]
    assert result.success and calls == ["enrichment", "history"]
    assert report["degraded"] and report["historical_summary_failures"] == 1
    assert report["weather_rows_written"] == 100


def test_public_context_attempts_history_after_global_enrichment_exception(
    monkeypatch: pytest.MonkeyPatch, configured: Settings
) -> None:
    def unavailable(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("weather state unavailable")

    monkeypatch.setattr(orchestration, "collect_enrichment", unavailable)
    monkeypatch.setattr(
        orchestration, "import_daily_history", lambda *_: {"parks": {"1": {"error": None}}}
    )
    with build_asset_context() as context:
        orchestration.public_context_enrichment(context)
    report = job_status(configured, "enrichment")["result"]
    assert report["historical_summary_parks"] == 1 and report["degraded"]
    assert "weather state unavailable" in report["errors"][0]


def test_daily_backup_executes_incremental_backup(
    monkeypatch: pytest.MonkeyPatch, configured: Settings
) -> None:
    monkeypatch.setattr(
        orchestration, "run_backup", lambda _: {"archive": "verified.zip", "pending_uploads": 0}
    )
    result = orchestration.defs.resolve_job_def("daily_backup").execute_in_process()
    assert (
        result.success and job_status(configured, "backup")["result"]["archive"] == "verified.zip"
    )


def test_backup_failure_is_persisted_and_fails_asset(
    monkeypatch: pytest.MonkeyPatch, configured: Settings
) -> None:
    def failed(_: Settings) -> dict[str, Any]:
        raise OSError("backup destination unavailable")

    monkeypatch.setattr(orchestration, "run_backup", failed)
    with build_asset_context() as context, pytest.raises(RuntimeError, match="backup job failed"):
        orchestration.verified_backup(context)
    assert job_status(configured, "backup")["status"] == "failed"


def test_deployed_concurrency_serializes_models_but_allows_other_workloads(tmp_path: Path) -> None:
    source = Path(__file__).resolve().parents[1] / "deploy/dagster.yaml"
    configuration = yaml.safe_load(source.read_text(encoding="utf-8"))
    configuration["storage"]["sqlite"]["base_dir"] = str(tmp_path / "storage")
    (tmp_path / "dagster.yaml").write_text(yaml.safe_dump(configuration), encoding="utf-8")
    with DagsterInstance.from_config(str(tmp_path)) as instance:
        assert type(instance.run_coordinator).__name__ == "QueuedRunCoordinator"
    queue = configuration["run_coordinator"]["config"]
    assert queue["max_concurrent_runs"] == 4

    def run(job_name: str) -> DagsterRun:
        return DagsterRun(
            job_name=job_name, tags=dict(orchestration.defs.resolve_job_def(job_name).tags)
        )

    counter = TagConcurrencyLimitsCounter(
        queue["tag_concurrency_limits"], [run("refresh_warehouse")]
    )
    assert counter.is_blocked(run("daily_dbt_quality"))
    assert counter.is_blocked(run("refresh_warehouse"))
    for name in ("collect_raw", "hourly_public_context", "daily_backup"):
        assert not counter.is_blocked(run(name))
        counter.update_counters_with_launched_item(run(name))
        assert counter.is_blocked(run(name))


@pytest.mark.parametrize("status", [DagsterRunStatus.QUEUED, DagsterRunStatus.STARTED])
def test_slow_runs_skip_redundant_ticks_without_blocking_other_jobs(
    status: DagsterRunStatus,
    tmp_path: Path,
) -> None:
    origin = RemoteJobOrigin(
        RemoteRepositoryOrigin(RegisteredCodeLocationOrigin("test"), "__repository__"),
        "collect_raw",
    )
    with DagsterInstance.local_temp(str(tmp_path)) as instance:
        instance.create_run_for_job(
            orchestration.defs.resolve_job_def("collect_raw"),
            status=status,
            remote_job_origin=origin,
        )
        with build_schedule_context(instance=instance) as context:
            assert not orchestration._job_idle(context, job_name="collect_raw")
            assert orchestration._job_idle(context, job_name="refresh_warehouse")
