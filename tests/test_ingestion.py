from __future__ import annotations

import hashlib
import json
import logging
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError

from ridequeues.config import Settings, load_park_ids
from ridequeues.ingestion import (
    COLLECTION_LOG_SCHEMA,
    PARKS_SCHEMA,
    WAIT_TIMES_SCHEMA,
    collect_cycle,
    collector,
    initialize_raw,
    parse_parks,
    parse_wait_times,
    write_wait_times,
)
from ridequeues.ingestion.collector import pace_request, retry_after_seconds
from ridequeues.ingestion.storage import atomic_bytes

FIXTURES = Path(__file__).parent / "fixtures"
OBSERVED = datetime(2026, 9, 9, 4, tzinfo=UTC)


def fixture_json(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    parks_file = tmp_path / "parks.yml"
    parks_file.write_text("parks: [1, 275]\n", encoding="utf-8")
    return Settings(
        _env_file=None,
        data_dir=tmp_path / "live",
        parks_file=parks_file,
        contact_email="maintainer@ridequeues.dev",
        request_delay_seconds=0,
        max_retries=0,
    )


def response_for(request: httpx.Request) -> httpx.Response:
    if request.url.path == "/parks.json":
        return httpx.Response(200, json=fixture_json("parks.json"))
    fixture = (
        "queue_times_mixed.json" if "/1/" in request.url.path else "queue_times_top_level.json"
    )
    return httpx.Response(200, json=fixture_json(fixture))


def parquet_rows(settings: Settings, dataset: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for path in sorted((settings.raw_dir / dataset).rglob("*.parquet")):
        # Read individual files to avoid inferring park_id partition dictionary types.
        rows.extend(pq.ParquetFile(path).read().to_pylist())
    return rows


def test_recorded_mixed_and_top_level_parsing() -> None:
    mixed = parse_wait_times(fixture_json("queue_times_mixed.json"), 1, OBSERVED, "cycle")
    top = parse_wait_times(fixture_json("queue_times_top_level.json"), 275, OBSERVED, "cycle")
    assert len(mixed) == 48
    assert sum(row["land_id"] is None for row in mixed) == 3
    assert len(top) == 34
    assert all(row["land_id"] is None and row["land_name"] is None for row in top)
    assert all(row["observed_at"] == OBSERVED for row in mixed + top)
    assert all(row["source_updated_at"].tzinfo == UTC for row in mixed + top)


@pytest.mark.parametrize(
    ("fixture_name", "park_id", "ride_count"),
    [
        ("queue_times_bellewaerde_unknown.json", 276, 36),
        ("queue_times_walibi_unknown.json", 14, 16),
    ],
)
def test_recorded_unknown_ride_values_are_preserved_and_collected(
    fixture_name: str, park_id: int, ride_count: int, settings: Settings
) -> None:
    settings.parks_file.write_text(f"parks: [{park_id}]\n", encoding="utf-8")
    payload = fixture_json(fixture_name)
    rows = parse_wait_times(payload, park_id, OBSERVED, "unknown-state")
    assert len(rows) == ride_count
    assert all(row["is_open"] is None and row["wait_minutes"] is None for row in rows)
    assert all(json.loads(row["payload_json"])["is_open"] is None for row in rows)

    def respond(request: httpx.Request) -> httpx.Response:
        return (
            response_for(request)
            if request.url.path == "/parks.json"
            else httpx.Response(200, json=payload)
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == result.snapshots_written == 1 and result.ride_count == ride_count
    landed = parquet_rows(settings, "wait_times")
    assert len(landed) == ride_count
    assert all(row["is_open"] is None and row["wait_minutes"] is None for row in landed)


def test_explicit_unknown_source_time_remains_null_but_required_keys_remain_required() -> None:
    payload = fixture_json("queue_times_top_level.json")
    payload["rides"][0]["last_updated"] = None
    rows = parse_wait_times(payload, 14, OBSERVED, "unknown-source-time")
    assert rows[0]["source_updated_at"] is None
    assert json.loads(rows[0]["payload_json"])["last_updated"] is None
    for field in ("is_open", "wait_time", "last_updated"):
        altered = json.loads(json.dumps(payload))
        del altered["rides"][0][field]
        with pytest.raises(ValidationError):
            parse_wait_times(altered, 14, OBSERVED, "missing-key")


def test_catalogue_source_strings_and_group_metadata() -> None:
    rows = parse_parks(fixture_json("parks.json"), OBSERVED)
    assert len(rows) == 141
    efteling = next(row for row in rows if row["park_id"] == 160)
    assert efteling["operator"] == "Other"
    assert efteling["operator_id"] == 9
    assert efteling["timezone"] == "Europe/Berlin"
    assert efteling["lat"] == pytest.approx(51.650278)
    assert isinstance(efteling["lon"], float)


def test_parser_preserves_outliers_stale_values_and_unknown_fields() -> None:
    payload = fixture_json("queue_times_top_level.json")
    ride = payload["rides"][0]
    ride["wait_time"] = 999
    ride["last_updated"] = "2026-09-01T11:00:00+09:00"
    ride["future_provider_field"] = {"meaning": "unrecognized"}
    rows = parse_wait_times(payload, 275, OBSERVED, "cycle")
    assert rows[0]["wait_minutes"] == 999
    assert rows[0]["source_updated_at"] == datetime(2026, 9, 1, 2, tzinfo=UTC)
    assert json.loads(rows[0]["payload_json"])["future_provider_field"] == {
        "meaning": "unrecognized"
    }


def test_missing_arrays_and_naive_timestamps_rejected() -> None:
    with pytest.raises(ValidationError):
        parse_wait_times({"rides": []}, 1, OBSERVED, "cycle")
    with pytest.raises(ValueError, match="timezone"):
        parse_wait_times({"lands": [], "rides": []}, 1, datetime(2026, 1, 1), "cycle")
    payload = fixture_json("queue_times_top_level.json")
    payload["rides"][0]["last_updated"] = "2026-09-09T01:00:00"
    with pytest.raises(ValidationError, match="timezone"):
        parse_wait_times(payload, 275, OBSERVED, "cycle")


@pytest.mark.parametrize(
    "field,value",
    [("is_open", "false"), ("wait_time", 10.5), ("id", True), ("last_updated", 1788930000)],
)
def test_semantic_types_are_not_silently_coerced(field: str, value: Any) -> None:
    payload = fixture_json("queue_times_top_level.json")
    payload["rides"][0][field] = value
    with pytest.raises(ValidationError):
        parse_wait_times(payload, 275, OBSERVED, "cycle")


def test_empty_schema_initialization_is_idempotent(settings: Settings) -> None:
    initialize_raw(settings)
    hashes = {
        path: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in settings.raw_dir.rglob("*.parquet")
    }
    initialize_raw(settings)
    assert len(hashes) == 3
    for name, schema in [
        ("wait_times", WAIT_TIMES_SCHEMA),
        ("parks", PARKS_SCHEMA),
        ("collection_log", COLLECTION_LOG_SCHEMA),
    ]:
        path = settings.raw_dir / name / "_schema.parquet"
        table = pq.ParquetFile(path).read()
        assert table.schema == schema
        assert table.num_rows == 0
        assert hashlib.sha256(path.read_bytes()).hexdigest() == hashes[path]


def test_atomic_publication_never_overwrites_existing_evidence(tmp_path: Path) -> None:
    path = tmp_path / "evidence.json"
    atomic_bytes(path, b"original")
    with pytest.raises(FileExistsError):
        atomic_bytes(path, b"replacement")
    assert path.read_bytes() == b"original"
    assert not list(tmp_path.glob("*.tmp"))


def test_concurrent_same_cycle_timestamp_has_unique_immutable_files(settings: Settings) -> None:
    rows = parse_wait_times(fixture_json("queue_times_top_level.json"), 275, OBSERVED, "same")
    with ThreadPoolExecutor(max_workers=8) as pool:
        paths = list(
            pool.map(lambda _: write_wait_times(rows, settings, 275, OBSERVED, "same"), range(20))
        )
    assert len(set(paths)) == 20
    assert all(pq.ParquetFile(path).metadata.num_rows == 34 for path in paths)
    assert all("park_id=275" in str(path) and "dt=2026-09-09" in str(path) for path in paths)


def test_collect_two_cycles_immutable_and_catalogue_cached(settings: Settings) -> None:
    calls: list[str] = []

    def transport(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        assert "contact: maintainer@ridequeues.dev" in request.headers["user-agent"]
        return response_for(request)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        first = collect_cycle(settings, client)
        original_hashes = {
            path: hashlib.sha256(path.read_bytes()).hexdigest()
            for path in settings.raw_dir.rglob("*.parquet")
        }
        second = collect_cycle(settings, client)
        assert not client.is_closed  # Caller retains ownership of an injected client.
    assert first.successes == second.successes == 2
    assert first.failures == 0 and first.ride_count == 82
    assert first.cycle_id != second.cycle_id
    assert calls.count("/parks.json") == 1
    assert len(parquet_rows(settings, "wait_times")) == 164
    assert len(parquet_rows(settings, "collection_log")) == 4
    assert all(
        hashlib.sha256(path.read_bytes()).hexdigest() == value
        for path, value in original_hashes.items()
    )
    for metadata_path in (settings.raw_dir / "evidence").rglob("*.metadata.json"):
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        body_path = metadata_path.with_name(metadata_path.name.replace(".metadata.json", ".json"))
        assert hashlib.sha256(body_path.read_bytes()).hexdigest() == metadata["sha256"]


def test_park_failure_is_isolated_and_audited(settings: Settings) -> None:
    def transport(request: httpx.Request) -> httpx.Response:
        if "/1/" in request.url.path:
            return httpx.Response(503, json={"error": "unavailable"})
        return response_for(request)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == result.failures == 1
    assert not result.all_failed
    logs = parquet_rows(settings, "collection_log")
    failed = next(row for row in logs if row["park_id"] == 1)
    assert failed["http_status"] == 503 and failed["ride_count"] == 0
    assert "503" in failed["error"]
    assert len(parquet_rows(settings, "wait_times")) == 34


def test_all_failed_result(settings: Settings) -> None:
    def transport(request: httpx.Request) -> httpx.Response:
        return response_for(request) if request.url.path == "/parks.json" else httpx.Response(403)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        result = collect_cycle(settings, client)
    assert result.all_failed and result.failures == 2
    assert len(parquet_rows(settings, "collection_log")) == 2


def test_empty_response_is_success_with_empty_snapshot_and_audit(settings: Settings) -> None:
    def transport(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/parks.json":
            return response_for(request)
        return httpx.Response(200, json={"lands": [], "rides": []})

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == 2 and result.ride_count == 0
    assert len(list((settings.raw_dir / "wait_times").rglob("*.parquet"))) == 3
    assert all(
        row["error"] is None and row["ride_count"] == 0
        for row in parquet_rows(settings, "collection_log")
    )


def test_invalid_json_is_evidenced_and_other_parks_continue(settings: Settings) -> None:
    invalid = b'{"lands": malformed JSON'

    def transport(request: httpx.Request) -> httpx.Response:
        return (
            httpx.Response(200, content=invalid)
            if "/1/" in request.url.path
            else response_for(request)
        )

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        result = collect_cycle(settings, client)
    assert result.failures == result.successes == 1
    assert any(
        path.read_bytes() == invalid for path in (settings.raw_dir / "evidence").rglob("*.json")
    )
    failed = next(row for row in parquet_rows(settings, "collection_log") if row["park_id"] == 1)
    assert failed["http_status"] == 200 and "JSONDecodeError" in failed["error"]


def test_catalogue_failure_does_not_prevent_queue_collection(settings: Settings) -> None:
    def transport(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500) if request.url.path == "/parks.json" else response_for(request)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == 2
    assert result.catalogue_error is not None
    assert "500" in result.catalogue_error


@pytest.mark.parametrize("failure", ["timeout", "500", "429", "503"])
def test_retry_transient_failure_then_success(
    settings: Settings, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    configured = settings.model_copy(update={"max_retries": 2})
    monkeypatch.setattr("ridequeues.ingestion.collector.time.sleep", lambda _: None)
    calls: dict[str, int] = {}

    def transport(request: httpx.Request) -> httpx.Response:
        key = request.url.path
        calls[key] = calls.get(key, 0) + 1
        if "/1/" in key and calls[key] == 1:
            if failure == "timeout":
                raise httpx.ReadTimeout("source took too long", request=request)
            return httpx.Response(int(failure), headers={"Retry-After": "0"})
        return response_for(request)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        result = collect_cycle(configured, client)
    assert result.successes == 2
    assert calls["/parks/1/queue_times.json"] == 2


def test_retry_after_exceeding_budget_defers_park(settings: Settings) -> None:
    configured = settings.model_copy(update={"max_retries": 3, "retry_budget_seconds": 1})
    calls: list[str] = []

    def transport(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if "/1/" in request.url.path:
            return httpx.Response(429, headers={"Retry-After": "3600"})
        return response_for(request)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        result = collect_cycle(configured, client)
    assert calls.count("/parks/1/queue_times.json") == 1
    assert "retry deferred" in (result.park_results[0].error or "")
    assert result.successes == 1


def test_retry_after_seconds_and_http_date() -> None:
    assert retry_after_seconds("120", OBSERVED) == 120
    assert retry_after_seconds("Wed, 09 Sep 2026 04:01:00 GMT", OBSERVED) == 60
    assert retry_after_seconds("Wed, 09 Sep 2026 03:00:00 GMT", OBSERVED) == 0
    assert retry_after_seconds("garbage", OBSERVED) is None
    assert retry_after_seconds("nan", OBSERVED) is None
    assert retry_after_seconds(None, OBSERVED) is None


def test_ordinary_client_error_is_not_retried(settings: Settings) -> None:
    configured = settings.model_copy(update={"max_retries": 3})
    calls: list[str] = []

    def transport(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        return httpx.Response(404) if "/1/" in request.url.path else response_for(request)

    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        collect_cycle(configured, client)
    assert calls.count("/parks/1/queue_times.json") == 1


def test_expired_catalogue_refreshes(settings: Settings) -> None:
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        collect_cycle(settings, client)
        cache_path = settings.state_dir / "catalogue.json"
        cache = json.loads(cache_path.read_text(encoding="utf-8"))
        cache["observed_at"] = (datetime.now(UTC) - timedelta(days=2)).isoformat()
        cache_path.write_text(json.dumps(cache), encoding="utf-8")
        collect_cycle(settings, client)
    assert len(parquet_rows(settings, "parks")) == 282


def test_pacing_shared_between_concurrent_collectors(settings: Settings) -> None:
    configured = settings.model_copy(update={"request_delay_seconds": 0.04})
    barrier = threading.Barrier(3)

    def reserve(_: int) -> float:
        barrier.wait()
        pace_request(configured)
        return time.time()

    with ThreadPoolExecutor(max_workers=3) as pool:
        timestamps = sorted(pool.map(reserve, range(3)))
    assert timestamps[2] - timestamps[0] >= 0.07


def test_park_configuration_and_live_contact_validation(tmp_path: Path) -> None:
    path = tmp_path / "parks.yml"
    path.write_text(
        "parks:\n  - id: 1\n  - id: 275\n    enabled: false\n  - 1\n  - 160\n", encoding="utf-8"
    )
    assert load_park_ids(path) == [1, 160]
    for value in ["", "you@example.com", "test@domain.invalid", "not-an-email"]:
        with pytest.raises(ValueError, match="CONTACT_EMAIL"):
            Settings(_env_file=None, contact_email=value).collector_user_agent()
    with pytest.raises(ValueError, match="IS_DEMO"):
        collect_cycle(Settings(_env_file=None, is_demo=True))
    path.write_text("parks: [true]\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid park ID"):
        load_park_ids(path)


def test_destination_rejects_unsafe_cycle_id(settings: Settings) -> None:
    with pytest.raises(ValueError, match="safe filename"):
        write_wait_times([], settings, 1, OBSERVED, "../../outside")


def test_os_processes_publish_concurrently_without_overwrite(tmp_path: Path) -> None:
    """Use real OS processes, identical cycle names and a shared start gate."""
    code = """
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from ridequeues.config import Settings
from ridequeues.ingestion.storage import initialize_raw, write_wait_times

root = Path(sys.argv[1])
worker = sys.argv[2]
settings = Settings(_env_file=None, data_dir=root / 'data')
(root / (worker + '.ready')).write_text('ready')
deadline = time.monotonic() + 20
while not (root / 'start').exists():
    if time.monotonic() > deadline:
        raise RuntimeError('test start gate timed out')
    time.sleep(0.01)
initialize_raw(settings)
observed = datetime(2026, 9, 9, 4, tzinfo=UTC)
paths = [str(write_wait_times([], settings, 1, observed, 'identical-cycle')) for _ in range(8)]
print(json.dumps(paths))
"""
    processes = [
        subprocess.Popen(
            [sys.executable, "-c", code, str(tmp_path), str(index)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for index in range(3)
    ]
    try:
        deadline = time.monotonic() + 20
        while len(list(tmp_path.glob("*.ready"))) < len(processes):
            if time.monotonic() > deadline:
                pytest.fail("writer subprocess failed to reach start gate")
            time.sleep(0.01)
        (tmp_path / "start").write_text("go", encoding="utf-8")
        paths: list[str] = []
        for process in processes:
            stdout, stderr = process.communicate(timeout=20)
            assert process.returncode == 0, stderr
            paths.extend(json.loads(stdout))
        assert len(set(paths)) == 24
        assert all(pq.ParquetFile(path).schema_arrow == WAIT_TIMES_SCHEMA for path in paths)
        assert len(list((tmp_path / "data/raw").glob("*/_schema.parquet"))) == 3
        assert not list((tmp_path / "data/raw").rglob("*.tmp"))
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)


def test_audit_failure_reports_retained_snapshot_and_continues(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = collector.write_collection_log

    def fail_one_log(
        rows: list[dict[str, Any]],
        configured: Settings,
        park_id: int,
        observed_at: datetime,
        cycle_id: str,
    ) -> Path:
        if park_id == 1:
            raise OSError("test audit disk failure")
        return original(rows, configured, park_id, observed_at, cycle_id)

    monkeypatch.setattr(collector, "write_collection_log", fail_one_log)
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == result.failures == 1
    assert result.snapshots_written == 2 and result.ride_count == 82
    failed = result.park_results[0]
    assert failed.snapshot_written and Path(failed.snapshot_path or "").is_file()
    assert "Audit log write failed" in (failed.error or "")
    assert len(parquet_rows(settings, "wait_times")) == 82
    assert len(parquet_rows(settings, "collection_log")) == 1


def test_snapshot_failure_keeps_evidence_and_records_failure(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = collector.write_wait_times

    def fail_one_snapshot(
        rows: list[dict[str, Any]],
        configured: Settings,
        park_id: int,
        observed_at: datetime,
        cycle_id: str,
    ) -> Path:
        if park_id == 1:
            raise OSError("test snapshot disk failure")
        return original(rows, configured, park_id, observed_at, cycle_id)

    monkeypatch.setattr(collector, "write_wait_times", fail_one_snapshot)
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == result.failures == 1 and result.snapshots_written == 1
    assert result.park_results[0].http_status == 200
    assert not result.park_results[0].snapshot_written
    assert len(parquet_rows(settings, "wait_times")) == 34
    assert len(parquet_rows(settings, "collection_log")) == 2
    assert len(list((settings.raw_dir / "evidence/park_id=1").rglob("*.metadata.json"))) == 1


def test_receipt_timestamp_precedes_parsing_and_survives_processing_delay(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = collector.parse_wait_times
    received: dict[int, datetime] = {}
    parsing_finished: dict[int, datetime] = {}

    def slow_parse(
        payload: Any, park_id: int, observed_at: datetime, cycle_id: str, is_demo: bool = False
    ) -> list[dict[str, Any]]:
        received[park_id] = observed_at
        time.sleep(0.025)
        parsing_finished[park_id] = datetime.now(UTC)
        return original(payload, park_id, observed_at, cycle_id, is_demo)

    monkeypatch.setattr(collector, "parse_wait_times", slow_parse)
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        result = collect_cycle(settings, client)
    for park in result.park_results:
        assert park.observed_at == received[park.park_id]
        assert (parsing_finished[park.park_id] - park.observed_at).total_seconds() >= 0.02
    assert all(
        row["observed_at"] == received[row["park_id"]]
        for row in parquet_rows(settings, "wait_times")
    )


def test_restart_ignores_unpublished_temporary_file(settings: Settings) -> None:
    initialize_raw(settings)
    destination = settings.raw_dir / "wait_times/park_id=1/dt=2026-09-09"
    destination.mkdir(parents=True)
    orphan = destination / ".interrupted.parquet.deadbeef.tmp"
    orphan.write_bytes(b"partial Parquet body before crash")
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == 2
    assert len(parquet_rows(settings, "wait_times")) == 82
    assert orphan.read_bytes() == b"partial Parquet body before crash"


def test_failed_expired_catalogue_refresh_preserves_previous_raw_and_cache(
    settings: Settings,
) -> None:
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        collect_cycle(settings, client)
    cache_path = settings.state_dir / "catalogue.json"
    cache = json.loads(cache_path.read_text(encoding="utf-8"))
    cache["observed_at"] = (datetime.now(UTC) - timedelta(days=2)).isoformat()
    cache_path.write_text(json.dumps(cache), encoding="utf-8")
    previous = cache_path.read_bytes()

    def unavailable_catalogue(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503) if request.url.path == "/parks.json" else response_for(request)

    with httpx.Client(transport=httpx.MockTransport(unavailable_catalogue)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == 2 and result.catalogue_error
    assert cache_path.read_bytes() == previous
    assert len(parquet_rows(settings, "parks")) == 141
    assert len(parquet_rows(settings, "wait_times")) == 164


def test_corrupt_catalogue_and_pacing_cache_are_recoverable(settings: Settings) -> None:
    settings.state_dir.mkdir(parents=True)
    (settings.state_dir / "catalogue.json").write_text("{partial cache", encoding="utf-8")
    (settings.state_dir / "request_pacing.json").write_text("{partial cache", encoding="utf-8")
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        result = collect_cycle(settings, client)
    assert result.successes == 2 and result.catalogue_error is None
    assert len(parquet_rows(settings, "parks")) == 141


def test_live_collection_rejects_demo_directory_even_with_false_flag(settings: Settings) -> None:
    settings.data_dir.mkdir(parents=True)
    (settings.data_dir / "demo.json").write_text('{"is_demo":true}', encoding="utf-8")
    with pytest.raises(ValueError, match="separate live data directory"):
        collect_cycle(settings)


def test_evidence_disk_failure_retains_known_receipt_metadata(
    settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = collector.write_evidence
    receipt: dict[str, Any] = {}

    def fail_one_evidence(
        body: bytes,
        metadata: dict[str, Any],
        configured: Settings,
        observed_at: datetime,
        cycle_id: str,
        park_id: int | None,
    ) -> Path:
        if park_id == 1:
            receipt.update(metadata)
            raise OSError("test evidence disk failure")
        return original(body, metadata, configured, observed_at, cycle_id, park_id)

    monkeypatch.setattr(collector, "write_evidence", fail_one_evidence)
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        result = collect_cycle(settings, client)
    failed = result.park_results[0]
    assert result.failures == result.successes == 1
    assert failed.http_status == 200
    assert failed.observed_at.isoformat() == receipt["observed_at"]
    assert "Response evidence write failed" in (failed.error or "")
    assert failed.snapshot_written is False
    assert len(parquet_rows(settings, "collection_log")) == 2


def _park_result_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.name == "ridequeues.ingestion.collector"
        and '"cycle_id"' in record.getMessage()
        and '"park_id"' in record.getMessage()
    ]


def test_successful_park_results_stay_below_info(
    settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="ridequeues.ingestion.collector")
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        collect_cycle(settings, client)
    assert [record.levelno for record in _park_result_records(caplog)] == [logging.DEBUG] * 2


def test_failed_park_results_are_warnings(
    settings: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    def transport(request: httpx.Request) -> httpx.Response:
        if "/1/" in request.url.path:
            return httpx.Response(503, json={"error": "unavailable"})
        return response_for(request)

    caplog.set_level(logging.DEBUG, logger="ridequeues.ingestion.collector")
    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        collect_cycle(settings, client)
    levels = {
        json.loads(record.getMessage())["park_id"]: record.levelno
        for record in _park_result_records(caplog)
    }
    assert levels == {1: logging.WARNING, 275: logging.DEBUG}


def test_audit_write_failures_stay_visible(
    settings: Settings, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr("ridequeues.ingestion.collector.write_collection_log", fail)
    caplog.set_level(logging.DEBUG, logger="ridequeues.ingestion.collector")
    with httpx.Client(transport=httpx.MockTransport(response_for)) as client:
        collect_cycle(settings, client)
    records = _park_result_records(caplog)
    assert len(records) == 2
    assert all(record.levelno == logging.WARNING for record in records)
    assert all("Audit log write failed" in record.getMessage() for record in records)
