from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ridequeues.config import Settings
from ridequeues.ingestion.collector import collect_cycle
from ridequeues.ingestion.contracts import OPTIONAL_SCHEMAS, initialize_optional_raw
from ridequeues.registry import (
    audit_history,
    geography_flags,
    latest_cycle,
    list_parks,
    list_ride_overrides,
    selected_park_ids,
    set_park_enabled,
    sync_catalogue,
    update_park_metadata,
    update_ride_metadata,
)

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def configured(tmp_path: Path) -> Settings:
    parks = tmp_path / "parks.yml"
    parks.write_text("parks: [1, 275]\n", encoding="utf-8")
    return Settings(
        _env_file=None,
        data_dir=tmp_path / "data",
        parks_file=parks,
        park_selection_mode="all",
        weather_enabled=False,
        request_delay_seconds=0,
        max_retries=0,
        contact_email="maintainer@ridequeues.dev",
    )


def catalogue() -> list[dict]:
    return json.loads((FIXTURES / "parks.json").read_text(encoding="utf-8"))


def test_registry_sync_all_preserves_pause_and_explicit_override(configured: Settings) -> None:
    first = sync_catalogue(configured, catalogue(), datetime.now(UTC))
    assert first == {"park_count": 141, "new_parks": 141}
    assert len(selected_park_ids(configured)) == 141
    set_park_enabled(configured, 160, False, actor="tester", reason="Paused for review")
    updated = update_park_metadata(
        configured,
        160,
        {"display_name": "Curated Efteling", "timezone": "Europe/Amsterdam"},
        actor="tester",
        reason="Verified park timezone",
    )
    assert updated["source_timezone"] == "Europe/Berlin"
    assert updated["timezone"] == "Europe/Amsterdam"
    changed = catalogue()
    changed[0]["name"] += " catalogue updated"
    sync_catalogue(configured, changed, datetime.now(UTC))
    park = next(park for park in list_parks(configured) if park["park_id"] == 160)
    assert not park["enabled"] and park["display_name"] == "Curated Efteling"
    assert len(selected_park_ids(configured)) == 140
    assert len(audit_history(configured)) == 4


def test_yaml_selection_and_all_paused_registry(configured: Settings) -> None:
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    yaml_config = configured.model_copy(update={"park_selection_mode": "yaml"})
    assert selected_park_ids(yaml_config) == [1, 275]
    set_park_enabled(configured, 1, False, actor="tester", reason="Pause")
    assert selected_park_ids(yaml_config) == [275]


def test_registry_source_removal_disables_collection_without_deleting_history(
    configured: Settings,
) -> None:
    source = catalogue()
    sync_catalogue(configured, source, datetime.now(UTC))
    removed = source[0]["parks"].pop()["id"]
    sync_catalogue(configured, source, datetime.now(UTC))
    retained = next(park for park in list_parks(configured) if park["park_id"] == removed)
    assert retained["available"] is False and removed not in selected_park_ids(configured)


def test_overrides_are_validated_and_audited(configured: Settings) -> None:
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    for patch in [{"lat": 100}, {"timezone": "Not/AZone"}, {"country": "invented"}]:
        with pytest.raises(ValueError):
            update_park_metadata(configured, 1, patch, actor="tester", reason="validation")
    with pytest.raises(ValueError, match="actor and reason"):
        set_park_enabled(configured, 1, False, actor="tester", reason="")
    update_ride_metadata(
        configured,
        1,
        100,
        {"ride_type": "Coaster", "include_in_comparison": False},
        actor="tester",
        reason="Separate queue",
    )
    override = list_ride_overrides(configured)[0]
    assert override["ride_type"] == "Coaster" and override["include_in_comparison"] is False
    assert audit_history(configured)[0]["entity_type"] == "ride"
    assert len(list((configured.raw_dir / "ride_overrides").rglob("*.parquet"))) == 2


def test_override_reset_and_demo_edit_block(configured: Settings) -> None:
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    update_park_metadata(configured, 1, {"display_name": "Test"}, actor="tester", reason="Preview")
    reverted = update_park_metadata(
        configured, 1, {"display_name": None}, actor="tester", reason="Restore"
    )
    assert reverted["display_name"] == reverted["source_name"]
    with pytest.raises(ValueError, match="read-only"):
        set_park_enabled(
            configured.model_copy(update={"is_demo": True}),
            1,
            False,
            actor="tester",
            reason="Pause",
        )


def test_concurrent_edits_keep_all_audit_events(configured: Settings) -> None:
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(
            pool.map(
                lambda index: set_park_enabled(
                    configured,
                    1,
                    bool(index % 2),
                    actor=f"tester-{index}",
                    reason="Concurrency test",
                ),
                range(8),
            )
        )
    assert len(audit_history(configured)) == 9


def test_geography_checks_flag_without_rewriting() -> None:
    assert "coordinates_near_null_island" in geography_flags(0, 0, "Europe/London", "Europe")
    assert "longitude_timezone_mismatch_review" in geography_flags(35, -120, "Asia/Tokyo", "Asia")
    assert not geography_flags(51.650278, 5.048056, "Europe/Berlin", "Europe")


def test_cycle_heartbeat_counts_include_failures_and_expected_registry(
    configured: Settings,
) -> None:
    # Select two IDs via legacy mode; no live requests are performed.
    configured = configured.model_copy(update={"park_selection_mode": "yaml"})

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/parks.json":
            return httpx.Response(200, json=catalogue())
        if "/1/" in request.url.path:
            return httpx.Response(503)
        return httpx.Response(200, json={"lands": [], "rides": []})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = collect_cycle(configured, client)
    heartbeat = latest_cycle(configured)
    assert result.expected_parks == 2
    assert heartbeat and heartbeat["expected_parks"] == heartbeat["attempted_parks"] == 2
    assert heartbeat["successful_parks"] == heartbeat["failed_parks"] == 1
    assert heartbeat["status"] == "partial_failure" and heartbeat["active_park_id"] is None
    assert len(list((configured.raw_dir / "cycle_log").rglob("*.parquet"))) == 3


def test_registry_republishes_effective_scope_only_when_selection_changes(
    configured: Settings,
) -> None:
    configured = configured.model_copy(update={"park_selection_mode": "yaml"})
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    directory = configured.raw_dir / "park_registry"
    before = set(directory.rglob("*.parquet"))
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    assert set(directory.rglob("*.parquet")) == before
    configured.parks_file.write_text("parks: [160]\n", encoding="utf-8")
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    created = set(directory.rglob("*.parquet")) - before
    assert len(created) == 1
    rows = pq.ParquetFile(created.pop()).read().to_pylist()
    assert [row["park_id"] for row in rows if row["enabled"]] == [160]
    assert selected_park_ids(configured) == [160]


def test_optional_schema_evolution_preserves_original_marker(
    configured: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    initialize_optional_raw(configured)
    marker = configured.raw_dir / "weather" / "_schema.parquet"
    original = marker.read_bytes()
    evolved = OPTIONAL_SCHEMAS["weather"].append(pa.field("model_name", pa.string()))
    monkeypatch.setitem(OPTIONAL_SCHEMAS, "weather", evolved)
    initialize_optional_raw(configured)
    initialize_optional_raw(configured)
    assert marker.read_bytes() == original
    versions = list(marker.parent.glob("_schema-*.parquet"))
    assert len(versions) == 1 and pq.read_schema(versions[0]).equals(evolved)
    assert pq.ParquetFile(versions[0]).metadata.num_rows == 0


def test_global_selection_failure_never_reports_successful_heartbeat(
    configured: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    sync_catalogue(configured, catalogue(), datetime.now(UTC))

    def fail_selection(_: Settings) -> list[int]:
        raise ValueError("Invalid park selection")

    monkeypatch.setattr("ridequeues.registry.selected_park_ids", fail_selection)
    with (
        httpx.Client(
            transport=httpx.MockTransport(lambda _: httpx.Response(200, json=catalogue()))
        ) as client,
        pytest.raises(ValueError, match="Invalid park selection"),
    ):
        collect_cycle(configured, client)
    state = latest_cycle(configured)
    assert state and state["status"] == "interrupted" and state["successful_parks"] == 0


def test_all_paused_cycle_has_no_queue_requests_and_zero_expected(
    configured: Settings,
) -> None:
    configured = configured.model_copy(update={"park_selection_mode": "yaml"})
    sync_catalogue(configured, catalogue(), datetime.now(UTC))
    for park_id in [1, 275]:
        set_park_enabled(configured, park_id, False, actor="tester", reason="Pause collection")

    def catalogue_only(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/parks.json"
        return httpx.Response(200, json=catalogue())

    with httpx.Client(transport=httpx.MockTransport(catalogue_only)) as client:
        result = collect_cycle(configured, client)
    assert result.expected_parks == 0 and result.park_results == [] and not result.all_failed
    state = latest_cycle(configured)
    assert state and state["status"] == "complete" and state["attempted_parks"] == 0
