"""Tests for Tier 2 warehouse sizing controls: hard-linked mirror, retention, scratch cleanup, and compaction."""

from __future__ import annotations

import os
import time
from pathlib import Path

import duckdb
import pytest
from support import build_stubs

from ridequeues import warehouse
from ridequeues.cleanup.protections import add_hold
from ridequeues.config import Settings
from ridequeues.warehouse import build_warehouse, published_database

SCRATCH_TABLES = (
    "warehouse_dirty_sources",
    "warehouse_dirty_polls",
    "warehouse_dirty_parks",
    "warehouse_timezone_changes",
    "warehouse_ingestion_stats",
    *(f"raw_{name}_delta" for name in warehouse.RAW_TABLES),
)


@pytest.fixture
def stub_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Settings:
    """Fast stub build settings (no dbt)."""
    for name, stub in build_stubs().items():
        monkeypatch.setattr(warehouse, name, stub)
    return Settings(_env_file=None, data_dir=tmp_path / "data", is_demo=True)


def test_warehouse_sizing_settings_defaults_env_and_bounds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("RQ_WAREHOUSE_RETAIN_VERSIONS", raising=False)
    monkeypatch.delenv("RQ_WAREHOUSE_COMPACT_FREE_RATIO", raising=False)
    defaults = Settings(_env_file=None, data_dir=tmp_path)
    assert defaults.warehouse_retain_versions == 2
    assert defaults.warehouse_compact_free_ratio == 0.25

    monkeypatch.setenv("RQ_WAREHOUSE_RETAIN_VERSIONS", "4")
    monkeypatch.setenv("RQ_WAREHOUSE_COMPACT_FREE_RATIO", "0.0")
    configured = Settings(_env_file=None, data_dir=tmp_path)
    assert configured.warehouse_retain_versions == 4
    assert configured.warehouse_compact_free_ratio == 0.0

    for bad_retain in (0, 21):
        with pytest.raises(ValueError, match="warehouse_retain_versions"):
            Settings(_env_file=None, data_dir=tmp_path, warehouse_retain_versions=bad_retain)
    for bad_ratio in (-0.01, 0.96, 1.0):
        with pytest.raises(ValueError, match="warehouse_compact_free_ratio"):
            Settings(_env_file=None, data_dir=tmp_path, warehouse_compact_free_ratio=bad_ratio)


def test_canonical_mirror_is_hard_linked_and_never_mutates_prior_version(
    stub_build: Settings,
) -> None:
    first = build_warehouse(stub_build)
    mirror = stub_build.warehouse_path
    first_stat = first.stat()
    mirror_stat = mirror.stat()
    assert (mirror_stat.st_dev, mirror_stat.st_ino) == (first_stat.st_dev, first_stat.st_ino)
    first_bytes = first.read_bytes()

    second = build_warehouse(stub_build)
    assert second != first
    second_stat = second.stat()
    mirror_stat_after = mirror.stat()
    assert (mirror_stat_after.st_dev, mirror_stat_after.st_ino) == (
        second_stat.st_dev,
        second_stat.st_ino,
    )
    assert first.read_bytes() == first_bytes


def test_canonical_mirror_falls_back_to_copy_when_hard_link_fails(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse_link(src: str | Path, dst: str | Path) -> None:
        raise OSError(18, "Invalid cross-device link")

    monkeypatch.setattr(warehouse.os, "link", refuse_link)
    published = build_warehouse(stub_build)
    mirror = stub_build.warehouse_path
    assert mirror.is_file()
    assert published_database(stub_build) == published
    assert mirror.stat().st_ino != published.stat().st_ino
    assert mirror.read_bytes() == published.read_bytes()


def test_prune_versions_respects_retain_count_grace_and_holds(stub_build: Settings) -> None:
    versions = stub_build.warehouse_dir / "versions"
    versions.mkdir(parents=True)
    now = time.time()
    names = [
        "20261001T010000_aaaaaaaa",
        "20261001T020000_bbbbbbbb",
        "20261001T030000_cccccccc",
        "20261001T040000_dddddddd",
        "20261001T050000_eeeeeeee",
    ]
    paths: list[Path] = []
    for idx, ver in enumerate(names):
        p = versions / f"{ver}.duckdb"
        p.write_bytes(b"db")
        # Make the four oldest older than the 1-hour grace window, newest inside grace.
        mtime = now - (5 - idx) * 7200 if idx < 4 else now - 60
        os.utime(p, (mtime, mtime))
        paths.append(p)

    # Hold the oldest version so retention must keep it despite retain=2.
    add_hold(stub_build, names[0], "keep for diagnosis")
    held = {names[0]}
    warehouse._prune_versions(versions, paths[-1], retain=2, held=held)

    remaining = sorted(p.stem for p in versions.glob("*.duckdb"))
    assert remaining == [names[0], names[3], names[4]]


def test_corrupt_retention_holds_skips_pruning_without_failing_build(
    stub_build: Settings, caplog: pytest.LogCaptureFixture
) -> None:
    versions = stub_build.warehouse_dir / "versions"
    versions.mkdir(parents=True)
    old = versions / "20261001T010000_aaaaaaaa.duckdb"
    old.write_bytes(b"old")
    old_time = time.time() - 7200
    os.utime(old, (old_time, old_time))
    (stub_build.warehouse_dir / "retention-holds.json").write_text("{corrupt", encoding="utf-8")

    published = build_warehouse(stub_build.model_copy(update={"warehouse_retain_versions": 1}))
    assert published_database(stub_build) == published
    assert old.is_file()
    assert "skipping version pruning" in caplog.text


def test_build_drops_scratch_tables_before_publishing(stub_build: Settings) -> None:
    real_register = warehouse._register_raw

    def register_with_scratch(candidate: Path, settings: Settings) -> dict[str, int]:
        counts = real_register(candidate, settings)
        with duckdb.connect(str(candidate)) as con:
            for table in SCRATCH_TABLES:
                if table == "warehouse_ingestion_stats":
                    continue  # support.py creates this with (files_loaded, raw_rows_loaded)
                con.execute(f"CREATE OR REPLACE TABLE {table} (x BIGINT)")
            con.execute("CREATE OR REPLACE TABLE raw_wait_times (park_id BIGINT)")
            con.execute("CREATE OR REPLACE TABLE warehouse_loaded_batches (batch_id VARCHAR)")
        return counts

    warehouse._register_raw = register_with_scratch  # type: ignore[assignment]
    try:
        published = build_warehouse(stub_build)
    finally:
        warehouse._register_raw = real_register  # type: ignore[assignment]

    with duckdb.connect(str(published), read_only=True) as con:
        tables = {
            row[0]
            for row in con.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
            ).fetchall()
        }
    for scratch in SCRATCH_TABLES:
        assert scratch not in tables, f"scratch table {scratch} leaked into published DB"
    assert {
        "warehouse_metadata",
        "warehouse_build_state",
        "raw_wait_times",
        "warehouse_loaded_batches",
    } <= tables


def test_free_block_compaction_triggers_fresh_build_only_when_due_and_bloated(
    stub_build: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Lower the minimum free-byte floor so a small synthetic table triggers compaction.
    monkeypatch.setattr(warehouse, "COMPACT_MIN_FREE_BYTES", 1)

    first = build_warehouse(stub_build, refresh_history=True)
    # Inject real interior free blocks: write incompressible data, pin the file tail with an
    # anchor table, then drop the earlier table and checkpoint (mirroring incremental churn).
    with duckdb.connect(str(first)) as con:
        con.execute(
            "CREATE TABLE bloat AS SELECT range AS i, md5(cast(range as varchar)) || "
            "md5(cast(range + 1000000 as varchar)) AS payload FROM range(80000)"
        )
        con.execute("CHECKPOINT")
        con.execute("CREATE TABLE tail_anchor AS SELECT range AS i FROM range(1000)")
        con.execute("CHECKPOINT")
        con.execute("DROP TABLE bloat")
        con.execute("CHECKPOINT")
        _, _, _, total_blocks, _, free_blocks, *_ = con.execute(
            "CALL pragma_database_size()"
        ).fetchone()  # type: ignore[misc]
    assert free_blocks / total_blocks >= 0.25

    # Fast warm refresh (refresh_history=False) must stay incremental and NOT compact.
    warm = build_warehouse(stub_build, refresh_history=False)
    with duckdb.connect(str(warm), read_only=True) as con:
        assert con.execute("SELECT incremental FROM warehouse_metadata").fetchone() == (True,)

    # Disabled compaction (ratio=0.0) stays incremental even when history is due.
    disabled = stub_build.model_copy(update={"warehouse_compact_free_ratio": 0.0})
    no_compact = build_warehouse(disabled, refresh_history=True)
    with duckdb.connect(str(no_compact), read_only=True) as con:
        assert con.execute("SELECT incremental FROM warehouse_metadata").fetchone() == (True,)

    # History-due build with default 0.25 ratio triggers a fresh compact build (incremental=False).
    compacted = build_warehouse(stub_build, refresh_history=True)
    with duckdb.connect(str(compacted), read_only=True) as con:
        assert con.execute("SELECT incremental FROM warehouse_metadata").fetchone() == (False,)
        _, _, _, total_after, _, free_after, *_ = con.execute(
            "CALL pragma_database_size()"
        ).fetchone()  # type: ignore[misc]
    assert free_after < free_blocks
    assert compacted.stat().st_size < first.stat().st_size


def test_hot_window_setting_bounds_and_fingerprint(tmp_path: Path) -> None:
    base = Settings(_env_file=None, data_dir=tmp_path)
    assert base.warehouse_hot_days == 0
    zero_fp = warehouse._build_fingerprint(base)

    hot = base.model_copy(update={"warehouse_hot_days": 45})
    assert warehouse._build_fingerprint(hot) != zero_fp

    for bad_days in (-1, 3651):
        with pytest.raises(ValueError, match="warehouse_hot_days"):
            Settings(_env_file=None, data_dir=tmp_path, warehouse_hot_days=bad_days)


def test_apply_hot_window_prunes_raw_tables_without_touching_disk_or_dimensions(
    tmp_path: Path,
) -> None:
    from datetime import UTC, datetime, timedelta

    from ridequeues.ingestion.storage import (
        initialize_raw,
        write_collection_log,
        write_parks,
        write_wait_times,
    )

    settings = Settings(_env_file=None, data_dir=tmp_path, is_demo=False, warehouse_hot_days=2)
    initialize_raw(settings)
    anchor = datetime(2026, 12, 18, 12, 0, tzinfo=UTC)
    write_parks(
        [
            {
                "park_id": 16,
                "park_name": "Disneyland",
                "operator": "Disney",
                "country": "United States",
                "continent": "North America",
                "lat": 33.81,
                "lon": -117.92,
                "timezone": "America/Los_Angeles",
                "observed_at": anchor - timedelta(days=5),
                "is_demo": False,
            }
        ],
        settings,
        observed_at=anchor - timedelta(days=5),
        cycle_id="c-park",
    )

    for day_offset in range(5):
        ts = anchor - timedelta(days=day_offset)
        cid = f"c-{day_offset}"
        write_wait_times(
            [
                {
                    "cycle_id": cid,
                    "park_id": 16,
                    "ride_id": 100,
                    "ride_name": "Space Mountain",
                    "land_name": "Tomorrowland",
                    "land_id": 1,
                    "observed_at": ts,
                    "source_updated_at": ts,
                    "wait_minutes": 20 + day_offset,
                    "is_open": True,
                    "is_demo": False,
                    "payload_json": "{}",
                }
            ],
            settings,
            park_id=16,
            observed_at=ts,
            cycle_id=cid,
        )
        write_collection_log(
            [
                {
                    "cycle_id": cid,
                    "park_id": 16,
                    "observed_at": ts,
                    "status": "ok",
                    "http_status": 200,
                    "ride_count": 1,
                    "error_message": None,
                    "latency_ms": 50,
                    "is_demo": False,
                }
            ],
            settings,
            park_id=16,
            observed_at=ts,
            cycle_id=cid,
        )

    raw_files_before = sorted(
        p.relative_to(settings.raw_dir) for p in settings.raw_dir.rglob("*.parquet")
    )
    candidate = tmp_path / "candidate.duckdb"
    warehouse._register_raw(candidate, settings)

    # All original raw Parquet files on disk remain completely untouched.
    raw_files_after = {p.relative_to(settings.raw_dir) for p in settings.raw_dir.rglob("*.parquet")}
    assert set(raw_files_before) <= raw_files_after

    with duckdb.connect(str(candidate), read_only=True) as con:
        waits = con.execute(
            "SELECT observed_at FROM raw_wait_times ORDER BY observed_at"
        ).fetchall()
        logs = con.execute(
            "SELECT observed_at FROM raw_collection_log ORDER BY observed_at"
        ).fetchall()
        parks = con.execute("SELECT count(*) FROM raw_parks").fetchone()
        dirty = con.execute("SELECT count(*) FROM warehouse_dirty_polls").fetchone()

    # Days 0, 1, 2 (inclusive of cutoff anchor - 2d) retained; days 3 and 4 pruned.
    assert len(waits) == 3
    assert len(logs) == 3
    assert dirty == (3,)
    # Dimension table raw_parks is retained whole even though observed_at is 5 days old.
    assert parks == (1,)


def test_hot_window_triggers_fresh_rebuild_when_fact_span_exceeds_window(
    stub_build: Settings,
) -> None:
    hot = stub_build.model_copy(update={"warehouse_hot_days": 2})
    first = build_warehouse(hot, refresh_history=True)
    with duckdb.connect(str(first)) as con:
        con.execute(
            """CREATE OR REPLACE TABLE fact_wait_observation AS
               SELECT timestamptz '2026-12-10 12:00:00+00' AS observed_at
               UNION ALL
               SELECT timestamptz '2026-12-18 12:00:00+00' AS observed_at"""
        )

    # Non-history warm build stays incremental.
    warm = build_warehouse(hot, refresh_history=False)
    with duckdb.connect(str(warm), read_only=True) as con:
        assert con.execute("SELECT incremental FROM warehouse_metadata").fetchone() == (True,)

    # History-due build sees 8-day span > (hot_days + 1 = 3) and forces a fresh rebuild.
    pruned = build_warehouse(hot, refresh_history=True)
    with duckdb.connect(str(pruned), read_only=True) as con:
        assert con.execute("SELECT incremental FROM warehouse_metadata").fetchone() == (False,)
