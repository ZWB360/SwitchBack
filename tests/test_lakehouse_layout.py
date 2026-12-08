"""The lakehouse layout, writer lock, run records and bronze source registry.

None of these tests start Spark. The Arrow-to-Spark schema tests build PySpark
type objects, so they need the optional spark extra and carry the spark marker.
"""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, NamedTuple

import httpx
import pyarrow as pa
import pytest
from support import import_or_skip

from ridequeues.compaction import RAW_DATASETS
from ridequeues.config import Settings
from ridequeues.enrichment import collect_enrichment
from ridequeues.ingestion.collector import collect_cycle
from ridequeues.ingestion.contracts import (
    CYCLE_LOG_SCHEMA,
    HOLIDAYS_SCHEMA,
    OPERATING_HOURS_SCHEMA,
    OPTIONAL_SCHEMAS,
    PARK_REGISTRY_SCHEMA,
    RIDE_OVERRIDES_SCHEMA,
    WEATHER_SCHEMA,
    initialize_optional_raw,
    write_optional,
)
from ridequeues.ingestion.storage import (
    COLLECTION_LOG_SCHEMA,
    PARKS_SCHEMA,
    WAIT_TIMES_SCHEMA,
    initialize_raw,
    write_collection_log,
    write_parks,
    write_wait_times,
)
from ridequeues.lakehouse import layout
from ridequeues.lakehouse.layout import (
    Lakehouse,
    LakehouseBusy,
    RunRecord,
    to_raw_relative,
    writer_lock,
)
from ridequeues.lakehouse.sources import (
    EVIDENCE,
    SOURCES,
    arrow_to_spark,
    day_files,
    day_glob,
    evidence_days,
    evidence_files,
    source_days,
    whole_glob,
)
from ridequeues.registry import update_ride_metadata

CONTRACTS: dict[str, pa.Schema] = {
    "wait_times": WAIT_TIMES_SCHEMA,
    "parks": PARKS_SCHEMA,
    "collection_log": COLLECTION_LOG_SCHEMA,
    **OPTIONAL_SCHEMAS,
}
# Spark's short type names for each Arrow type the contracts use.
SPARK_NAMES = {
    "int64": "bigint",
    "string": "string",
    "bool": "boolean",
    "double": "double",
    "date32[day]": "date",
    "timestamp[us, tz=UTC]": "timestamp",
}
DAY = date(2026, 10, 22)
FIXTURES = Path(__file__).parent / "fixtures"
# One ride at park 160, as Queue-Times lists it.
QUEUE_TIMES = {
    "lands": [
        {
            "id": 1,
            "name": "Land",
            "rides": [
                {
                    "id": 16001,
                    "name": "Ride",
                    "is_open": True,
                    "wait_time": 5,
                    "last_updated": "2026-10-22T12:00:00.000Z",
                }
            ],
        }
    ],
    "rides": [],
}


def _at(day: date, hour: int = 12) -> datetime:
    return datetime(day.year, day.month, day.day, hour, tzinfo=UTC)


def _write_optional(
    settings: Settings, dataset: str, day: date, park_id: int | None = None
) -> Path:
    """Land one empty file of an optional dataset with its writer, and return it."""
    before = set(settings.raw_dir.rglob("*.parquet"))
    write_optional(settings, dataset, [], _at(day), "c1", park_id)
    (landed,) = set(settings.raw_dir.rglob("*.parquet")) - before
    return landed


def _files(folder: Path) -> set[Path]:
    return {path for path in folder.rglob("*") if path.is_file()}


def _answer(request: httpx.Request) -> httpx.Response:
    """The public APIs the service calls, answered here with recorded or minimal payloads."""
    host, path = request.url.host, request.url.path
    if host == "queue-times.com":
        if path == "/parks.json":
            return httpx.Response(200, content=(FIXTURES / "parks.json").read_bytes())
        return httpx.Response(200, json=QUEUE_TIMES)
    if host == "api.open-meteo.com":  # a day of hourly forecast, in UTC
        start = int(_at(DAY, 0).timestamp())
        hourly = {
            "time": [start + 3600 * hour for hour in range(24)],
            "temperature_2m": [20.0] * 24,
            "precipitation": [0.5] * 24,
            "weather_code": [3] * 24,
            "wind_speed_10m": [12.0] * 24,
        }
        body = {"latitude": 51.65, "longitude": 5.05, "utc_offset_seconds": 0, "hourly": hourly}
        return httpx.Response(200, json=body)
    if host == "date.nager.at":
        if path.endswith("/AvailableCountries"):
            return httpx.Response(200, json=[{"countryCode": "NL", "name": "Netherlands"}])
        year = int(path.split("/")[-2])  # /api/v3/PublicHolidays/<year>/NL
        holiday = {
            "date": f"{year}-01-01",
            "localName": "Nieuwjaarsdag",
            "name": "New Year's Day",
            "countryCode": "NL",
            "global": True,
            "counties": None,
            "types": ["Public"],
        }
        return httpx.Response(200, json=[holiday])
    if host == "api.themeparks.wiki":
        schedule = json.loads((FIXTURES / "themeparks_efteling_excerpt.json").read_text())
        if path.endswith("/destinations"):
            parks = [{"id": schedule["id"], "name": "Efteling"}]
            return httpx.Response(200, json={"destinations": [{"parks": parks}]})
        if path.endswith("/schedule"):
            return httpx.Response(200, json=schedule)
        location = {"latitude": 51.649515, "longitude": 5.043776}
        return httpx.Response(
            200, json={"id": schedule["id"], "entityType": "PARK", "location": location}
        )
    raise AssertionError(f"Unexpected request to {request.url}")


class ServiceRaw(NamedTuple):
    settings: Settings
    written: dict[str, set[Path]]  # top-level raw folder: the files the service wrote in it


@pytest.fixture
def service_raw(tmp_path: Path) -> ServiceRaw:
    """A raw folder holding what the service writes, written by its own code, offline.

    One collection cycle, one enrichment cycle (weather, holidays and published
    hours) and one ride edit, as the live service runs them; every HTTP request is
    answered by ``_answer``, so nothing leaves this PC. Every dataset folder starts
    with its empty ``_schema.parquet``; ``written`` holds the files written after it.
    """
    selection = tmp_path / "parks.yml"
    selection.write_text("parks: [160]\n", encoding="utf-8")
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path / "live",
        parks_file=selection,
        park_selection_mode="yaml",
        weather_enabled=True,
        request_delay_seconds=0,
        enrichment_request_delay_seconds=0,
        max_retries=0,
        contact_email="maintainer@ridequeues.dev",
    )
    initialize_raw(settings)
    initialize_optional_raw(settings)
    before = _files(settings.raw_dir)
    with httpx.Client(transport=httpx.MockTransport(_answer)) as client:
        cycle = collect_cycle(settings, client)
        enrichment = collect_enrichment(
            settings, client, include_archive=False, include_schedules=True
        )
    assert cycle.catalogue_error is None
    assert [result.error for result in cycle.park_results] == [None]
    assert enrichment["errors"] == []
    update_ride_metadata(
        settings, 160, 16001, {"ride_type": "Coaster"}, actor="tester", reason="Offline test"
    )
    written: dict[str, set[Path]] = {}
    for path in _files(settings.raw_dir) - before:
        parts = path.relative_to(settings.raw_dir).parts
        if len(parts) > 1:  # not a lock file beside the dataset folders
            written.setdefault(parts[0], set()).add(path)
    return ServiceRaw(settings, written)


def test_layout_paths(lakehouse_settings: Settings) -> None:
    lakehouse = Lakehouse(lakehouse_settings)
    root = lakehouse_settings.data_dir / "lakehouse"
    assert lakehouse.root == root
    assert lakehouse.bronze("wait_times") == root / "bronze" / "wait_times"
    assert lakehouse.silver("wait_readings") == root / "silver" / "wait_readings"
    assert (
        lakehouse.checkpoint("wait_times", DAY) == root / "_ckpt" / "b" / "wait_times" / "20261022"
    )
    assert lakehouse.checkpoint("parks", None) == root / "_ckpt" / "b" / "parks" / "all"
    assert lakehouse.seal("wait_times", DAY) == (
        root / "_state" / "sealed" / "wait_times" / "20261022.json"
    )
    assert lakehouse.runs == root / "_runs"
    assert lakehouse.spark_dir == root / "_spark"
    # Part 3c: silver's state, a refresh's plan, the release, and its streams' checkpoints.
    assert lakehouse.silver_state == root / "_state" / "silver.json"
    assert lakehouse.silver_plan == root / "_state" / "silver_plan.json"
    assert lakehouse.silver_release == root / "silver" / "_release.json"
    assert lakehouse.silver_checkpoints == root / "_ckpt" / "s"
    # A table name becomes a folder that `reset` deletes, so it must be a plain name.
    for name in ("../raw", "wait times", "", "Wait_Times"):
        with pytest.raises(ValueError):
            lakehouse.bronze(name)


def test_layout_paths_stay_short() -> None:
    # An 80-character lakehouse root: the worktree demo's is 69 characters
    # (D:\Repos\RideQueues\.worktrees\module-3-lakehouse\data\demo\lakehouse), the live one 39.
    anchor = Path.cwd().anchor
    data_dir = Path(anchor) / ("r" * (80 - len(anchor) - len("/lakehouse")))
    lakehouse = Lakehouse(Settings(_env_file=None, data_dir=data_dir))
    assert len(str(lakehouse.root)) == 80
    # Spark's deepest checkpoint file, sources/0/..19.compact.<36-char uuid>.tmp.crc
    # (the Hadoop checksum of a temporary file) is about 67 characters; allow 110.
    spark_suffix = 110
    # The evidence folders' checkpoints and seals are named after the folders.
    names = [*SOURCES, *EVIDENCE]
    longest = max(
        [
            len(str(lakehouse.checkpoint(table, day))) + 1 + spark_suffix
            for table in names
            for day in (DAY, None)
        ]
        + [len(str(lakehouse.seal(table, DAY))) for table in names]
    )
    assert longest < 240


def test_a_second_writer_is_refused_with_the_owner(lakehouse_settings: Settings) -> None:
    lakehouse = Lakehouse(lakehouse_settings)
    owner_file = lakehouse.root / "writer.owner.json"
    with writer_lock(lakehouse, "bronze"):
        owner = json.loads(owner_file.read_text(encoding="utf-8"))
        assert owner["pid"] == os.getpid()
        assert owner["command"] == "bronze"
        assert datetime.fromisoformat(owner["started_at"]).tzinfo is not None
        refused = pytest.raises(LakehouseBusy, match=rf"\b{os.getpid()}\b.*bronze")
        with refused, writer_lock(lakehouse, "silver"):
            pass  # pragma: no cover - never entered
        assert owner_file.exists()  # the refused writer left the owner's file alone
    assert not owner_file.exists()
    # The lock is released even when the command fails, so the next writer gets in.
    with pytest.raises(RuntimeError, match="the command failed"), writer_lock(lakehouse, "silver"):
        raise RuntimeError("the command failed")
    with writer_lock(lakehouse, "maintain"):
        pass


def test_run_records_round_trip(lakehouse_settings: Settings) -> None:
    lakehouse = Lakehouse(lakehouse_settings)
    record = RunRecord.start(lakehouse, "bronze", {"since": "2026-10-01", "max_days": 3})
    assert re.fullmatch(r"\d{8}T\d{6}Z-[0-9a-f]{8}", record.run_id)
    assert record.status == "running"
    record.counts["wait_times"] = {"days": 2, "rows": 42}
    record.errors.append({"table": "parks", "error": "boom"})
    record.timings["bronze"] = 1.5
    record.peak_rss_bytes = 123_456
    record.finish("failed")
    assert record.finished_at is not None and record.duration_seconds is not None
    path = record.save()
    assert path == lakehouse.runs / f"{record.run_id}.json"
    assert RunRecord.load(path) == record
    assert json.loads(path.read_text(encoding="utf-8"))["status"] == "failed"
    assert [item.name for item in lakehouse.runs.iterdir()] == [path.name]  # no temporary left


def test_run_record_save_retries_a_busy_file(
    lakehouse_settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    # On Windows, replacing a file fails while any reader (say `lakehouse status`)
    # has it open; the save waits briefly instead of failing the whole command.
    record = RunRecord.start(Lakehouse(lakehouse_settings), "silver", {})
    real_replace = os.replace
    attempts: list[str] = []

    def busy_twice(source: Any, target: Any) -> None:
        attempts.append(str(target))
        if len(attempts) <= 2:
            raise PermissionError(13, "Access is denied", str(target))
        real_replace(source, target)

    monkeypatch.setattr(layout.os, "replace", busy_twice)
    path = record.save()
    assert len(attempts) == 3
    assert RunRecord.load(path) == record


@pytest.mark.parametrize(
    ("uri_or_path", "raw_dir", "expected"),
    [
        (  # Spark's Windows file URI
            "file:/D:/data/raw/wait_times/park_id=160/dt=2026-10-22/a.parquet",
            "D:/data/raw",
            "wait_times/park_id=160/dt=2026-10-22/a.parquet",
        ),
        (
            "file:///D:/data/raw/parks/dt=2026-10-22/b.parquet",
            "D:/data/raw",
            "parks/dt=2026-10-22/b.parquet",
        ),
        (
            "file:/home/rq/raw/parks/dt=2026-10-22/b.parquet",
            "/home/rq/raw",
            "parks/dt=2026-10-22/b.parquet",
        ),
        (
            "file:///home/rq/raw/parks/dt=2026-10-22/b.parquet",
            "/home/rq/raw/",
            "parks/dt=2026-10-22/b.parquet",
        ),
        (  # URIs percent-encode characters such as spaces
            "file:/D:/my%20data/raw/parks/dt=2026-10-22/c%20d.parquet",
            "D:/my data/raw",
            "parks/dt=2026-10-22/c d.parquet",
        ),
        (  # a Windows path, and a drive letter in the other case
            r"d:\data\raw\collection_log\park_id=4\dt=2026-10-22\e.parquet",
            r"D:\data\raw",
            "collection_log/park_id=4/dt=2026-10-22/e.parquet",
        ),
    ],
)
def test_to_raw_relative(uri_or_path: str, raw_dir: str, expected: str) -> None:
    assert to_raw_relative(uri_or_path, Path(raw_dir)) == expected


@pytest.mark.parametrize(
    "uri_or_path",
    [
        "file:/D:/data/other/a.parquet",
        "file:/D:/data/raw2/a.parquet",  # shares the root's prefix, is not inside it
        "file:/D:/data/raw/../other/a.parquet",
        "file:/D:/data/raw",
        "file:/E:/data/raw/a.parquet",
        "file://server/data/raw/a.parquet",
    ],
)
def test_to_raw_relative_rejects_paths_outside_raw(uri_or_path: str) -> None:
    with pytest.raises(ValueError):
        to_raw_relative(uri_or_path, Path("D:/data/raw"))


def test_to_raw_relative_with_real_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    file = tmp_path / "data" / "raw" / "wait_times" / "park_id=160" / "dt=2026-10-22" / "f.parquet"
    expected = "wait_times/park_id=160/dt=2026-10-22/f.parquet"
    assert to_raw_relative(file.as_uri(), tmp_path / "data" / "raw") == expected
    assert to_raw_relative(str(file), tmp_path / "data" / "raw") == expected
    # A relative data directory (`--data-dir data/demo`) is relative to the working
    # directory, as it is for Spark.
    monkeypatch.chdir(tmp_path)
    assert to_raw_relative(file.as_uri(), Path("data/raw")) == expected


def test_registry_has_every_raw_parquet_dataset() -> None:
    # (dataset folder, Arrow contract, a query per day, park_id=<N>/ above dt=<day>/)
    assert {
        table: (source.dataset, source.schema, source.per_day, source.park_partitioned)
        for table, source in SOURCES.items()
    } == {
        "wait_times": ("wait_times", WAIT_TIMES_SCHEMA, True, True),
        "collection_log": ("collection_log", COLLECTION_LOG_SCHEMA, True, True),
        "parks": ("parks", PARKS_SCHEMA, False, False),
        "park_registry": ("park_registry", PARK_REGISTRY_SCHEMA, False, False),
        "weather": ("weather", WEATHER_SCHEMA, True, True),
        "operating_hours": ("operating_hours", OPERATING_HOURS_SCHEMA, True, True),
        "cycle_log": ("cycle_log", CYCLE_LOG_SCHEMA, True, False),
        "holidays": ("holidays", HOLIDAYS_SCHEMA, False, False),
        "ride_overrides": ("ride_overrides", RIDE_OVERRIDES_SCHEMA, False, True),
    }
    # Bronze runs them in this order: first the four core silver is built from.
    assert list(SOURCES) == [
        "wait_times",
        "collection_log",
        "parks",
        "park_registry",
        "weather",
        "operating_hours",
        "cycle_log",
        "holidays",
        "ride_overrides",
    ]
    # dbt reads exactly these datasets (through compaction), so bronze lands each one.
    assert sorted(source.dataset for source in SOURCES.values()) == sorted(RAW_DATASETS)
    assert day_glob(SOURCES["wait_times"], DAY) == "wait_times/park_id=*/dt=2026-10-22"
    assert day_glob(SOURCES["cycle_log"], DAY) == "cycle_log/dt=2026-10-22"
    assert whole_glob(SOURCES["parks"]) == "parks/dt=*"
    assert whole_glob(SOURCES["ride_overrides"]) == "ride_overrides/park_id=*/dt=*"


def test_source_days_and_globs_match_the_writers(lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    # `_schema.parquet` files sit outside every `dt=` folder; no glob may match them.
    initialize_raw(settings)
    initialize_optional_raw(settings)
    written: dict[str, set[Path]] = {table: set() for table in SOURCES}
    for park_id, day in ((160, date(2026, 10, 20)), (160, DAY), (51, date(2026, 10, 21))):
        for hour in (9, 10):
            written["wait_times"].add(
                write_wait_times([], settings, park_id, _at(day, hour), f"c{hour}")
            )
    written["collection_log"].add(write_collection_log([], settings, 160, _at(DAY), "c1"))
    for day in (date(2026, 10, 21), DAY):
        written["parks"].add(write_parks([], settings, _at(day), "c1"))
    written["park_registry"].add(_write_optional(settings, "park_registry", DAY))
    # The five that stay in bronze, each in the layout its caller writes (with a
    # park folder or without): two parks' days, or two days without parks.
    for park_id, day in ((160, date(2026, 10, 20)), (51, DAY)):
        for dataset in ("weather", "operating_hours", "ride_overrides"):
            written[dataset].add(_write_optional(settings, dataset, day, park_id))
    for day in (date(2026, 10, 21), DAY):
        for dataset in ("cycle_log", "holidays"):
            written[dataset].add(_write_optional(settings, dataset, day))

    raw = settings.raw_dir
    assert source_days(raw, SOURCES["wait_times"]) == [
        date(2026, 10, 20),
        date(2026, 10, 21),
        DAY,
    ]
    assert source_days(raw, SOURCES["collection_log"]) == [DAY]
    assert source_days(raw, SOURCES["parks"]) == [date(2026, 10, 21), DAY]
    assert source_days(raw, SOURCES["park_registry"]) == [DAY]
    for table in ("weather", "operating_hours", "ride_overrides"):
        assert source_days(raw, SOURCES[table]) == [date(2026, 10, 20), DAY]
    for table in ("cycle_log", "holidays"):
        assert source_days(raw, SOURCES[table]) == [date(2026, 10, 21), DAY]
    for table, source in SOURCES.items():
        # Spark reads these globs with pathGlobFilter="*.parquet".
        assert set(raw.glob(f"{whole_glob(source)}/*.parquet")) == written[table]
        for day in source_days(raw, source):
            in_day = {path for path in written[table] if path.parent.name == f"dt={day}"}
            assert set(raw.glob(f"{day_glob(source, day)}/*.parquet")) == in_day
            # The same files, named as bronze's _source_file names them.
            assert day_files(raw, source, day) == sorted(
                to_raw_relative(str(path), raw) for path in in_day
            )


def test_every_raw_folder_is_a_bronze_source(service_raw: ServiceRaw) -> None:
    """Each top-level folder the service writes under raw is a Parquet dataset or evidence."""
    raw = service_raw.settings.raw_dir
    folders = {entry.name for entry in raw.iterdir() if entry.is_dir()}
    datasets = {source.dataset for source in SOURCES.values()}
    # The exact JSON responses, which bronze lands as bytes (part 3c).
    evidence = {source.dataset for source in EVIDENCE.values()}
    assert evidence == set(EVIDENCE) == {"evidence", "enrichment_evidence"}
    assert datasets.isdisjoint(evidence)
    assert folders == datasets | evidence
    assert set(service_raw.written) == folders  # the service wrote files into every one


def test_each_evidence_folder_reads_the_files_the_service_writes(service_raw: ServiceRaw) -> None:
    """The collector's park folders and catalogue folder, and the enrichment's host folders."""
    raw = service_raw.settings.raw_dir
    for name, source in EVIDENCE.items():
        written = service_raw.written[source.dataset]
        # Each response is a body and its metadata, both JSON.
        assert all(path.suffix == ".json" for path in written), name
        assert sum(path.name.endswith(".metadata.json") for path in written) * 2 == len(written)
        days = sorted(
            {date.fromisoformat(path.parent.name.removeprefix("dt=")) for path in written}
        )
        assert evidence_days(raw, source) == days, name
        listed = {
            file: size for day in days for file, size in evidence_files(raw, source, day).items()
        }
        assert listed == {to_raw_relative(str(path), raw): path.stat().st_size for path in written}
    queue_times = {path.parent.parent.name for path in service_raw.written["evidence"]}
    assert queue_times == {"park_id=160", "evidence"}  # a park's polls, and the catalogue
    hosts = {path.parent.parent.name for path in service_raw.written["enrichment_evidence"]}
    assert "api.open-meteo.com" in hosts


def test_each_source_reads_the_files_the_service_writes(service_raw: ServiceRaw) -> None:
    """Each writer's layout, with a park folder or without, is the one its source reads."""
    raw = service_raw.settings.raw_dir
    for table, source in SOURCES.items():
        written = service_raw.written[source.dataset]
        assert all(path.suffix == ".parquet" for path in written), table
        # Spark reads the globs with pathGlobFilter="*.parquet": every file the
        # service wrote, never the empty _schema.parquet beside the day folders.
        assert set(raw.glob(f"{whole_glob(source)}/*.parquet")) == written, table
        days = sorted(
            {date.fromisoformat(path.parent.name.removeprefix("dt=")) for path in written}
        )
        assert source_days(raw, source) == days, table
        listed = sorted(name for day in days for name in day_files(raw, source, day))
        assert listed == sorted(to_raw_relative(str(path), raw) for path in written), table


def test_source_days_of_a_missing_dataset_is_empty(tmp_path: Path) -> None:
    assert source_days(tmp_path / "raw", SOURCES["park_registry"]) == []


def test_day_files_lists_only_what_spark_reads(lakehouse_settings: Settings) -> None:
    settings = lakehouse_settings
    landed = write_wait_times([], settings, 160, _at(DAY), "c1")
    # Spark skips hidden names (a writer's temporary file) and reads *.parquet files only.
    for name in (".partial.parquet", "_hidden.parquet", "notes.txt"):
        (landed.parent / name).write_text("x", encoding="utf-8")
    (landed.parent / "folder.parquet").mkdir()
    source = SOURCES["wait_times"]
    assert day_files(settings.raw_dir, source, DAY) == [
        to_raw_relative(str(landed), settings.raw_dir)
    ]
    assert day_files(settings.raw_dir, source, date(2026, 10, 1)) == []


@pytest.mark.spark
@pytest.mark.parametrize("name", sorted(CONTRACTS))
def test_every_contract_schema_converts(name: str) -> None:
    import_or_skip("pyspark", "spark")
    schema = CONTRACTS[name]
    converted = arrow_to_spark(schema)
    assert [field.name for field in converted.fields] == schema.names
    assert [field.dataType.simpleString() for field in converted.fields] == [
        SPARK_NAMES[str(field.type)] for field in schema
    ]
    assert all(field.nullable for field in converted.fields)


@pytest.mark.spark
@pytest.mark.parametrize(
    "arrow_type",
    [pa.int32(), pa.timestamp("us"), pa.timestamp("ns", tz="UTC"), pa.list_(pa.int64())],
)
def test_an_unknown_arrow_type_raises(arrow_type: pa.DataType) -> None:
    import_or_skip("pyspark", "spark")
    with pytest.raises(TypeError, match="odd_column"):
        arrow_to_spark(pa.schema([("park_id", pa.int64()), ("odd_column", arrow_type)]))
