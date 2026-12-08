"""Bronze for the JSON evidence: the exact HTTP response bodies and their metadata, as bytes.

Part 3c-B (spec Section 3). The collector and the enrichment jobs save every HTTP
response they get, byte for byte, beside a ``.metadata.json`` file describing the
request; bronze lands each file as one row of ``evidence_bodies`` or
``evidence_metadata``. The fixtures are written by the service's own writers:
``write_evidence``, as the collector calls it, for Queue-Times bodies and the
park catalogue, and the enrichment client's ``_fetch``, answered offline, for the
weather API. The enrichment client takes its day folder from the clock, so its
files land in today's folder. ``lakehouse check`` pairs each body with its metadata
and holds each poll against bronze ``wait_times`` and ``collection_log``, whose
fixtures come from the service's parser and writers too.

The tests without the ``spark`` marker (the folder layouts, the plans, an
isolated run's plan and ``reset``) start no Java virtual machine.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import httpx
import pytest

from ridequeues import cli
from ridequeues.config import Settings
from ridequeues.enrichment import FORECAST_URL, _fetch
from ridequeues.ingestion.parsing import parse_wait_times
from ridequeues.ingestion.storage import write_collection_log, write_evidence, write_wait_times
from ridequeues.lakehouse import duckdb_delta, evidence, supervisor
from ridequeues.lakehouse.bronze import plan_queries, run_bronze
from ridequeues.lakehouse.layout import Lakehouse, to_raw_relative, write_json
from ridequeues.lakehouse.maintenance import bronze_tables, check, layer_tables
from ridequeues.lakehouse.sources import (
    EVIDENCE,
    EVIDENCE_TABLES,
    SOURCES,
    evidence_day_glob,
    evidence_days,
    evidence_files,
)

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

DAY = date(2026, 10, 15)
LATER = DAY + timedelta(days=5)  # as "today": DAY is old enough to seal
PARKS = (160, 51)
QUEUE_TIMES = EVIDENCE["evidence"]
ENRICHMENT = EVIDENCE["enrichment_evidence"]
# One ride, as Queue-Times lists a park's wait times.
WAITS = {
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
                    "last_updated": "2026-10-15T11:59:00.000Z",
                }
            ],
        }
    ],
    "rides": [],
}
CATALOGUE = b'[{"id": 1, "name": "Operator", "parks": []}]'
# A body that is not valid UTF-8: an "e" with an acute accent in Latin-1, not UTF-8.
NOT_UTF8 = b'{"lands": [], "rides": [], "note": "caf\xe9"}'
# How it reads as text: the byte that is not UTF-8 replaced by U+FFFD.
NOT_UTF8_TEXT = '{"lands": [], "rides": [], "note": "caf�"}'
# WAITS' ride, and how bronze parses it: its fields typed, last_updated a UTC timestamp.
RIDE = WAITS["lands"][0]["rides"][0]
PARSED_RIDE = {
    "id": 16001,
    "name": "Ride",
    "is_open": True,
    "wait_time": 5,
    "last_updated": datetime(2026, 10, 15, 11, 59, tzinfo=UTC),
}
# Two listings, each a row of bronze wait_times: WAITS' ride in its land, and a ride in no land.
TWO_RIDES = {"lands": WAITS["lands"], "rides": [{**RIDE, "id": 16002, "name": "Other ride"}]}


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    """The test's own data directory; the enrichment client does not wait between requests."""
    return Settings(_env_file=None, data_dir=tmp_path / "data", enrichment_request_delay_seconds=0)


def _at(day: date, minute: int = 0) -> datetime:
    # With microseconds, as the collector's clock gives them.
    return datetime(day.year, day.month, day.day, 12, minute, 0, 123456, tzinfo=UTC)


def _cycle(day: date, minute: int) -> str:
    """The collection cycle polling at that minute: each park is polled once per cycle."""
    return f"c{day:%Y%m%d}{minute:02d}"


def _land(
    settings: Settings,
    park_id: int | None,
    day: date = DAY,
    *,
    minute: int = 0,
    body: bytes | None = None,
    status: int = 200,
    attempt: int = 1,
    recorded: str | None = None,
) -> tuple[Path, Path]:
    """One response of a poll, saved as the collector saves it: the body and its metadata.

    ``park_id`` None is the park catalogue (``parks.json``), which sits in no park
    folder. The metadata has the collector's keys, with the body's sha256 unless
    ``recorded`` gives another. Returns the two files' paths.
    """
    content = json.dumps(WAITS).encode("utf-8") if body is None else body
    observed = _at(day, minute)
    cycle = _cycle(day, minute)
    url = (
        "https://queue-times.com/parks.json"
        if park_id is None
        else f"https://queue-times.com/parks/{park_id}/queue_times.json"
    )
    metadata = {
        "url": url,
        "cycle_id": cycle,
        "park_id": park_id,
        "attempt": attempt,
        # Python leaves out the microseconds when there are none: both forms must parse.
        "requested_at": (observed - timedelta(microseconds=123456)).isoformat(),
        "observed_at": observed.isoformat(),
        "http_status": status,
        "headers": {"content-type": "application/json; charset=utf-8", "x-cache": "HIT"},
        "sha256": hashlib.sha256(content).hexdigest() if recorded is None else recorded,
    }
    path = write_evidence(content, metadata, settings, observed, cycle, park_id)
    return path, path.with_suffix(".metadata.json")


def _log(
    settings: Settings,
    park_id: int,
    day: date,
    *,
    minute: int = 0,
    status: int | None = 200,
    rides: int = 0,
    error: str | None = None,
    demo: bool = False,
) -> None:
    """A poll's row in the collection log, which the collector writes once the poll is over."""
    observed = _at(day, minute)
    row = {
        "cycle_id": _cycle(day, minute),
        "park_id": park_id,
        "observed_at": observed,
        "http_status": status,
        "ride_count": rides,
        "duration_ms": 250.0,
        "error": error,
        "is_demo": demo,
    }
    write_collection_log([row], settings, park_id, observed, _cycle(day, minute))


def _poll(
    settings: Settings,
    park_id: int,
    day: date,
    *,
    minute: int = 0,
    waits: dict[str, Any] = WAITS,
    retried: bool = False,
    lost: int = 0,
) -> tuple[Path, Path]:
    """A poll answered with ``waits``, as the collector makes it: evidence, wait times, log.

    ``retried``: a first attempt was answered 503, with an empty body. The wait
    times are the answer's rides as the service parses them, less the last
    ``lost`` of them. Returns the answer's body and metadata.
    """
    if retried:
        _land(settings, park_id, day, minute=minute, body=b"", status=503)
    content = json.dumps(waits).encode("utf-8")
    answer = _land(settings, park_id, day, minute=minute, body=content, attempt=2 if retried else 1)
    observed, cycle = _at(day, minute), _cycle(day, minute)
    rows = parse_wait_times(waits, park_id, observed, cycle)
    write_wait_times(rows[: len(rows) - lost], settings, park_id, observed, cycle)
    _log(settings, park_id, day, minute=minute, rides=len(rows))
    return answer


def _land_weather(settings: Settings) -> tuple[Path, Path]:
    """One weather response, saved by the enrichment client as it fetches it, offline."""
    folder = settings.raw_dir / "enrichment_evidence" / "api.open-meteo.com"
    before = set(folder.rglob("*.json"))

    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"latitude": 51.65, "longitude": 5.05, "hourly": {}})

    with httpx.Client(transport=httpx.MockTransport(answer)) as client:
        _fetch(settings, client, FORECAST_URL, {"latitude": 51.65, "longitude": 5.05})
    (metadata,) = [path for path in set(folder.rglob("*.json")) - before if _is_metadata(path)]
    return metadata.with_name(metadata.name.replace(".metadata.json", ".json")), metadata


def _is_metadata(path: Path) -> bool:
    return path.name.endswith(".metadata.json")


def _day_of(path: Path) -> date:
    """The day of the ``dt=`` folder a raw file sits in."""
    return date.fromisoformat(path.parent.name.removeprefix("dt="))


def _relative(settings: Settings, path: Path) -> str:
    return to_raw_relative(str(path), settings.raw_dir)


def _table(spark: SparkSession, settings: Settings, name: str) -> DataFrame:
    return spark.read.format("delta").load(Lakehouse(settings).bronze(name).as_posix())


def _by_file(spark: SparkSession, settings: Settings, name: str) -> dict[str, Any]:
    """An evidence table's rows by ``_source_file``; each raw file must land once."""
    rows = _table(spark, settings, name).collect()
    by_file = {row["_source_file"]: row for row in rows}
    assert len(by_file) == len(rows), f"a raw file landed twice in {name}"
    return by_file


def _duckdb(table: Path, query: str) -> list[tuple[Any, ...]]:
    """Run ``query`` on a Delta table read by DuckDB's delta extension (``{table}``)."""
    with duckdb.connect() as db:
        # Keep DuckDB small: this PC's memory is shared with the live service.
        db.execute("SET memory_limit = '512MB'")
        db.execute("SET threads = 2")
        duckdb_delta.load(db)  # the spark fixture installed it, as `lakehouse setup` does
        return db.execute(query.format(table="delta_scan(?)"), [table.as_posix()]).fetchall()


def _latest_version(spark: SparkSession, table: Path) -> int:
    row = spark.sql(f"DESCRIBE HISTORY delta.`{table.as_posix()}` LIMIT 1").first()
    assert row is not None
    return int(row["version"])


def _polls(settings: Settings, bodies: dict[str, Any]) -> dict[str, Path]:
    """Each body as one poll of park 160, a minute apart: the body files, by label.

    A body is the bytes to save, or a value to save as JSON.
    """
    return {
        label: _land(
            settings,
            160,
            minute=minute,
            body=body if isinstance(body, bytes) else json.dumps(body).encode("utf-8"),
        )[0]
        for minute, (label, body) in enumerate(bodies.items())
    }


def _rides(parsed: Any) -> list[dict[str, Any]]:
    """A parsed body's rides, land by land and then those in no land, ``last_updated`` in UTC."""
    listed = [ride for land in parsed["lands"] for ride in land["rides"]] + list(parsed["rides"])
    rides = []
    for ride in listed:
        fields = ride.asDict()
        if fields["last_updated"] is not None:
            # Spark hands timestamps to Python in this computer's time zone, without saying so.
            fields["last_updated"] = fields["last_updated"].astimezone(UTC)
        rides.append(fields)
    return rides


# --- layouts and plans, without Spark --------------------------------------------------


def test_each_evidence_folder_finds_its_days_and_files(settings: Settings) -> None:
    """Both layouts: park folders beside the catalogue's own day folders, and host folders."""
    raw = settings.raw_dir
    earlier = DAY - timedelta(days=1)
    written: dict[date, list[Path]] = {
        DAY: [*_land(settings, 160), *_land(settings, 51), *_land(settings, None)],
        earlier: list(_land(settings, None, earlier)),  # a day with the catalogue alone
    }
    empty = _land(settings, 160, minute=5, body=b"", status=503)
    written[DAY] += empty
    # What Spark never reads: a writer's temporary file, a hidden name, another kind.
    day_folder = empty[0].parent
    for name in (".0a1b2c.tmp", "_hidden.json", "notes.txt"):
        (day_folder / name).write_bytes(b"{}")
    weather = _land_weather(settings)
    today = _day_of(weather[0])

    assert evidence_day_glob(QUEUE_TIMES, DAY) == "evidence/{park_id=*/dt=2026-10-15,dt=2026-10-15}"
    assert evidence_day_glob(ENRICHMENT, DAY) == "enrichment_evidence/*/dt=2026-10-15"
    assert evidence_days(raw, QUEUE_TIMES) == [earlier, DAY]
    assert evidence_days(raw, ENRICHMENT) == [today]
    for day, paths in written.items():
        assert evidence_files(raw, QUEUE_TIMES, day) == {
            _relative(settings, path): path.stat().st_size for path in sorted(paths)
        }
    assert evidence_files(raw, QUEUE_TIMES, DAY)[_relative(settings, empty[0])] == 0
    assert evidence_files(raw, ENRICHMENT, today) == {
        _relative(settings, path): path.stat().st_size for path in sorted(weather)
    }
    assert evidence_files(raw, ENRICHMENT, DAY) == {}

    # Bronze plans a query per folder and day, after the Parquet datasets.
    assert plan_queries(settings, tables=["enrichment_evidence", "wait_times", "evidence"]) == [
        ("evidence", earlier),
        ("evidence", DAY),
        ("enrichment_evidence", today),
    ]
    write_json(Lakehouse(settings).seal("evidence", earlier), {"files": 2})
    assert plan_queries(settings, tables=["evidence"]) == [("evidence", DAY)]
    assert plan_queries(settings, tables=["evidence"], reopen=[earlier]) == [
        ("evidence", earlier),
        ("evidence", DAY),
    ]
    # Bronze's default stays the nine Parquet datasets, and so does the command's: the
    # evidence lands only when named. Every table of the layer is reset's default.
    assert plan_queries(settings) == []
    assert bronze_tables(None) == list(SOURCES)
    assert bronze_tables(["evidence", "parks"]) == ["parks", "evidence"]
    assert layer_tables("bronze", None) == [*SOURCES, *EVIDENCE]
    with pytest.raises(ValueError, match="evidence_bodies"):
        bronze_tables(["evidence_bodies"])  # a table, not a raw folder


def test_an_isolated_bronze_run_plans_the_evidence_days_last(settings: Settings) -> None:
    """The parent's plan and printout; the compaction manifest knows no evidence."""
    poll = _land(settings, 160)
    manifest = settings.data_dir / supervisor.MANIFEST
    manifest.parent.mkdir(parents=True)
    with sqlite3.connect(manifest) as connection:
        connection.execute("CREATE TABLE source_files (path TEXT PRIMARY KEY, dataset TEXT)")
        connection.execute(
            "INSERT INTO source_files VALUES (?, 'wait_times')",
            [f"wait_times/park_id=160/dt={DAY}/a.parquet"],
        )
    (settings.raw_dir / "wait_times" / "park_id=160" / f"dt={DAY}").mkdir(parents=True)

    units = supervisor.plan(settings, "bronze", tables=bronze_tables(["evidence", "wait_times"]))
    assert units == [
        supervisor.Unit("bronze", "wait_times", DAY),
        supervisor.Unit("bronze", "evidence", DAY),
    ]
    files = supervisor.manifest_files(settings, units)
    assert files == {"wait_times": 1}
    isolation = supervisor.describe(settings, units, files, None)
    assert isolation["plan"]["bronze"]["wait_times"]["files"] == 1
    assert isolation["plan"]["bronze"]["evidence"] == {
        "days": {"count": 1, "ranges": [str(DAY)]},
        "files": None,
    }
    assert f"bronze.evidence: 1 day ({DAY}), files not known" in supervisor.plan_text(
        "bronze", isolation
    )
    # Plain `bronze`, as the command plans it, and `run` land the nine Parquet datasets, so
    # neither starts the evidence backfill, which runs last (3c spec Section 6).
    for command, tables in (("bronze", bronze_tables(None)), ("run", None)):
        planned = supervisor.plan(settings, command, tables=tables)
        bronze_units = [unit for unit in planned if unit.layer == "bronze"]
        assert bronze_units == [supervisor.Unit("bronze", "wait_times", DAY)], command
    assert poll[0].exists()


def test_a_reset_of_either_evidence_folder_resets_both(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Both folders land in the same two tables, so their tables, checkpoints and seals go together."""
    monkeypatch.chdir(tmp_path)  # a folder without a .env file
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    settings.data_dir.mkdir()
    (settings.data_dir / "demo.json").write_text("{}", encoding="utf-8")
    lakehouse = Lakehouse(settings)
    pieces = [lakehouse.bronze(table) for table in EVIDENCE_TABLES]
    for path in pieces:
        (path / "_delta_log").mkdir(parents=True)
    for dataset in EVIDENCE:
        checkpoint = lakehouse.checkpoint(dataset, DAY)
        (checkpoint / "offsets").mkdir(parents=True)
        write_json(lakehouse.seal(dataset, DAY), {"files": 1})
        pieces += [lakehouse.checkpoints(dataset), lakehouse.seals(dataset)]
    (lakehouse.bronze("wait_times") / "_delta_log").mkdir(parents=True)

    def run(*args: str) -> tuple[int, dict[str, Any]]:
        code = cli.main(["--data-dir", str(settings.data_dir), "lakehouse", *args])
        printed: dict[str, Any] = json.loads(capsys.readouterr().out)
        return code, printed

    code, listing = run(
        "reset", "--layer", "bronze", "--dataset", "enrichment_evidence", "--dry-run"
    )
    assert code == 0
    assert sorted(listing["paths"]) == sorted(str(path) for path in pieces)

    code, record = run("reset", "--layer", "bronze", "--dataset", "enrichment_evidence")
    assert (code, record["status"]) == (0, "succeeded")
    assert sorted(record["counts"]["reset"]["removed"]) == sorted(str(path) for path in pieces)
    assert not any(path.exists() for path in pieces)
    assert lakehouse.bronze("wait_times").exists()  # the Parquet datasets are untouched


# --- bronze on Spark -------------------------------------------------------------------


@pytest.mark.spark
def test_every_response_lands_once_as_checksummed_bytes(
    spark: SparkSession, settings: Settings
) -> None:
    """Queue-Times bodies, the catalogue and an enrichment response in one bronze run."""
    waits = {park: _land(settings, park) for park in PARKS}
    catalogue = _land(settings, None, body=CATALOGUE)
    odd = _land(settings, 160, minute=5, body=NOT_UTF8)
    empty = _land(settings, 51, minute=5, body=b"", status=503)  # an empty error body
    weather = _land_weather(settings)
    today = _day_of(weather[0])
    bodies = [waits[160][0], waits[51][0], catalogue[0], odd[0], weather[0]]  # not empty[0]
    metadata = [pair[1] for pair in (*waits.values(), catalogue, odd, empty, weather)]

    # As "today", DAY keeps both days open.
    report = run_bronze(settings, spark, tables=list(EVIDENCE), today=DAY)
    assert report.failures == []
    # One query per folder and day: one glob reads the park folders and the catalogue's.
    assert [(query.table, query.day) for query in report.queries] == [
        ("evidence", DAY),
        ("enrichment_evidence", today),
    ]
    assert (report.rows("evidence"), report.rows("enrichment_evidence")) == (9, 2)
    assert report.sealed == []

    landed_bodies = _by_file(spark, settings, "evidence_bodies")
    landed_metadata = _by_file(spark, settings, "evidence_metadata")
    # An empty body lands no row (Spark reads no empty file); its metadata does.
    assert set(landed_bodies) == {_relative(settings, path) for path in bodies}
    assert set(landed_metadata) == {_relative(settings, path) for path in metadata}
    for path in (*bodies, *metadata):
        landed = landed_metadata if _is_metadata(path) else landed_bodies
        row = landed[_relative(settings, path)]
        content = path.read_bytes()
        assert row["sha256"] == hashlib.sha256(content).hexdigest(), path
        assert row["length"] == len(content)
        assert row["_source_day"] == _day_of(path)
        assert abs(row["_source_modified_at"].timestamp() - path.stat().st_mtime) < 1
        assert row["_ingested_at"] is not None
    # park_id from the park folder, host from the enrichment folder.
    assert {name: (row["park_id"], row["host"]) for name, row in landed_bodies.items()} == {
        _relative(settings, waits[160][0]): (160, None),
        _relative(settings, waits[51][0]): (51, None),
        _relative(settings, odd[0]): (160, None),
        _relative(settings, catalogue[0]): (None, None),
        _relative(settings, weather[0]): (None, "api.open-meteo.com"),
    }
    assert landed_metadata[_relative(settings, empty[1])]["park_id"] == 51
    assert landed_metadata[_relative(settings, weather[1])]["host"] == "api.open-meteo.com"
    # A body that is valid UTF-8 is its text; any other also keeps its bytes.
    for path in bodies:
        row = landed_bodies[_relative(settings, path)]
        if path == odd[0]:
            assert (row["body"], row["body_is_exact"]) == (NOT_UTF8_TEXT, False)
            assert bytes(row["content"]) == NOT_UTF8
        else:
            text = path.read_bytes().decode("utf-8")
            assert (row["body"], row["body_is_exact"], row["content"]) == (text, True, None)
    assert set(landed_bodies[_relative(settings, odd[0])].asDict()) == {
        "park_id",
        "host",
        "sha256",
        "length",
        "body",
        "body_is_exact",
        "content",
        "_parse_error",
        "parsed",
        "_rescued_data",
        "_source_file",
        "_source_modified_at",
        "_ingested_at",
        "_source_day",
    }

    # The metadata as text, and parsed with the collector's keys.
    for path in metadata:
        row = landed_metadata[_relative(settings, path)]
        text = path.read_bytes().decode("utf-8")
        assert (row["text"], row["text_is_exact"], row["content"]) == (text, True, None)
    parsed = landed_metadata[_relative(settings, waits[160][1])]["parsed"]
    recorded = json.loads(waits[160][1].read_text(encoding="utf-8"))
    for key in ("url", "cycle_id", "park_id", "attempt", "http_status", "sha256", "headers"):
        assert parsed[key] == recorded[key], key
    for key in ("requested_at", "observed_at"):
        assert parsed[key].timestamp() == datetime.fromisoformat(recorded[key]).timestamp()
    # Its checksum is the body's, which check compares (part 3c, T3).
    assert parsed["sha256"] == landed_bodies[_relative(settings, waits[160][0])]["sha256"]
    gone = landed_metadata[_relative(settings, empty[1])]["parsed"]
    assert (gone["http_status"], gone["sha256"]) == (503, hashlib.sha256(b"").hexdigest())
    # The enrichment client records four of the keys.
    fetched = landed_metadata[_relative(settings, weather[1])]["parsed"]
    assert fetched["url"].startswith(FORECAST_URL)
    assert (fetched["http_status"], fetched["sha256"]) == (
        200,
        hashlib.sha256(weather[0].read_bytes()).hexdigest(),
    )
    assert fetched["observed_at"] is not None
    assert [fetched[key] for key in ("cycle_id", "park_id", "attempt", "headers")] == [None] * 4

    # DuckDB reads both tables: every text is valid UTF-8, and the odd body's bytes come back.
    lakehouse = Lakehouse(settings)
    read = _duckdb(
        lakehouse.bronze("evidence_bodies"), "SELECT _source_file, body, content FROM {table}"
    )
    assert len(read) == len(bodies)
    by_file = {name: (body, content) for name, body, content in read}
    assert by_file[_relative(settings, odd[0])] == (NOT_UTF8_TEXT, NOT_UTF8)
    assert by_file[_relative(settings, catalogue[0])] == (CATALOGUE.decode("utf-8"), None)
    assert _duckdb(
        lakehouse.bronze("evidence_metadata"),
        "SELECT count(*), count(parsed.sha256), count(parsed.headers) FROM {table}",
    ) == [(len(metadata), len(metadata), len(metadata) - 1)]

    # Each day's checkpoint remembers its files: a rerun lands nothing.
    again = run_bronze(settings, spark, tables=list(EVIDENCE), today=DAY)
    assert again.failures == []
    assert again.rows("evidence") == again.rows("enrichment_evidence") == 0
    assert _table(spark, settings, "evidence_bodies").count() == len(bodies)
    assert _table(spark, settings, "evidence_metadata").count() == len(metadata)


@pytest.mark.spark
def test_source_file_is_relative_to_raw_whatever_its_folders_are_named(
    spark: SparkSession, tmp_path: Path
) -> None:
    """A space and a percent sign in the raw folder's path; Spark's file URIs encode both."""
    settings = Settings(_env_file=None, data_dir=tmp_path / "data 100%")
    poll = _land(settings, 160)

    report = run_bronze(settings, spark, tables=["evidence"], today=DAY)
    assert report.failures == []
    landed = {
        row["_source_file"]
        for name in EVIDENCE_TABLES
        for row in _table(spark, settings, name).select("_source_file").collect()
    }
    assert landed == {_relative(settings, path) for path in poll}


@pytest.mark.spark
def test_a_batch_stopped_between_its_two_appends_lands_each_file_once(
    spark: SparkSession, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A real stream fails after appending the bodies; restarted, Delta skips that append."""
    landed = [path for park in PARKS for path in _land(settings, park)]
    real_append = evidence._append
    appends: list[tuple[str, str, int]] = []

    def stop_after_the_first(rows: DataFrame, table: Path, app: str, batch_id: int) -> None:
        real_append(rows, table, app, batch_id)
        appends.append((table.name, app, batch_id))
        if len(appends) == 1:
            raise RuntimeError("Stopped between the two appends")

    monkeypatch.setattr(evidence, "_append", stop_after_the_first)
    report = run_bronze(settings, spark, tables=["evidence"], today=DAY)
    assert [(failure.table, failure.day) for failure in report.failures] == [("evidence", DAY)]
    # The run record names the error the batch function raised, not only Spark's wrapper.
    assert "RuntimeError: Stopped between the two appends" in (report.failures[0].error or "")
    lakehouse = Lakehouse(settings)
    assert _table(spark, settings, "evidence_bodies").count() == len(PARKS)  # the bodies landed
    assert not (lakehouse.bronze("evidence_metadata") / "_delta_log").exists()  # not the rest

    # The next run restarts the query on the same checkpoint: Spark runs batch 0 again.
    report = run_bronze(settings, spark, tables=["evidence"], today=DAY)
    assert report.failures == []
    # Both runs appended with the query's id, which its checkpoint keeps, and the batch id.
    query = json.loads((lakehouse.checkpoint("evidence", DAY) / "metadata").read_text())
    assert appends == [
        ("evidence_bodies", query["id"], 0),
        ("evidence_bodies", query["id"], 0),
        ("evidence_metadata", query["id"], 0),
    ]
    # Delta skipped the second bodies append: the table still has its first commit only.
    assert _latest_version(spark, lakehouse.bronze("evidence_bodies")) == 0
    names = {_relative(settings, path) for path in landed}
    assert (
        set(_by_file(spark, settings, "evidence_bodies"))
        | set(_by_file(spark, settings, "evidence_metadata"))
        == names
    )


@pytest.mark.spark
def test_an_old_day_is_sealed_once_each_file_with_bytes_landed(
    spark: SparkSession, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An empty body lands no row, and its day still seals; a file that missed the query does not.

    The seal reconciles the empty files through their metadata, as the open-day
    ledger does, and records those nothing accounts for, for ``check``.
    """
    lakehouse = Lakehouse(settings)
    _land(settings, 160)
    _land(settings, 51, body=b"", status=503)
    # An empty body whose metadata was never saved: no metadata accounts for it.
    unaccounted, its_metadata = _land(settings, 160, minute=10, body=b"", status=503)
    its_metadata.unlink()
    # A poll lands after the query listed the folder, before the seal counts it.
    late: list[Path] = []
    real_seal = evidence._seal

    def seal_after_a_late_poll(*args: Any) -> None:
        if not late:
            late.extend(_land(settings, 160, minute=30))
        real_seal(*args)

    monkeypatch.setattr(evidence, "_seal", seal_after_a_late_poll)
    report = run_bronze(settings, spark, tables=["evidence"], today=LATER)
    assert report.sealed == []
    [failure] = report.failures
    assert "2 raw files with bytes are not in bronze" in (failure.error or "")
    assert _relative(settings, late[0]) in (failure.error or "")
    assert not lakehouse.seal("evidence", DAY).exists()

    # Left open, the day takes the late poll next time and is sealed.
    monkeypatch.undo()
    report = run_bronze(settings, spark, tables=["evidence"], today=LATER)
    assert (report.failures, report.sealed, report.rows("evidence")) == (
        [],
        [("evidence", DAY)],
        2,
    )
    marker = json.loads(lakehouse.seal("evidence", DAY).read_text(encoding="utf-8"))
    # Seven files: five with bytes, each one row, and two empty bodies, one of them
    # accounted for by its metadata.
    assert (marker["files"], marker["empty_files"]) == (5, 2)
    assert (marker["rows"], marker["distinct_source_files"]) == (5, 5)
    assert marker["unaccounted_empty_files"] == 1
    assert marker["unaccounted_examples"] == [_relative(settings, unaccounted)]
    assert datetime.fromisoformat(marker["sealed_at"]).tzinfo is not None

    # A sealed day is skipped; a poll landing in it waits for --reopen.
    _land(settings, 51, minute=45)
    assert run_bronze(settings, spark, tables=["evidence"], today=LATER).queries == []
    report = run_bronze(settings, spark, tables=["evidence"], today=LATER, reopen=[DAY])
    assert (report.reopened, report.sealed, report.rows("evidence")) == (
        [("evidence", DAY)],
        [("evidence", DAY)],
        2,
    )
    assert json.loads(lakehouse.seal("evidence", DAY).read_text(encoding="utf-8"))["files"] == 7


@pytest.mark.spark
def test_the_bronze_command_lands_the_evidence_only_when_named(
    spark: SparkSession,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Plain ``bronze`` lands the nine Parquet datasets: the evidence's backfill runs last."""
    monkeypatch.chdir(tmp_path)  # a folder without a .env file
    settings = Settings(_env_file=None, data_dir=tmp_path / "data")
    _land(settings, 160)
    (settings.data_dir / "demo.json").write_text("{}", encoding="utf-8")

    def bronze(*args: str) -> tuple[int, dict[str, Any]]:
        code = cli.main(["--data-dir", str(settings.data_dir), "lakehouse", "bronze", *args])
        printed: dict[str, Any] = json.loads(capsys.readouterr().out)
        return code, printed

    code, record = bronze()
    assert (code, record["errors"]) == (0, [])
    assert list(record["counts"]["bronze"]) == list(SOURCES)  # the nine datasets only
    assert not Lakehouse(settings).bronze("evidence_bodies").exists()

    # --dataset picks an evidence folder like any dataset, after the Parquet ones named with it.
    code, record = bronze("--dataset", "evidence", "--dataset", "wait_times")
    assert (code, record["errors"]) == (0, [])
    counts = record["counts"]["bronze"]
    assert list(counts) == ["wait_times", "evidence"]
    assert (counts["evidence"]["queries"], counts["evidence"]["rows"]) == (1, 2)
    assert counts["evidence"]["days"] == {str(DAY): 2}


# --- a park's wait times, parsed -------------------------------------------------------


@pytest.mark.spark
def test_a_park_s_wait_times_are_parsed_and_unknown_top_level_keys_kept(
    spark: SparkSession, settings: Settings
) -> None:
    """Rescued keys keep their JSON types; a retyped ride field is flagged, an added one is not."""
    polls = _polls(
        settings,
        {
            "listed": WAITS,
            "extra": {**WAITS, "extra": 5, "extra_s": "5", "meta": {"a": [1, 2.5]}},
            "retyped": {"lands": [], "rides": [{**RIDE, "wait_time": "five"}]},
            "added": {"lands": [], "rides": [{**RIDE, "single_rider_wait": 10}]},
        },
    )
    catalogue = _land(settings, None, body=CATALOGUE)[0]
    weather = _land_weather(settings)[0]

    report = run_bronze(settings, spark, tables=list(EVIDENCE), today=DAY)
    assert report.failures == []
    landed = _by_file(spark, settings, "evidence_bodies")
    rows = {label: landed[_relative(settings, path)] for label, path in polls.items()}

    # A body as Queue-Times lists it: the fields the service reads, typed, and nothing else.
    listed = rows["listed"]
    assert (listed["_parse_error"], listed["_rescued_data"]) == (False, None)
    assert listed["parsed"]["_corrupt_record"] is None
    assert [(land["id"], land["name"]) for land in listed["parsed"]["lands"]] == [(1, "Land")]
    assert _rides(listed["parsed"]) == [PARSED_RIDE]

    # Top-level keys outside the schema are kept as one JSON object, each with its JSON type:
    # the comparison fails if 5 came back as "5", or "5" as 5.
    extra = rows["extra"]
    assert extra["_parse_error"] is False
    assert json.loads(extra["_rescued_data"]) == {
        "extra": 5,
        "extra_s": "5",
        "meta": {"a": [1, 2.5]},
    }
    assert extra["parsed"]["_corrupt_record"] is None
    assert _rides(extra["parsed"]) == [PARSED_RIDE]

    # A ride field whose value does not fit its type reads as NULL, and the body is flagged:
    # _corrupt_record holds all of it.
    retyped = rows["retyped"]
    assert (retyped["_parse_error"], retyped["_rescued_data"]) == (False, None)
    assert retyped["parsed"]["_corrupt_record"] == polls["retyped"].read_bytes().decode("utf-8")
    assert _rides(retyped["parsed"]) == [{**PARSED_RIDE, "wait_time": None}]

    # The known limit: a ride field the schema does not declare is dropped, and nothing says
    # so. Bronze wait_times keeps it, in each ride's payload_json.
    added = rows["added"]
    assert (added["_parse_error"], added["_rescued_data"]) == (False, None)
    assert added["parsed"]["_corrupt_record"] is None
    assert _rides(added["parsed"]) == [PARSED_RIDE]

    # Only a park's wait times are parsed: not the catalogue, not an enrichment API's body.
    for path in (catalogue, weather):
        row = landed[_relative(settings, path)]
        assert (row["_parse_error"], row["parsed"], row["_rescued_data"]) == (None, None, None)

    # DuckDB reads the parsed struct, down to a ride's wait, and the rescued keys.
    assert _duckdb(
        Lakehouse(settings).bronze("evidence_bodies"),
        "SELECT count(parsed), count(parsed._corrupt_record), count(_rescued_data), "
        "max(parsed.lands[1].rides[1].wait_time) FROM {table}",
    ) == [(4, 1, 1, 5)]


@pytest.mark.spark
def test_a_wait_time_body_that_is_not_one_json_object_is_a_parse_error(
    spark: SparkSession, settings: Settings
) -> None:
    """HTML, a top-level array, null, truncated JSON and a repeated key: nothing is parsed."""
    polls = _polls(
        settings,
        {
            "html": b"<html><body>502 Bad Gateway</body></html>",
            # Valid JSON, but not one object: try_parse_json alone would take these two.
            "array": [{"id": 1, "name": "Land", "rides": []}],
            "null": None,
            "truncated": json.dumps(WAITS).encode("utf-8")[:40],
            # Strict JSON refuses a key given twice (documented): from_json would read this
            # body, and rescue both "extra" keys.
            "repeated": b'{"lands": [], "rides": [], "extra": 1, "extra": 2}',
        },
    )

    report = run_bronze(settings, spark, tables=["evidence"], today=DAY)
    assert report.failures == []
    landed = _by_file(spark, settings, "evidence_bodies")
    for label, path in polls.items():
        row = landed[_relative(settings, path)]
        parse = (row["_parse_error"], row["parsed"], row["_rescued_data"])
        assert parse == (True, None, None), label
        assert row["body"] == path.read_bytes().decode("utf-8"), label  # the evidence, as text


# --- check: checksums, pairs, the ledger and ride counts -------------------------------


@pytest.mark.spark
def test_check_reconciles_the_evidence_and_names_each_problem(
    spark: SparkSession, settings: Settings
) -> None:
    """A clean dataset has no problem; each kind of damage gives its own code, on its day.

    With LATER as today, DAY is sealed and LATER open. Polls are made as the
    collector makes them: each attempt's evidence, then the answer's wait times and
    the poll's row in the collection log.
    """
    # Clean. A retried poll is counted on its 200 answer, and the empty body of its
    # 503 attempt is accounted for by its metadata, on a sealed day and an open one.
    _poll(settings, 160, DAY)
    _poll(settings, 51, DAY, waits=TWO_RIDES, retried=True)
    _land(settings, None, DAY, body=CATALOGUE)
    # A poll that failed is not counted, whatever its body lists: here WAITS' ride.
    _land(settings, 51, DAY, minute=5, status=503)
    _log(settings, 51, DAY, minute=5, status=503, error="CollectionRequestError: HTTP 503")
    _poll(settings, 160, LATER, retried=True)
    removed = _poll(settings, 51, LATER)[0]  # leaves raw at the end
    _land(settings, 51, LATER, minute=5, body=b"", status=503)
    _log(settings, 51, LATER, minute=5, status=503, error="CollectionRequestError: HTTP 503")
    # Polls without evidence: one that timed out, and a demo poll, which was never made.
    _log(settings, 160, LATER, minute=10, status=None, error="ReadTimeout: timed out")
    _log(settings, 160, LATER, minute=15, demo=True)
    weather = _land_weather(settings)[0]
    datasets = ["wait_times", "collection_log", *EVIDENCE]
    assert run_bronze(settings, spark, tables=datasets, today=LATER).failures == []
    assert check(settings, spark).problems == []

    # Damage, for the next bronze run to land: in an older day, which it seals, and in
    # the open day.
    older = DAY - timedelta(days=1)
    body_alone, its_metadata = _land(settings, 160, older)
    its_metadata.unlink()  # never saved
    its_body, metadata_alone = _land(settings, 51, older)
    its_body.unlink()
    # An empty body whose metadata was never saved; its day is sealed before check runs.
    empty_alone, empty_metadata = _land(settings, 51, older, minute=10, body=b"", status=503)
    empty_metadata.unlink()
    unavailable = b"Service Unavailable"
    changed = _land(
        settings, 160, LATER, minute=20, body=unavailable, status=503, recorded="0" * 64
    )[0]
    weather_changed, weather_metadata = _land_weather(settings)
    fields = json.loads(weather_metadata.read_text(encoding="utf-8"))
    weather_metadata.write_text(json.dumps({**fields, "sha256": "0" * 64}), encoding="utf-8")
    _poll(settings, 160, LATER, minute=25, waits=TWO_RIDES, lost=1)  # wait_times lost a row
    # Logged as answered, but only the evidence of the 503 before the answer was saved.
    _land(settings, 51, LATER, minute=30, body=b"", status=503)
    _log(settings, 51, LATER, minute=30, error="Response evidence write failed: disk full")
    # Logged with the 503 of its last attempt, whose evidence was not saved; the 429 before
    # it was. The service saves a failed poll's answers too.
    _land(settings, 160, LATER, minute=50, body=b"", status=429)
    failed = "Response evidence write failed: disk full"
    _log(settings, 160, LATER, minute=50, status=503, error=failed)
    # An empty body whose metadata recorded bytes: the file lost them.
    recorded = hashlib.sha256(unavailable).hexdigest()
    truncated = _land(settings, 51, LATER, minute=35, body=b"", status=503, recorded=recorded)[0]
    # A poll whose answer lands in this run, while its wait times and log row are not written
    # yet: the collector writes them after the evidence.
    _land(settings, 51, LATER, minute=45)
    assert run_bronze(settings, spark, tables=datasets, today=LATER).failures == []
    late = _land(settings, 160, LATER, minute=40)  # after the run
    removed.unlink()
    # The poll's wait times and log row, after the run: they wait in raw for the next one.
    observed, cycle = _at(LATER, 45), _cycle(LATER, 45)
    write_wait_times(parse_wait_times(WAITS, 51, observed, cycle), settings, 51, observed, cycle)
    _log(settings, 51, LATER, minute=45, rides=1)

    problems = check(settings, spark).problems
    today = _day_of(weather)
    assert {(problem.table, problem.day, problem.problem) for problem in problems} == {
        ("bronze.evidence", LATER, "evidence_checksum_mismatch"),
        ("bronze.enrichment_evidence", today, "evidence_checksum_mismatch"),
        ("bronze.evidence", older, "evidence_unpaired"),
        ("bronze.evidence", older, "evidence_ledger"),
        ("bronze.evidence", LATER, "evidence_ledger"),
        ("bronze.evidence", LATER, "evidence_count_mismatch"),
        ("bronze.evidence", LATER, "missing_evidence"),
        # The waiting poll's files, which the Parquet ledger reports, and nothing else.
        ("bronze.wait_times", LATER, "not_in_bronze"),
        ("bronze.collection_log", LATER, "not_in_bronze"),
    }

    def details(table: str, day: date, code: str) -> list[str]:
        """The details of the problems with that code on that day."""
        return [
            problem.detail
            for problem in problems
            if (problem.table, problem.day, problem.problem) == (table, day, code)
        ]

    def name(path: Path) -> str:
        return _relative(settings, path)

    # Each problem counts what it found and names it; here, one of each.
    [changed_body] = details("bronze.evidence", LATER, "evidence_checksum_mismatch")
    assert changed_body.startswith("1 body whose sha256 differs from the one the metadata recorded")
    assert name(changed) in changed_body
    [changed_weather] = details("bronze.enrichment_evidence", today, "evidence_checksum_mismatch")
    assert name(weather_changed) in changed_weather
    # On the sealed day, a problem for each side without its partner.
    lone_body, lone_metadata = details("bronze.evidence", older, "evidence_unpaired")
    assert lone_body.startswith("1 body without metadata in bronze, on a sealed day: ")
    assert name(body_alone) in lone_body
    assert lone_metadata.startswith("1 metadata file whose body is not in bronze, on a sealed day")
    assert name(metadata_alone) in lone_metadata
    # A sealed day's raw files are not listed again: its seal recorded the empty body that no
    # metadata accounts for.
    [sealed_empty] = details("bronze.evidence", older, "evidence_ledger")
    assert sealed_empty.startswith("1 empty raw file that no metadata in bronze accounts for: ")
    assert name(empty_alone) in sealed_empty
    # The ledger: the files not in bronze yet, the file in bronze no longer in raw, and
    # the empty body no metadata accounts for.
    pending, gone, empty = details("bronze.evidence", LATER, "evidence_ledger")
    assert pending.startswith("2 raw files with bytes not in bronze: ")
    assert f"{name(late[0])}, {name(late[1])}; run " in pending
    assert gone == f"1 raw file in bronze no longer in raw: {name(removed)}"
    assert empty.startswith("1 empty raw file that no metadata in bronze accounts for: ")
    assert name(truncated) in empty
    # The count is the latest 2xx answer's; a poll that failed, or whose answer was not
    # saved, is not counted, nor is one whose wait times are still in raw, waiting for bronze.
    [counted] = details("bronze.evidence", LATER, "evidence_count_mismatch")
    assert counted.startswith("In 1 poll, the latest 2xx answer lists another number of rides")
    assert f": {_cycle(LATER, 25)} (park 160): 2 listed, 1 in wait_times." in counted
    # A poll logged with an HTTP status needs an answer with that status in the evidence.
    [missing] = details("bronze.evidence", LATER, "missing_evidence")
    assert missing.startswith(
        "2 polls logged with an HTTP status have no answer with that status in the evidence: "
    )
    polls = f"{_cycle(LATER, 30)} (park 51, HTTP 200), {_cycle(LATER, 50)} (park 160, HTTP 503)."
    assert f": {polls} The service saves" in missing
