"""Silver's state, its fingerprint and the release file (part 3c's spec Section 2).

Part 3c keeps silver current incrementally, and an incremental refresh is only as
good as its record of where the last refresh stopped. ``silver_state`` keeps that
record in ``_state/silver.json``: the version of each bronze table silver read,
with the table's Delta id; the version of each silver table it wrote; and a
fingerprint of everything else silver's rows depend on. A full refresh writes the
record last, then the *release* (``silver/_release.json``), the six versions
readers pin. ``needs_full_refresh`` names the reason the record cannot be
trusted, when there is one.

The module builds one small lakehouse once (a park polled on two days, its bronze
and a first full refresh); a test that changes it works on its own copy.
"""

from __future__ import annotations

import json
import re
import shutil
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from ridequeues.config import Settings
from ridequeues.ingestion.storage import write_collection_log, write_parks, write_wait_times
from ridequeues.lakehouse import maintenance, silver_state
from ridequeues.lakehouse.bronze import run_bronze
from ridequeues.lakehouse.layout import Lakehouse, write_json
from ridequeues.lakehouse.maintenance import delta_name
from ridequeues.lakehouse.rules import dbt_var
from ridequeues.lakehouse.silver import (
    BRONZE_INPUTS,
    TABLES,
    TableResult,
    run_silver,
    write_table,
)
from ridequeues.lakehouse.silver_state import BronzeInput, code_digest, needs_full_refresh

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DAYS = (date(2026, 9, 1), date(2026, 9, 2))
PARK = 1
RIDES = (1, 2)
# The poll a test commits to bronze while silver is being built.
LATE = "late"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# What the fingerprint hashes (3c spec Section 2, "Fingerprint"): the code that decides
# silver's rows (the refresh's own since the 3c-A review), then everything else.
FINGERPRINT_INPUTS = {
    "silver.py",
    "rules.py",
    "refresh.py",
    "silver_state.py",
    "source_schemas",
    "tzdb",
    "spark",
    "delta",
    "stale_after_minutes",
    "max_wait_minutes",
}


def _at(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, 12, tzinfo=UTC)


def _land_poll(settings: Settings, day: date) -> None:
    """One poll of the park with two rides: its wait times and its log row."""
    cycle = f"c{day:%Y%m%d}"
    rows = [
        {
            "cycle_id": cycle,
            "park_id": PARK,
            "ride_id": ride,
            "ride_name": f"Ride {ride}",
            "land_id": 1,
            "land_name": "Land",
            "observed_at": _at(day),
            "source_updated_at": _at(day) - timedelta(minutes=1),
            "wait_minutes": 5 * ride,
            "is_open": True,
            "is_demo": True,
            "payload_json": "{}",
        }
        for ride in RIDES
    ]
    write_wait_times(rows, settings, PARK, _at(day), cycle)
    log = {
        "cycle_id": cycle,
        "park_id": PARK,
        "observed_at": _at(day),
        "http_status": 200,
        "ride_count": len(RIDES),
        "duration_ms": 12.5,
        "error": None,
        "is_demo": True,
    }
    write_collection_log([log], settings, PARK, _at(day), cycle)


@pytest.fixture(scope="module")
def template(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Settings:
    """The park polled on two days, landed in bronze, and silver's first full refresh."""
    settings = Settings(_env_file=None, data_dir=tmp_path_factory.mktemp("state") / "data")
    for day in DAYS:
        _land_poll(settings, day)
    parks = [{"park_id": PARK, "name": "Park", "timezone": "UTC", "observed_at": _at(DAYS[0])}]
    write_parks(parks, settings, _at(DAYS[0]), f"c{DAYS[0]:%Y%m%d}")
    # The first day as bronze's "today": no day is old enough to seal.
    assert run_bronze(settings, spark, today=DAYS[0]).failures == []
    run_silver(settings, spark)
    return settings


@pytest.fixture
def refreshed(template: Settings, tmp_path: Path) -> Settings:
    """This test's own copy of the template: its raw files, bronze, silver and state."""
    data = tmp_path / "data"
    shutil.copytree(template.data_dir, data)
    return Settings(_env_file=None, data_dir=data)


@pytest.mark.spark
def test_a_full_refresh_records_its_state_then_the_release(
    spark: SparkSession, template: Settings
) -> None:
    """The state names each bronze table and version silver read; the release, six versions.

    Both agree with Delta's own records: ``DESCRIBE HISTORY`` gives a table's
    latest version and that commit's time, ``DESCRIBE DETAIL`` its table id. No
    registry file has landed, so bronze has no ``park_registry`` table yet.
    """
    lakehouse = Lakehouse(template)
    state = silver_state.load_state(lakehouse)
    assert state is not None
    release = json.loads(lakehouse.silver_release.read_text(encoding="utf-8"))
    latest = {table: _latest(spark, lakehouse.silver(table))[0] for table in TABLES}
    assert release["tables"] == state.silver == latest == dict.fromkeys(TABLES, 0)
    assert datetime.fromisoformat(release["released_at"]) == state.full_refresh_at

    read = {}
    for name in BRONZE_INPUTS:
        path = lakehouse.bronze(name)
        read[name] = (
            BronzeInput(_table_id(spark, path), *_latest(spark, path)) if path.exists() else None
        )
    assert state.bronze == read
    assert read["park_registry"] is None
    inputs = silver_state.fingerprint_inputs(template, spark)
    assert (state.inputs, state.fingerprint) == (inputs, silver_state.fingerprint(inputs))
    assert needs_full_refresh(template, spark) is None


@pytest.mark.spark
def test_a_full_refresh_reads_bronze_at_the_versions_it_records(
    spark: SparkSession, refreshed: Settings
) -> None:
    """A bronze commit made while silver is being built is in no table, nor in the state.

    A DataFrame on a Delta table reads the table's latest version each time an
    action runs, and silver writes its tables one after another, so without a
    pinned version the tables written after a bronze commit would hold its rows
    (before the pin, the late poll reached ``wait_polls``). Silver reads each
    bronze table ``versionAsOf`` the version it records. Under the writer lock no
    bronze run commits then; the test commits anyway, between two tables, to show
    which rows silver reads. The next refresh reads that commit, unless it is over
    6 days old by then: VACUUM may then have deleted the files it added.
    """
    from pyspark.sql import functions as F

    lakehouse = Lakehouse(refreshed)
    waits = lakehouse.bronze("wait_times")
    before, _ = _latest(spark, waits)

    def late_bronze_commit(result: TableResult) -> bool:
        if result.table == "parks":
            late = spark.read.format("delta").load(waits.as_posix()).limit(1)
            late = late.withColumn("cycle_id", F.lit(LATE))
            late.write.format("delta").mode("append").save(waits.as_posix())
        return False

    run_silver(refreshed, spark, between_units=late_bronze_commit)

    polls = spark.read.format("delta").load(lakehouse.silver("wait_polls").as_posix())
    assert polls.where(F.col("cycle_id") == LATE).count() == 0
    state = silver_state.load_state(lakehouse)
    assert state is not None
    recorded = state.bronze["wait_times"]
    assert recorded is not None
    assert recorded.version == before
    unread, committed = _latest(spark, waits)
    assert unread == before + 1
    assert needs_full_refresh(refreshed, spark, now=committed + timedelta(days=5)) is None
    reason = needs_full_refresh(refreshed, spark, now=committed + timedelta(days=7))
    assert reason is not None
    assert reason.startswith("bronze wait_times has a commit silver has not read from ")


@pytest.mark.spark
def test_only_a_finished_full_refresh_of_the_lakehouse_records_state(
    spark: SparkSession, refreshed: Settings, tmp_path: Path
) -> None:
    """A refresh stopped between tables, or built elsewhere, leaves the state and release alone.

    An isolated run's child can stop after any table (part 3b's guards), and the
    next child builds the rest on the tables it wrote, so only the child that
    writes the sixth records. Until then the state describes the last finished
    refresh: the next refresh finds tables the state does not know and starts
    again in full, and readers keep the old release. A build into another folder
    (the live check's, say) is not the lakehouse's silver and records nothing.
    """
    lakehouse = Lakehouse(refreshed)

    def recorded() -> tuple[bytes, bytes]:
        return lakehouse.silver_state.read_bytes(), lakehouse.silver_release.read_bytes()

    finished = recorded()
    run_silver(refreshed, spark, root=tmp_path / "scratch")
    assert recorded() == finished
    assert not (tmp_path / "scratch" / "_release.json").exists()

    report = run_silver(refreshed, spark, between_units=lambda result: result.table == "poll_log")
    assert [result.table for result in report.tables] == ["parks", "poll_log"]
    assert recorded() == finished
    assert needs_full_refresh(refreshed, spark) == (
        "silver parks is at version 1, not the recorded 0"
    )

    run_silver(refreshed, spark, skip={"parks", "poll_log"})
    state = silver_state.load_state(lakehouse)
    assert state is not None
    release = json.loads(lakehouse.silver_release.read_text(encoding="utf-8"))
    assert state.silver == release["tables"] == dict.fromkeys(TABLES, 1)
    assert needs_full_refresh(refreshed, spark) is None


@pytest.mark.spark
def test_a_full_refresh_finished_under_other_code_records_no_state(
    spark: SparkSession, refreshed: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later child that finishes a full refresh under another fingerprint leaves no state.

    Each commit of silver records the fingerprint it ran under, in the commit's
    ``userMetadata`` (``DESCRIBE HISTORY`` shows it). An isolated run's child can
    stop after any table, and the next child builds the rest on the tables the
    first wrote; when the code changed in between, the six tables would mix two
    versions' rows. So the child that writes the sixth table records the state only
    when every table it skipped was written under its own fingerprint; otherwise
    it removes the state, keeps the old release, and fails, so the next refresh is
    a full one (the 3c-A review's finding 2).
    """
    lakehouse = Lakehouse(refreshed)
    release = lakehouse.silver_release.read_bytes()
    before = silver_state.load_state(lakehouse)
    assert before is not None
    run_silver(refreshed, spark, between_units=lambda result: result.table == "poll_log")
    for table in ("parks", "poll_log"):
        assert silver_state.written_under(spark, lakehouse.silver(table)) == before.fingerprint
    commit = spark.sql(f"DESCRIBE HISTORY {delta_name(lakehouse.silver('parks'))} LIMIT 1").first()
    assert commit is not None
    assert json.loads(commit["userMetadata"]) == {"fingerprint": before.fingerprint}

    inputs = silver_state.fingerprint_inputs
    monkeypatch.setattr(
        silver_state, "fingerprint_inputs", lambda *args: {**inputs(*args), "silver.py": "edited"}
    )
    with pytest.raises(RuntimeError, match="parks, poll_log were written under another"):
        run_silver(refreshed, spark, skip={"parks", "poll_log"})

    assert not lakehouse.silver_state.exists()
    assert lakehouse.silver_release.read_bytes() == release
    reason = needs_full_refresh(refreshed, spark)
    assert reason is not None
    assert reason.startswith("no silver state")
    edited = silver_state.fingerprint(silver_state.fingerprint_inputs(refreshed, spark))
    assert silver_state.written_under(spark, lakehouse.silver("wait_readings")) == edited


@pytest.mark.spark
def test_each_fingerprint_input_and_a_missing_state_force_a_full_refresh(
    spark: SparkSession, refreshed: Settings
) -> None:
    """A state recorded under other code, schemas, versions or settings is not trusted.

    Each input in turn is recorded with another value, as if the last refresh had
    run under it, and the reason names it. Without a state nothing is trusted.
    """
    lakehouse = Lakehouse(refreshed)
    state = silver_state.load_state(lakehouse)
    assert state is not None
    reasons = {}
    for name in state.inputs:
        inputs = {**state.inputs, name: "another"}
        other = replace(state, inputs=inputs, fingerprint=silver_state.fingerprint(inputs))
        silver_state.save_state(lakehouse, other)
        reasons[name] = needs_full_refresh(refreshed, spark)
    assert reasons == {name: f"the fingerprint changed ({name})" for name in FINGERPRINT_INPUTS}

    lakehouse.silver_state.unlink()
    reason = needs_full_refresh(refreshed, spark)
    assert reason is not None
    assert reason.startswith("no silver state")


@pytest.mark.spark
def test_the_fingerprint_covers_code_schemas_versions_and_settings(
    spark: SparkSession, template: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the fingerprint hashes, and two settings that change it.

    ``silver.py``, ``rules.py``, ``refresh.py`` and ``silver_state.py`` are hashed
    by content (the refresh's dirty sets and merges decide silver's rows too, so an
    edit of any of the four costs one full refresh), and the raw contracts of the
    bronze tables silver reads column by column; the JVM's time-zone database,
    Spark and Delta count by version, ``stale_after_minutes`` and dbt's
    ``max_wait_minutes`` by value.
    """
    from ridequeues.lakehouse import jars, refresh, rules, silver

    inputs = silver_state.fingerprint_inputs(template, spark)
    assert set(inputs) == FINGERPRINT_INPUTS
    for module in (silver, rules, refresh, silver_state):
        name = Path(str(module.__file__)).name
        assert inputs[name] == code_digest(Path(str(module.__file__))), name
    assert re.fullmatch(r"[0-9a-f]{64}", inputs["source_schemas"])
    assert re.fullmatch(r"\d{4}[a-z]+", inputs["tzdb"])  # such as 2025b
    assert inputs["spark"] == spark.version
    delta_jar = next(jar for jar in jars.PINNED if jar.name.startswith("delta-spark_"))
    assert delta_jar.name.endswith(f"-{inputs['delta']}.jar")  # the JVM runs the pinned jar
    assert inputs["stale_after_minutes"] == template.stale_after_minutes
    assert inputs["max_wait_minutes"] == dbt_var("max_wait_minutes")

    project = tmp_path / "dbt"
    project.mkdir()
    (project / "dbt_project.yml").write_text("vars:\n  max_wait_minutes: 300\n", encoding="utf-8")
    monkeypatch.setenv("RQ_DBT_PROJECT_DIR", str(project))
    stale = template.stale_after_minutes + 1
    other = Settings(_env_file=None, data_dir=template.data_dir, stale_after_minutes=stale)
    changed = silver_state.fingerprint_inputs(other, spark)
    assert {name for name in inputs if changed[name] != inputs[name]} == {
        "stale_after_minutes",
        "max_wait_minutes",
    }
    assert needs_full_refresh(other, spark) == (
        "the fingerprint changed (max_wait_minutes, stale_after_minutes)"
    )


def test_code_is_hashed_by_its_content_whatever_its_line_ends(tmp_path: Path) -> None:
    """A checkout with Windows line ends (CRLF) hashes as one with Unix ones; an edit does not."""
    unix, windows, edited = (tmp_path / name for name in ("unix.py", "windows.py", "edited.py"))
    unix.write_bytes(b"a = 1\nb = 2\n")
    windows.write_bytes(b"a = 1\r\nb = 2\r\n")
    edited.write_bytes(b"a = 1\nb = 3\n")
    assert code_digest(unix) == code_digest(windows) != code_digest(edited)


@pytest.mark.spark
def test_a_silver_table_missing_or_rewritten_forces_a_full_refresh(
    spark: SparkSession, refreshed: Settings
) -> None:
    """Compaction and VACUUM keep a table's rows, so only another write counts.

    ``OPTIMIZE`` rewrites small files as larger ones and ``VACUUM`` deletes files
    no version needs any more. Each commits, but no row changes, so the state
    still holds: ``maintain`` vacuums silver. Any other commit, or a missing
    table, means silver changed without the state, which then cannot be trusted.
    """
    lakehouse = Lakehouse(refreshed)
    small_files = spark.newSession()
    small_files.conf.set("spark.sql.files.maxRecordsPerFile", "1")  # a file per row to compact
    run_silver(refreshed, small_files)
    polls = delta_name(lakehouse.silver("wait_polls"))
    assert spark.sql(f"OPTIMIZE {polls}").first()["metrics"]["numFilesRemoved"] > 0
    vacuum = spark.newSession()
    vacuum.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")  # 0 hours
    vacuum.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")  # its commits
    vacuum.sql(f"VACUUM {polls} RETAIN 0 HOURS").collect()
    history = spark.sql(f"DESCRIBE HISTORY {polls}").collect()
    assert [row["operation"] for row in history] == [
        "VACUUM END",
        "VACUUM START",
        "OPTIMIZE",
        "WRITE",
        "WRITE",
    ]
    assert needs_full_refresh(refreshed, spark) is None

    shutil.rmtree(lakehouse.silver("ride_versions"))
    assert needs_full_refresh(refreshed, spark) == "silver ride_versions is missing"
    parks = lakehouse.silver("parks")
    write_table(spark.read.format("delta").load(parks.as_posix()), parks)
    assert needs_full_refresh(refreshed, spark) == (
        "silver parks is at version 2, not the recorded 1"
    )


@pytest.mark.spark
def test_a_recreated_bronze_table_forces_a_full_refresh(
    spark: SparkSession, refreshed: Settings, tmp_path: Path
) -> None:
    """A bronze table written anew has a new Delta table id, though its rows and version match.

    ``lakehouse reset --layer bronze`` re-creates a table this way (and removes the
    state as well). The versions the state records belong to the old table, so a
    stream from them would fail, or skip rows.
    """
    lakehouse = Lakehouse(refreshed)
    parks = lakehouse.bronze("parks")
    aside = tmp_path / "parks-aside"
    shutil.move(parks, aside)
    spark.read.format("delta").load(aside.as_posix()).write.format("delta").save(parks.as_posix())
    assert _latest(spark, parks)[0] == 0  # the version silver read, of another table
    assert needs_full_refresh(refreshed, spark) == (
        "bronze parks is not the table silver read (its Delta table id changed)"
    )


def test_a_reset_removes_silvers_state_and_stream_checkpoints(
    lakehouse_settings: Settings,
) -> None:
    """A reset of either layer removes silver's state, plan and checkpoints; of silver, its release.

    They describe tables the reset removes, so the next refresh is a full one; a
    stored plan (``refresh.py``) would name versions of them. A bronze reset leaves
    silver's tables, and the release that names them, in place; a silver reset
    removes the tables, and a table built after it starts again at version 0, so an
    old release could pair it with tables of an older refresh.
    """
    lakehouse = Lakehouse(lakehouse_settings)
    checkpoints, state, plan, release = (
        lakehouse.silver_checkpoints,
        lakehouse.silver_state,
        lakehouse.silver_plan,
        lakehouse.silver_release,
    )

    def leave_state() -> None:
        offsets = checkpoints / "wait_times" / "run" / "offsets"
        offsets.mkdir(parents=True, exist_ok=True)
        (offsets / "0").write_text("v1", encoding="utf-8")
        write_json(state, {"fingerprint": "f"})
        write_json(plan, {"run_id": "run"})
        write_json(release, {"tables": {}})

    leave_state()
    assert maintenance.reset_paths(lakehouse, "bronze", ["parks"]) == [checkpoints, state, plan]
    report = maintenance.reset(lakehouse, "bronze", ["parks"])
    assert (report.removed, report.errors) == ([checkpoints, state, plan], [])
    assert [path.exists() for path in (checkpoints, state, plan, release)] == [
        False,
        False,
        False,
        True,
    ]

    leave_state()
    removed = [checkpoints, state, plan, release]
    assert maintenance.reset_paths(lakehouse, "silver", ["parks"]) == removed
    report = maintenance.reset(lakehouse, "silver", ["parks"])
    assert (report.removed, report.errors) == (removed, [])
    assert not any(path.exists() for path in removed)


def _latest(spark: SparkSession, path: Path) -> tuple[int, datetime]:
    """A Delta table's latest version and that commit's time, from ``DESCRIBE HISTORY``."""
    from pyspark.sql import functions as F

    history = spark.sql(f"DESCRIBE HISTORY {delta_name(path)} LIMIT 1")
    commit = history.select("version", F.unix_millis("timestamp").alias("ms")).first()
    assert commit is not None
    return int(commit["version"]), EPOCH + timedelta(milliseconds=commit["ms"])


def _table_id(spark: SparkSession, path: Path) -> str:
    """A Delta table's id, from ``DESCRIBE DETAIL``: new whenever the table is created."""
    detail = spark.sql(f"DESCRIBE DETAIL {delta_name(path)}").first()
    assert detail is not None
    return str(detail["id"])
