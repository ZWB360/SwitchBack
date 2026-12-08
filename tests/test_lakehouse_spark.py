"""The Spark session factory and the Delta Lake behaviour the lakehouse relies on.

These run natively on Windows (through the bare local file system shim) and on
Linux CI (Spark's defaults). The 2026-10-22 probe stopped before any table passed
10 commits or any stream passed 10 micro-batches, so two tests go past both: that
is where Delta checkpoints its transaction log and Spark compacts the log of files
a streaming source has seen, code paths the Windows shim had never run.

Part 3b's child runs size the JVM so that a memory cap that is too small fails
at start, and name that outcome (spec Section 2, "JVM sizing").
"""

from __future__ import annotations

import json
import os
import shlex
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import duckdb
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pydantic import ValidationError
from support import import_or_skip

from ridequeues.config import Settings, bytes_from
from ridequeues.lakehouse import duckdb_delta
from ridequeues.lakehouse.spark import _conf, assert_utc, classify, jvm_pid

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

pytestmark = pytest.mark.spark

WAITS = "ride_id long, park_id long, wait_minutes long, observed_at timestamp"
OBSERVED = datetime(2026, 10, 22, 12, 0)
# (ride_id, park_id, wait_minutes) after _merged_table's update of ride 2 and insert of ride 5.
MERGED = [(1, 160, 10), (2, 160, 45), (3, 51, 30), (4, 160, 15), (5, 160, 20)]
LANDED = "ride_id long, wait_minutes long"
MB = 2**20
# Java options that only a child run gets.
CHILD_ONLY = (
    "-Xms",
    "-XX:MaxMetaspaceSize",
    "-XX:ReservedCodeCacheSize",
    "-XX:MaxDirectMemorySize",
    "-XX:ErrorFile",
    "-XX:ReplayDataFile",
)
CHILD_SESSION = """
import sys
from pathlib import Path
from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark
get_spark(Settings(_env_file=None, data_dir=Path(sys.argv[1]), spark_driver_memory="2g"), child=True)
"""


def _waits(spark: SparkSession, rows: list[tuple[int, int, int]]) -> DataFrame:
    return spark.createDataFrame([(*row, OBSERVED) for row in rows], WAITS)


def _merged_table(spark: SparkSession, path: Path) -> str:
    """Write a table partitioned by park, append to it, then MERGE an update and an insert."""
    from delta.tables import DeltaTable

    location = str(path)
    first = _waits(spark, [(1, 160, 10), (2, 160, 20), (3, 51, 30)])
    first.write.format("delta").partitionBy("park_id").save(location)
    _waits(spark, [(4, 160, 15)]).write.format("delta").mode("append").save(location)
    changes = _waits(spark, [(2, 160, 45), (5, 160, 20)])
    (
        DeltaTable.forPath(spark, location)
        .alias("t")
        .merge(changes.alias("s"), "t.ride_id = s.ride_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    return location


def _sql_name(location: str) -> str:
    """A path table's SQL name; forward slashes, because a backslash is an escape there."""
    return f"delta.`{Path(location).as_posix()}`"


def _rows(spark: SparkSession, location: str) -> list[tuple[int, int, int]]:
    frame = spark.read.format("delta").load(location)
    return [
        (row.ride_id, row.park_id, row.wait_minutes) for row in frame.orderBy("ride_id").collect()
    ]


def _duckdb(query: str, location: str) -> list[Any]:
    """Run ``query`` (one ``?`` for the table path) through DuckDB's delta extension."""
    with duckdb.connect() as db:
        # Keep DuckDB small: this PC's memory is shared with the live service.
        db.execute("SET memory_limit = '512MB'")
        db.execute("SET threads = 2")
        duckdb_delta.load(db)  # the spark fixture installed it, as `lakehouse setup` does
        return db.execute(query, [Path(location).as_posix()]).fetchall()


def _land(directory: Path, index: int, rows: int) -> None:
    """Write one small Parquet file, the way the collector lands one file per poll."""
    directory.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "ride_id": pa.array([index * 100 + row for row in range(rows)], pa.int64()),
            "wait_minutes": pa.array([row * 5 for row in range(rows)], pa.int64()),
        }
    )
    pq.write_table(table, directory / f"{index:03d}.parquet")


def _stream(
    spark: SparkSession, landing: Path, table: Path, checkpoint: Path, **options: int
) -> None:
    """Ingest every file in ``landing`` not yet in ``checkpoint``, then stop."""
    reader = spark.readStream.schema(LANDED).option("pathGlobFilter", "*.parquet")
    for key, value in options.items():
        reader = reader.option(key, value)
    query = (
        reader.parquet(str(landing))
        .writeStream.format("delta")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start(str(table))
    )
    query.awaitTermination()


def _bytes(memory: str) -> int:
    return int(memory[:-1]) * (1024**3 if memory.endswith("g") else 1024**2)


def test_session_is_utc_and_capped(spark: SparkSession) -> None:
    expected = Settings(_env_file=None)  # what the fixture used, environment included
    context = spark.sparkContext
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
    assert context.master == f"local[{expected.spark_cores}]"
    assert context.getConf().get("spark.driver.memory") == expected.spark_driver_memory
    # A stalled JVM keeps its executor (test_a_stalled_jvm_keeps_its_executor).
    assert context.getConf().get("spark.network.timeout") == "600s"
    # The Java options reached the JVM: it sees N processors, not all 20, and its
    # heap is no larger than the driver memory asked for.
    runtime = context._jvm.java.lang.Runtime.getRuntime()
    assert runtime.availableProcessors() == expected.spark_cores
    assert runtime.maxMemory() <= _bytes(expected.spark_driver_memory)
    warehouse = spark.conf.get("spark.sql.warehouse.dir") or ""
    assert warehouse.rstrip("/").endswith("lakehouse/_spark")
    if os.name == "nt":
        # The empty Hadoop home survived Spark's parsing of the Java options.
        home = context._jvm.java.lang.System.getProperty("hadoop.home.dir")
        assert home.endswith("/hadoop-home")
        assert Path(home, "bin").is_dir()
    pid = jvm_pid(spark)
    assert pid != os.getpid()
    assert psutil.Process(pid).name().lower().startswith("java")


def test_assert_utc_rejects_another_zone(spark: SparkSession) -> None:
    other = spark.newSession()  # shares the JVM, has its own SQL configuration
    other.conf.set("spark.sql.session.timeZone", "Europe/Paris")
    with pytest.raises(RuntimeError, match="Europe/Paris"):
        assert_utc(other)
    assert_utc(spark)
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"


def test_delta_write_merge_optimize_vacuum_round_trip(spark: SparkSession, tmp_path: Path) -> None:
    location = _merged_table(spark, tmp_path / "waits")
    spark.sql(f"OPTIMIZE {_sql_name(location)} WHERE park_id = 160")
    # VACUUM records itself in the history only when vacuum logging is on, and
    # the default depends on the log store; turn it on so Windows and Linux agree.
    spark.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")
    try:
        spark.sql(f"VACUUM {_sql_name(location)}")  # default 7-day retention
    finally:
        spark.conf.unset("spark.databricks.delta.vacuum.logging.enabled")
    history = spark.sql(f"DESCRIBE HISTORY {_sql_name(location)}").orderBy("version").collect()
    assert [row.operation for row in history] == [
        "WRITE",
        "WRITE",
        "MERGE",
        "OPTIMIZE",
        "VACUUM START",
        "VACUUM END",
    ]
    assert _rows(spark, location) == MERGED


def test_vacuum_refuses_short_retention(spark: SparkSession, tmp_path: Path) -> None:
    from pyspark.errors import IllegalArgumentException

    location = str(tmp_path / "waits")
    _waits(spark, [(1, 160, 10)]).write.format("delta").save(location)
    # The overwrite leaves the first write's file behind, for VACUUM to delete
    # once it is older than the table's retention (7 days by default).
    _waits(spark, [(2, 160, 20)]).write.format("delta").mode("overwrite").save(location)
    files = sorted(path.name for path in Path(location).glob("*.parquet"))
    assert spark.conf.get("spark.databricks.delta.retentionDurationCheck.enabled") == "true"
    # Delta 4.4 honours only RETAIN 0 HOURS, and its retention check refuses that...
    with pytest.raises(IllegalArgumentException, match="DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT"):
        spark.sql(f"VACUUM {_sql_name(location)} RETAIN 0 HOURS")
    # ...and ignores any other RETAIN (with a warning), keeping the 7-day
    # retention, so the file superseded a moment ago survives.
    spark.sql(f"VACUUM {_sql_name(location)} RETAIN 1 HOURS")
    assert sorted(path.name for path in Path(location).glob("*.parquet")) == files


def test_duckdb_reads_the_table(spark: SparkSession, tmp_path: Path) -> None:
    location = _merged_table(spark, tmp_path / "waits")
    query = "SELECT ride_id, park_id, wait_minutes FROM delta_scan(?) ORDER BY ride_id"
    assert _duckdb(query, location) == MERGED


def test_streaming_available_now_is_exactly_once(spark: SparkSession, tmp_path: Path) -> None:
    landing, table, checkpoint = tmp_path / "landing", tmp_path / "table", tmp_path / "ckpt"
    _land(landing, 0, rows=3)
    _land(landing, 1, rows=3)
    _stream(spark, landing, table, checkpoint)
    assert spark.read.format("delta").load(str(table)).count() == 6
    # A rerun finds every file in its checkpoint and writes nothing.
    _stream(spark, landing, table, checkpoint)
    assert spark.read.format("delta").load(str(table)).count() == 6
    _land(landing, 2, rows=3)
    _stream(spark, landing, table, checkpoint)
    frame = spark.read.format("delta").load(str(table))
    assert frame.count() == 9
    assert frame.select("ride_id").distinct().count() == 9


def test_many_commits_write_delta_checkpoints(spark: SparkSession, tmp_path: Path) -> None:
    location = str(tmp_path / "commits")
    for commit in range(25):
        _waits(spark, [(commit, 160, commit)]).write.format("delta").mode("append").save(location)
    log = tmp_path / "commits" / "_delta_log"
    # Delta writes a Parquet checkpoint of its log every 10 commits (versions 10 and 20).
    assert sorted(path.name for path in log.glob("*.checkpoint.parquet")) == [
        "00000000000000000010.checkpoint.parquet",
        "00000000000000000020.checkpoint.parquet",
    ]
    assert json.loads((log / "_last_checkpoint").read_text(encoding="utf-8"))["version"] == 20
    assert _duckdb("SELECT count(*) FROM delta_scan(?)", location) == [(25,)]


def test_many_micro_batches_compact_the_source_log(spark: SparkSession, tmp_path: Path) -> None:
    landing, table, checkpoint = tmp_path / "landing", tmp_path / "table", tmp_path / "ckpt"
    for index in range(25):
        _land(landing, index, rows=2)
    _stream(spark, landing, table, checkpoint, maxFilesPerTrigger=1)
    commits = checkpoint / "commits"
    batches = sorted(int(path.name) for path in commits.iterdir() if path.name.isdigit())
    assert batches == list(range(25))
    # The file source compacts its log of seen files every 10 batches.
    compacted = {path.name for path in (checkpoint / "sources" / "0").glob("*.compact")}
    assert compacted == {"9.compact", "19.compact"}
    assert spark.read.format("delta").load(str(table)).count() == 50


@pytest.mark.parametrize(
    "overrides",
    [
        {"spark_cores": 0},
        {"spark_cores": 17},
        {"spark_driver_memory": "2 g"},
        {"spark_driver_memory": "2gb"},
        {"spark_driver_memory": "512k"},
        {"lakehouse_memory_limit": "4.5g"},
        {"lakehouse_ram_reserve": "2gb"},
        {"lakehouse_pause_limit_minutes": -1},
        {"lakehouse_cpu": "normal"},
    ],
)
def test_spark_settings_are_validated(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, **overrides)


def test_isolation_settings_have_the_spec_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("MEMORY_LIMIT", "RAM_RESERVE", "PAUSE_LIMIT_MINUTES", "CPU"):
        monkeypatch.delenv(f"RQ_LAKEHOUSE_{name}", raising=False)
    settings = Settings(_env_file=None)
    assert (settings.lakehouse_memory_limit, settings.lakehouse_ram_reserve) == ("4500m", "2g")
    assert (settings.lakehouse_pause_limit_minutes, settings.lakehouse_cpu) == (30, "idle")


@pytest.mark.parametrize(("size", "expected"), [("4500m", 4500 * MB), ("2g", 2048 * MB), ("0m", 0)])
def test_bytes_from_reads_spark_sizes(size: str, expected: int) -> None:
    assert bytes_from(size) == expected


@pytest.mark.parametrize("size", ["4.5g", "2gb", "2 g", "512k", "g", ""])
def test_bytes_from_refuses_other_sizes(size: str) -> None:
    with pytest.raises(ValueError, match="512m or 2g"):
        bytes_from(size)


@pytest.mark.parametrize("windows", [False, True])
def test_only_child_runs_commit_the_heap_and_bound_the_rest(
    windows: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Only the Java options are under test here, so no pinned jars are needed.
    monkeypatch.setattr("ridequeues.lakehouse.spark._class_path", lambda settings, *, windows: "")
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path / "data dir",  # a space, so the paths must be quoted
        spark_jars_dir=tmp_path / "jars",
        spark_driver_memory="1g",
    )
    runs = (settings.lakehouse_dir / "_runs").absolute()
    # Spark splits the option string the way a POSIX shell does.
    plain = shlex.split(_conf(settings, windows=windows)["spark.driver.extraJavaOptions"])
    child = shlex.split(
        _conf(settings, windows=windows, child=True)["spark.driver.extraJavaOptions"]
    )
    assert not [option for option in plain if option.startswith(CHILD_ONLY)]
    assert child == [
        *plain,
        "-Xms1g",  # equal to -Xmx, which Spark sets from spark.driver.memory
        "-XX:MaxMetaspaceSize=256m",
        "-XX:ReservedCodeCacheSize=128m",
        "-XX:MaxDirectMemorySize=256m",
        f"-XX:ErrorFile={runs.as_posix()}/hs_err_pid%p.log",
        f"-XX:ReplayDataFile={runs.as_posix()}/replay_pid%p.log",
    ]
    assert runs.is_dir()  # HotSpot writes its files only into a folder that exists


@pytest.mark.parametrize("child", [False, True])
@pytest.mark.parametrize("windows", [False, True])
def test_a_stalled_jvm_keeps_its_executor(
    windows: bool, child: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # On 2026-10-24 a live check's JVM went silent for over two minutes while
    # Windows paged it out for a dbt build, and Spark's default 120-second
    # network timeout removed its only executor, failing the run. In local mode
    # the driver is that executor, in the same process, so the timeout only
    # turns a long pause into a failure; the job's cap and the guards bound a run.
    monkeypatch.setattr("ridequeues.lakehouse.spark._class_path", lambda settings, *, windows: "")
    settings = Settings(_env_file=None, data_dir=tmp_path / "data", spark_jars_dir=tmp_path / "j")
    conf = _conf(settings, windows=windows, child=child)
    assert conf["spark.network.timeout"] == "600s"
    # Heartbeats keep Spark's default interval, well inside the timeout.
    assert "spark.executor.heartbeatInterval" not in conf


@pytest.mark.parametrize(
    ("peak", "exit_code", "outcome"),
    [
        (1500 * MB, 1, "memory cap reached"),
        (2109 * MB, 1, "memory cap reached"),  # a peak can end above the cap (probed)
        (1500 * MB, 0, "memory cap reached"),
        (1499 * MB, 1, "failed"),
        (1499 * MB, 0, "succeeded"),
    ],
)
def test_classify_names_a_run_that_reached_the_cap(peak: int, exit_code: int, outcome: str) -> None:
    assert classify(peak, 1500 * MB, exit_code) == outcome


@pytest.mark.skipif(os.name != "nt", reason="Windows job objects")
def test_a_cap_below_the_heap_fails_at_jvm_start(tmp_path: Path) -> None:
    import_or_skip("pyspark", "spark")
    from ridequeues.lakehouse import jars
    from ridequeues.lakehouse.isolation import IsolatedChild, Limits

    # Jobs never download, so do what `ridequeues lakehouse setup` does first.
    jars.ensure_jars(Settings(_env_file=None).spark_jars_dir, windows=True)
    data, work = tmp_path / "data", tmp_path / "work"
    work.mkdir()
    limit = bytes_from("1500m")
    started = time.monotonic()
    command = [sys.executable, "-c", CHILD_SESSION, str(data)]
    with IsolatedChild.start(command, Limits(memory_bytes=limit), cwd=work) as child:
        exit_code = child.wait(timeout=60)
        seconds = time.monotonic() - started
        peak = child.peak_job_memory()
    # -Xms2g commits the whole 2 GB heap as the JVM starts, which the cap refuses.
    assert exit_code != 0
    assert seconds < 10
    assert classify(peak, limit, exit_code) == "memory cap reached"
    # HotSpot's crash files, if any, are in _runs/, not in the working folder.
    runs = Settings(_env_file=None, data_dir=data).lakehouse_dir / "_runs"
    crash_files = list(tmp_path.rglob("*_pid*.log"))
    assert [path for path in crash_files if path.parent != runs] == []
