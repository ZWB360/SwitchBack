"""Build every SparkSession the lakehouse uses, the same way on Windows and Linux.

A SparkSession is the entry point to Spark: it plans DataFrame and SQL work and
runs it. RideQueues runs Spark in *local mode* (master ``local[N]``): one Java
virtual machine (JVM) next to Python is the *driver*, which plans the work, and
it also runs the tasks itself on N threads. There is no cluster and no second JVM.

PySpark starts that JVM through Spark's ``spark-submit`` launcher the first time a
session is built in a Python process, and passes it the settings below. Two kinds
of setting therefore behave differently:

- **JVM settings** (heap size, class path, Java options) are fixed when the JVM
  starts. PySpark never stops the JVM, not even on ``spark.stop()``, so a later
  ``get_spark`` call in the same process cannot change them. A job that needs
  other limits must run in a new process.
- **SQL settings** (time zone, shuffle partitions, ...) belong to a session and
  can differ between sessions that share one JVM (``spark.newSession()``).

On Windows, Spark gets three extra settings and an empty Hadoop home, found by
the 2026-10-22 probe (spec Section 2): Hadoop, the storage library under Spark,
normally reaches local files through ``winutils.exe``, a native helper that
Windows lacks. Linux runs Spark's defaults, as CI, WSL 2 and Databricks do.

A *child run* (part 3b) works inside an isolated child whose job caps the memory
the whole process tree commits (``isolation.py``). At that cap the JVM does not
raise ``OutOfMemoryError``: it aborts with a fatal error that blames the page
file. So a child's JVM commits its whole heap at start and bounds the rest, and
a cap that is too small fails in under a second rather than mid-run.
"""

from __future__ import annotations

import os
import shlex
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, NoReturn

from ridequeues.config import Settings
from ridequeues.lakehouse import jars

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

APP_NAME = "ridequeues-lakehouse"
SESSION_TIME_ZONE = "UTC"

WINDOWS_CONF: dict[str, str] = {
    # The shim jar's file system reads and writes local files through plain Java.
    "spark.hadoop.fs.file.impl": "com.globalmentor.apache.hadoop.fs.BareLocalFileSystem",
    # Delta's transaction-log writer and the streaming checkpoint writer use
    # Hadoop's other file API (FileContext), which bypasses the shim. These two
    # point them at implementations that go through the file system above.
    # LocalLogStore makes a commit atomic only within one JVM, which is why the
    # lakehouse allows a single writer at a time (spec decision D4).
    "spark.delta.logStore.file.impl": "io.delta.storage.LocalLogStore",
    "spark.sql.streaming.checkpointFileManagerClass": (
        "org.apache.spark.sql.execution.streaming.checkpointing."
        "FileSystemBasedCheckpointFileManager"
    ),
}


def get_spark(
    settings: Settings,
    *,
    app_name: str = APP_NAME,
    extra_conf: Mapping[str, str] | None = None,
    child: bool = False,
) -> SparkSession:
    """Start this process's Spark session, or return the one already running.

    ``extra_conf`` holds more Spark settings, applied last so they win over the
    defaults here. ``child`` sizes the JVM for a run inside an isolated child's
    capped job (see the module docstring). Raises ``RuntimeError`` when a pinned
    jar is missing or corrupt (run ``ridequeues lakehouse setup``) or when the
    session's time zone is not UTC. JVM settings take effect only in the first
    call of a process.
    """
    from pyspark.sql import SparkSession

    conf = _conf(settings, windows=os.name == "nt", child=child)
    conf.update(extra_conf or {})
    # Spark runs Python code (for example createDataFrame from Python rows) in
    # Python worker processes. Without these it starts the first `python` on
    # PATH, which on Windows is the Microsoft Store stub, and the workers die
    # with "Connection reset". Workers must also match the driver's Python.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = SparkSession.builder.master(f"local[{settings.spark_cores}]").appName(app_name)
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    assert_utc(spark)
    return spark


def assert_utc(spark: SparkSession) -> None:
    """Refuse a session whose SQL time zone is not UTC.

    Spark renders timestamps as text, and extracts dates and hours from them, in
    the session time zone. Silver's text keys must match dbt's, which uses UTC.
    """
    zone = spark.conf.get("spark.sql.session.timeZone")
    if zone != SESSION_TIME_ZONE:
        raise RuntimeError(
            f"Spark session time zone is {zone!r}, not {SESSION_TIME_ZONE!r}; "
            "silver's text keys depend on UTC"
        )


def jvm_pid(spark: SparkSession) -> int:
    """The process id of the session's JVM, so run records can measure its memory."""
    jvm = spark.sparkContext._jvm  # PySpark's bridge into the JVM (through Py4J)
    if jvm is None:
        raise RuntimeError("This SparkSession has no JVM bridge")
    return int(jvm.java.lang.ProcessHandle.current().pid())


def classify(peak: int, limit: int, exit_code: int) -> str:
    """A child run's outcome, from its job's peak committed memory, cap and exit code.

    At the cap a JVM aborts blaming the page file, and Python raises
    ``MemoryError`` or ``Py4JJavaError``, so the exit code alone cannot say why a
    run failed. The peak can: it ends at or above the cap whenever the cap
    refused an allocation (probed), so such a run is "memory cap reached".
    """
    if peak >= limit:
        return "memory cap reached"
    return "succeeded" if exit_code == 0 else "failed"


def _conf(settings: Settings, *, windows: bool, child: bool = False) -> dict[str, str]:
    """Every Spark setting the lakehouse uses on one platform, in a child run or not."""
    cores = settings.spark_cores
    # The JVM sizes its garbage-collector and compiler threads from the processor
    # count it sees; without this it would plan for all 20 CPUs, not N.
    java_options = [f"-XX:ActiveProcessorCount={cores}"]
    conf = {
        "spark.driver.memory": settings.spark_driver_memory,
        # In local mode the driver is the only JVM, so its class path is enough.
        # Never spark.jars.packages or spark.jars: on Windows, jars delivered
        # that way make Spark call Hadoop's chmod, which needs winutils.exe.
        "spark.driver.extraClassPath": _class_path(settings, windows=windows),
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.session.timeZone": SESSION_TIME_ZONE,
        # Microsecond Parquet timestamps, not Spark's legacy INT96 default.
        "spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS",
        # Spark's defaults are sized for clusters: 200 shuffle partitions, 50
        # partitions for each Delta snapshot and up to 10,000 parallel listing
        # tasks. On two cores each would be mostly scheduling overhead.
        "spark.sql.shuffle.partitions": str(cores * 2),
        "spark.databricks.delta.snapshotPartitions": "2",
        "spark.sql.sources.parallelPartitionDiscovery.parallelism": "4",
        # In local mode the driver is the only executor, in this one process, so
        # Spark's network timeout (default 120 s) only decides how long a silent
        # JVM may pause before Spark removes that executor and fails the run. On
        # the live PC a JVM paged out for a dbt build went silent for over two
        # minutes (2026-10-24); the job's cap and the guards bound a run instead.
        "spark.network.timeout": "600s",
        # No web UI, and nothing listening beyond this PC.
        "spark.ui.enabled": "false",
        "spark.driver.host": "127.0.0.1",
        "spark.driver.bindAddress": "127.0.0.1",
        # Tables are addressed by path, but Spark still wants a warehouse folder;
        # keep it inside the lakehouse so nothing lands in the working directory.
        "spark.sql.warehouse.dir": (settings.lakehouse_dir / "_spark").absolute().as_posix(),
    }
    if windows:
        conf.update(WINDOWS_CONF)
        # Spark splits Java options the way a POSIX shell does, so a backslash
        # would escape the next character: use forward slashes (Java accepts them
        # on Windows) and quote the path if it needs quoting.
        java_options.append(f"-Dhadoop.home.dir={shlex.quote(_hadoop_home(settings).as_posix())}")
    if child:
        java_options.extend(_child_java_options(settings))
    conf["spark.driver.extraJavaOptions"] = " ".join(java_options)
    return conf


def _child_java_options(settings: Settings) -> list[str]:
    """Java options that make a JVM in a capped job fail at start, not mid-run.

    - ``-Xms`` equal to the heap's maximum (``-Xmx``, which Spark sets from
      ``spark.driver.memory``) commits the whole heap as the JVM starts;
    - the next three bound the memory outside the heap: class metadata
      (metaspace), compiled code (the code cache) and direct buffers;
    - HotSpot writes a crash report (``hs_err_pid<pid>.log``) and, for a compiler
      crash, a replay file into its working folder; these two send both to
      ``_runs/``, beside the run records, quoted as the Hadoop home is above.
    """
    runs = (settings.lakehouse_dir / "_runs").absolute()
    runs.mkdir(parents=True, exist_ok=True)  # HotSpot writes only into a folder that exists
    return [
        f"-Xms{settings.spark_driver_memory}",
        "-XX:MaxMetaspaceSize=256m",
        "-XX:ReservedCodeCacheSize=128m",
        "-XX:MaxDirectMemorySize=256m",
        f"-XX:ErrorFile={shlex.quote((runs / 'hs_err_pid%p.log').as_posix())}",
        f"-XX:ReplayDataFile={shlex.quote((runs / 'replay_pid%p.log').as_posix())}",
    ]


def _class_path(settings: Settings, *, windows: bool) -> str:
    """The pinned jars, verified, joined for ``spark.driver.extraClassPath``.

    Jobs never download: the lakehouse works offline after setup. A missing or
    corrupt jar (which ``ensure_jars`` deletes) stops the job with a hint.
    """
    directory = settings.spark_jars_dir

    def refuse(url: str) -> NoReturn:
        name = url.rsplit("/", 1)[-1]
        raise RuntimeError(
            f"{name} is missing from {directory} or failed verification; "
            "run `ridequeues lakehouse setup` first (jobs never download)"
        )

    paths = jars.ensure_jars(directory, windows=windows, download=refuse)
    return os.pathsep.join(str(path) for path in paths)


def _hadoop_home(settings: Settings) -> Path:
    """An empty Hadoop home folder with an empty ``bin``, for Hadoop's start-up check.

    Hadoop looks for ``bin/winutils.exe`` under its home when it starts. The bare
    local file system never calls it, so the "Did not find winutils.exe" warning
    Hadoop still logs is harmless; with this home set it names the missing file
    instead of saying that no home is set (seen on 2026-10-22).
    """
    home = settings.spark_jars_dir / "hadoop-home"
    (home / "bin").mkdir(parents=True, exist_ok=True)
    return home
