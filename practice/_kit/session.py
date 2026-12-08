"""Spark sessions for the practice track, and the guards this shared PC needs.

One JVM at a time (spec Section 10): a notebook kernel holds one until it is shut
down, and a pytest run starts one unless it runs inside a kernel that has one.
``grading_session`` serves the graders' fixture and ``practice_spark`` the notebooks.
Both use module 3's factory (``get_spark``), so a session here is UTC, ANSI on,
4 shuffle partitions and Delta-enabled, exactly as the lakehouse's own.
"""

from __future__ import annotations

import importlib.metadata
import os
from pathlib import Path
from typing import TYPE_CHECKING

import psutil

from ridequeues.config import Settings, bytes_from
from ridequeues.lakehouse import guards

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

APP_NAME = "ridequeues-practice"
MEMORY = "1g"  # the heap for graders and notebooks: small data, a shared PC
CORES = 2
SPARK_MAIN = "org.apache.spark.deploy.SparkSubmit"  # every PySpark JVM's main class
DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"


class SharedPcBusy(RuntimeError):
    """A new JVM now would strain the shared PC; the message says why and when to retry."""


def repo_root() -> Path:
    """The checkout this kit belongs to: the folder holding pyproject.toml."""
    return Path(__file__).resolve().parents[2]


def refuse_live_checkout(root: Path) -> None:
    """Refuse the live service's checkout: the one holding ``data/live``."""
    if (root / "data" / "live").exists():
        raise SharedPcBusy(
            f"{root} holds data/live: it is the live service's checkout. Run the practice "
            "track in its own worktree (.worktrees/pyspark-practice)."
        )


def practice_data(name: str) -> Path:
    """A folder under this checkout's gitignored ``data/practice/``, never the live data."""
    root = repo_root()
    refuse_live_checkout(root)
    folder = root / "data" / "practice" / name
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def other_spark_jvms() -> list[int]:
    """The process ids of running Spark JVMs (``java ... SparkSubmit``), from the process list."""
    found = []
    for process in psutil.process_iter(["pid", "cmdline"]):
        command = process.info.get("cmdline") or []  # None for another user's process
        if any(SPARK_MAIN in part for part in command):
            found.append(int(process.info["pid"]))
    return found


def guard_shared_pc(memory: str = MEMORY) -> None:
    """Raise ``SharedPcBusy`` unless a new JVM may start now. Skipped in CI.

    Refuses while the live service's tested dbt build runs (it commits about 27 GB),
    while another Spark JVM runs (a notebook kernel's, a lakehouse run's), and while
    available memory is below the heap plus the lakehouse's reserve (3 GiB by default).
    """
    if os.environ.get("CI"):
        return
    root = repo_root()
    refuse_live_checkout(root)
    settings = Settings(_env_file=None, data_dir=root / "data" / "practice")
    if guards.tested_build_running(settings):
        raise SharedPcBusy(
            "The live service's tested dbt build is running; try again when it has finished"
        )
    others = other_spark_jvms()
    if others:
        raise SharedPcBusy(
            f"Another Spark JVM is running (process {', '.join(map(str, others))}): shut the "
            "notebook kernel down or wait for the lakehouse run, then try again. Inside a "
            "notebook, grade with grade() instead."
        )
    needed = bytes_from(memory) + bytes_from(settings.lakehouse_ram_reserve)
    available = guards.available_memory()
    if available < needed:
        raise SharedPcBusy(
            f"Only {available / 2**30:.1f} GiB of memory is available and a {memory} JVM "
            f"needs {needed / 2**30:.1f} GiB here; try again later"
        )


def grading_session(folder: Path) -> tuple[SparkSession, bool]:
    """The graders' session, and whether the caller started it (and must stop it).

    Inside a notebook's kernel (``grade()``) the kernel's session is active: the
    graders use it and never stop it. Otherwise the guards run, then a 1 GB session
    starts, with the jars and DuckDB's delta extension that ``lakehouse setup``
    installs (fetched here on a fresh CI runner).
    """
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        _require_delta(active)
        return active, False
    guard_shared_pc()
    from ridequeues.lakehouse import duckdb_delta, jars
    from ridequeues.lakehouse.spark import get_spark

    settings = Settings(
        _env_file=None, data_dir=folder, spark_cores=CORES, spark_driver_memory=MEMORY
    )
    jars.ensure_jars(settings.spark_jars_dir, windows=os.name == "nt")
    duckdb_delta.install()
    return get_spark(settings, app_name=APP_NAME), True


def practice_spark(*, ui: bool = True, memory: str = MEMORY) -> SparkSession:
    """This kernel's one Spark session, for exploring in a notebook (spec Section 8).

    Starts it after the guards, with the Spark UI on 127.0.0.1:4040 when ``ui``; a
    second call returns the same session. Spark's web UI binds to ``SPARK_LOCAL_IP``
    (to every address without it), not to ``spark.driver.bindAddress``, so the
    variable is set before the JVM starts.
    """
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        _require_delta(active)
        return active
    guard_shared_pc(memory)
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    from ridequeues.lakehouse.spark import get_spark, jvm_pid

    settings = Settings(
        _env_file=None,
        data_dir=practice_data("notebook"),
        spark_cores=CORES,
        spark_driver_memory=memory,
    )
    extra = {"spark.ui.enabled": "true"} if ui else None
    spark = get_spark(settings, app_name=APP_NAME, extra_conf=extra)
    jvm = spark.sparkContext._jvm  # the kit's own check only; owner code never uses _jvm
    java = jvm.java.lang.System.getProperty("java.version") if jvm is not None else "?"
    delta = importlib.metadata.version("delta-spark")
    print(f"Spark {spark.version}, Delta {delta}, Java {java}, JVM process {jvm_pid(spark)}")
    if ui:
        print("Spark UI: http://127.0.0.1:4040")
    print(f"Available memory: {guards.available_memory() / 2**30:.1f} GiB")
    return spark


def _require_delta(spark: SparkSession) -> None:
    if DELTA_EXTENSION not in (spark.conf.get("spark.sql.extensions", "") or ""):
        raise RuntimeError(
            "This kernel's Spark session was not started by the practice kit (it has no "
            "Delta Lake): restart the kernel and run the setup cell first"
        )
