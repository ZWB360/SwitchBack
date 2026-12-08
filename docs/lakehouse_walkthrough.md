# The lakehouse: a walkthrough

This explains learning modules 3a, 3b, 3c-A and 3c-B: a **lakehouse** built with
PySpark and Delta Lake beside the dbt warehouse. Each raw Parquet file lands exactly once
in a **bronze** table, and **silver** rebuilds dbt's staging and core tables in
Spark with exactly dbt's rules, checked row for row against dbt. dbt still
builds gold (the marts the dashboard reads) from raw. Part
3b makes the lakehouse safe to run beside the live service and adds the
ride history and the live check. Part 3c-A keeps silver current with an
incremental refresh that provably equals a full one, and Part 3c-B lands the
JSON evidence in bronze (part E).

A lakehouse keeps its tables as open files in folders, like a data lake, and
adds what a warehouse has: transactions, schemas and history. Its layers are
called **medallion** layers: bronze (data as it landed), silver (cleaned, one
row per fact) and gold (ready for use).

The parts, lettered as in the specs (part E, the JSON evidence, came with
module 3c-B):

- **Part A: Spark in brief**: driver and executors, DataFrames, lazy
  evaluation, `explain()`, PySpark versus Spark, ANSI mode, and the session
  factory line by line.
- **Part C: Delta Lake**: the transaction log, history, time travel,
  `OPTIMIZE`, `ZORDER`, `VACUUM`, and reading Delta from DuckDB.
- **Part D: Bronze with Structured Streaming**: sources, sinks, checkpoints,
  `availableNow`, exactly-once, one query per day, sealing and `reset`.
- **Part E: The JSON evidence** (module 3c-B): bytes versus text, checksums,
  `foreachBatch` and idempotent writes, rescued data and its limits, and how
  `check` reconciles the evidence with bronze.
- **Part F: Silver**: window functions, de-duplication, where DuckDB and Spark
  disagree, and why the old `transform_wait_times` differs.
- **Part F2: Ride history** (3b): gaps and islands, three-valued logic, the
  retired rows, and `ride_key`.
- **Part F3: Incremental silver** (3c-A): dirty polls and readings with the
  proof, finding new bronze rows with a Delta stream, the stored plan and time
  travel, a delete-then-insert `MERGE` with partition pruning, tie-breakers, the
  state, the fingerprint and the release, and the property test.
- **Part G: Equivalence testing and chispa**.
- **Part H: Operating it**: the commands, the writer lock, run records, checks,
  disk and memory.
- **Part J: Running beside the live service** (3b): job objects, the gate and
  the launcher race, priority classes and memory priority, why a paused JVM
  keeps its memory, `-Xms`, the guards, `--live` and the pilot.
- **Part K: The live check** (3b): pinning a version, the two-sided ledger,
  order-independent hashing, why XOR fails, and triage.
- **Appendix B** (optional): making Spark work on Windows, one error at a time.
- **Appendix I** (optional): WSL 2 and Ubuntu.

**Doing the [practice track](../practice/README.md)?** Read only the sections a
step's brief lists under "Read before you start": A6 a, F2, F2.2's code block,
F2.6, F3.5, F3.7 and F3.11 b print answers, so read them after you pass.

Read a part top to bottom once, then do its exercises. The exercises build on
each other: part C's first exercise builds the lakehouse that parts D to H use.

**Status (2026-10-22):** built test-first on branch `module-3-lakehouse`,
awaiting the owner's review. Nothing is rolled out: the live service runs none
of it, `data/live` has no lakehouse, and no worker or schedule was added. Every
output below is real. It was produced on 2026-10-22 on this PC against the
worktree's `data/demo` (made by `ridequeues demo --days 28`, ending 2026-10-22
14:00 UTC); a fresh demo has other dates, so your days, ids and timings will
differ. Appendix I was written but not run, because WSL 2 is not installed.

**Status of 3b (2026-10-23):** built test-first on branch `module-3b-lakehouse`
(stacked on `module-3-lakehouse`), awaiting the owner's review. Nothing is rolled
out, and every `--live` run refuses until PR #6 is merged. Parts F2, J and K were
run on 2026-10-23 in that branch's worktree, against its own `data/demo` (the
same generator and seed, ending 2026-10-23 14:00 UTC), while the live service
ran beside them. Parts A to D and F to H show 3a's code: with 3b's, bronze
knows nine datasets and silver has six tables, so their `status`, `check` and
run records list more.

Part E was added on 2026-10-23 on branch `module-3c-evidence` (module 3c-B,
stacked on 3b) and awaits review too; nothing of it is rolled out. The demo has
no evidence, so its outputs come from a small synthetic folder its first
exercise writes (E8). They were made again the same day, after a code review
changed what plain `bronze` lands and what `check` reports.

**Status of 3c-A (2026-10-23):** built test-first on branch
`module-3c-fresh-silver` (stacked on `module-3b-lakehouse`), awaiting the
owner's review; nothing is rolled out, and `--live` still refuses until PR #6 is
merged. Part F3 was run on 2026-10-23 in that branch's worktree, on a copy of
its demo's raw files, while the live service ran beside it. With 3c-A's code,
three silver tables are split into day folders, and every full refresh also
records silver's state and release (F3.9); earlier parts' outputs show the
tables as 3a and 3b wrote them.

**Update, 2026-10-24:** all four parts are merged (3a, 3b and 3c-B as PRs #8,
#9 and #10 on 2026-10-23, 3c-A as PR #12 on 2026-10-24), and the owner
accepted every decision listed by then. The module 2 follow-ups (PR #6) are
merged and live, so `--live` runs. Module 3's live rollout began on
2026-10-24 with the setup, the pilot, the Parquet backfill and the first
silver build, so `data/live` now has a lakehouse. The live check then failed
twice: on 2026-10-24 when Windows paged its JVM out (PR #14 fixed that), and
on 2026-10-25 when its comparison ran out of memory (PR #15 fixes that). The
evidence backfill and the hourly refreshes come last. The outputs below were
made on demo data before the rollout and are unchanged.

## The idea in dbt terms

| dbt | Lakehouse 3a | Where |
| --- | --- | --- |
| `raw_*` tables loaded from the landed files, through compaction | **Bronze**: one Delta table per raw dataset; each file's rows are appended once | `lakehouse/bronze.py` |
| `warehouse_loaded_batches` remembers which batches were loaded | A **streaming checkpoint** per dataset and day remembers which files were read | `_ckpt/` (part D) |
| Staging and core models (`stg_*`, `int_complete_polls`, `fact_wait_observation`) | **Silver**: the same five tables, built by PySpark from bronze | `lakehouse/silver.py` |
| `materialized='table'`: a full rebuild each run | Each silver run rebuilds all five tables and replaces each in one commit | `run_silver` |
| `materialized='incremental'` with `is_incremental()` and the `delete+insert` strategy (3c-A) | `lakehouse refresh`: only the polls and readings bronze's new rows can change, replaced by a delete-then-insert `MERGE`, ending with exactly what a full refresh builds | `lakehouse/refresh.py` (part F3) |
| Jinja macros (`minutes_between`, `local_ts`, ...) | Functions that reproduce DuckDB's exact behaviour in Spark | `lakehouse/rules.py` |
| `dbt test` | `ridequeues lakehouse check`, and tests that compare silver with dbt | `maintenance.py`, `equivalence.py` |
| `vars` in `dbt_project.yml` | Read from the same file (`max_wait_minutes`) or from Settings (`stale_after_minutes`), as dbt gets them | `rules.dbt_var` |
| The published DuckDB file | Delta tables under `data/<dataset>/lakehouse/`, readable by Spark and by DuckDB | part C |

```mermaid
flowchart LR
  raw["raw/ Parquet files<br/>(the collector)"] -->|"Structured Streaming,<br/>one query per day"| bronze["bronze/ Delta tables"]
  bronze -->|"PySpark, full refresh"| silver["silver/ Delta tables"]
  raw -->|"compaction and dbt"| dbt["dbt warehouse<br/>(DuckDB)"]
  silver -. "equivalence check" .- dbt
  dbt --> gold["gold marts, dashboard"]
```

## Before the exercises

Run everything in Git Bash from the worktree root:

```bash
cd /d/Repos/RideQueues/.worktrees/module-3-lakehouse
PY=.venv/Scripts/python.exe
LAB=~/rq-lab && mkdir -p $LAB   # the exercise scripts go here, outside the repository
```

The worktree's `.venv` needs the spark extra
(`uv sync --frozen --extra spark --extra azure`), and `JAVA_HOME` must point at
Java 17. Build the demo if `data/demo` is missing
(`$PY -m ridequeues.cli demo --days 28`), then fetch Delta's jars and DuckDB's
`delta` extension once:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse setup
```

```text
{
  "jars": [
    "C:\\Users\\User\\.ridequeues\\spark-jars\\delta-4.4.1\\delta-spark_4.2_2.13-4.4.1.jar",
    "C:\\Users\\User\\.ridequeues\\spark-jars\\delta-4.4.1\\delta-storage-4.4.1.jar",
    "C:\\Users\\User\\.ridequeues\\spark-jars\\delta-4.4.1\\hadoop-bare-naked-local-fs-0.1.0.jar"
  ],
  "java": "openjdk version \"17.0.18\" 2026-01-20",
  "pyspark": "4.2.0",
  "duckdb": "1.5.5",
  "duckdb_delta": "45c4087"
}
```

The exercises start from a demo with no lakehouse. If `data/demo/lakehouse`
exists from an earlier try, remove it (`rm -rf data/demo/lakehouse`; the demo's
lakehouse is always rebuilt from its raw files).

Each exercise script is printed in full: save it under `$LAB` with the name
given and run it with `$PY $LAB/<name>`. Keep the `lab_` prefix. Python puts a
script's folder first on its import path, so a script named `delta.py` or
`pyspark.py` would hide the real package.

What you will see besides the output shown:

- Spark writes warnings to standard error; the outputs below show standard
  output only. Every start on this PC prints
  `WARNING: Using incubator modules: jdk.incubator.vector` (a Java notice),
  `WARN Shell: Did not find winutils.exe` (harmless here, see Appendix B) and
  `WARN NativeCodeLoader: Unable to load native-hadoop library` (Hadoop's
  optional native code is absent, so it uses its Java code). A running job
  draws a progress bar such as `[Stage 0:>  (0 + 2) / 10]`. Streaming queries
  add `WARN ResolveWriteToStream: spark.sql.adaptive.enabled is not supported in
  streaming DataFrames/Datasets` (Spark's adaptive planning is for batch
  queries only).
- A script may end with lines such as
  `SUCCESS: The process with PID 61904 (child process of PID 37892) has been terminated.`
  On Windows PySpark ends its JVM at exit with `taskkill`; the lakehouse
  commands hide these lines (H1).

---

## Part A: Spark in brief

### A1. Driver, executors, partitions and tasks

Spark is an engine for tables too big to handle comfortably in one process: it
splits the work into small pieces and runs them in parallel. It is written in
Scala and runs in a Java virtual machine (JVM).

- The **driver** is the process that holds your session, turns your code into a
  plan and hands out the work.
- An **executor** is a process that does the work. On a cluster each worker
  machine runs one or more executor JVMs.
- A **partition** is a slice of a table's rows, and a **task** is the work on
  one partition. Tasks that can run without exchanging rows form a **stage**. A
  **shuffle** moves rows between partitions so that rows with the same key meet
  in one task; `groupBy`, window functions and joins need one, and plans show it
  as `Exchange`.

RideQueues runs Spark in **local mode**, master `local[2]`: one JVM beside
Python is the driver and also runs the tasks itself, on two threads. There are
no separate executors and no cluster, so at most two tasks run at once. The same
code runs on a Databricks cluster (module 6) with many executors.

### A2. DataFrames, lazy evaluation and `explain()`

A **DataFrame** is a table-shaped plan: named, typed columns and the steps that
compute the rows. The rows live in the JVM; Python holds a handle. Methods such
as `where`, `select`, `groupBy`, `join` and `withColumn` are *transformations*:
each returns a new, longer plan and computes nothing. That is **lazy
evaluation**. An **action** (`count`, `collect`, `show`, writing a table) makes
Spark optimize the whole plan and run it.

Waiting for the action lets Spark see the whole plan first. In exercise a it
reads only the two columns the query uses (*column pruning*) and hands the
filter to the Parquet reader, which skips row groups whose statistics rule it
out (*predicate pushdown*). `explain()` prints the physical plan Spark will run;
read it from the bottom up.

Two things do happen early. Creating a DataFrame over files lists the files,
because the plan needs them (and with no declared schema Spark also opens a
file to infer one). And each transformation is *analyzed* at once: Spark checks
that every column and function exists, so a misspelt column fails where the
DataFrame is built, not at the action.

### A3. PySpark versus Spark

PySpark is Spark's Python API. Each call is forwarded to the driver JVM through
**Py4J**, a library that lets Python call Java objects over a local socket, and
DataFrame work runs inside the JVM at Java speed. Python code runs only where
you give Spark a Python function to apply to rows: a *UDF* (user-defined
function), an RDD `map`, or `createDataFrame` from Python objects. For those
Spark starts **Python worker** processes, and `PYSPARK_PYTHON` names the
interpreter they use (Appendix B shows what happens without it). Every row then
travels to Python and back, which is slow, so bronze builds its `_source_file`
column from Spark's own string functions instead of a Python function
(`source_file_column` in `bronze.py`).

The `pyspark` package from PyPI contains Spark itself: its jars (zip files of
compiled Java classes), including the Hadoop 3.5.0 client. It needs only Java.
**Hadoop** is the storage library Spark uses to read and write files; on Windows
it normally relies on a native helper, `winutils.exe` (Appendix B).

### A4. ANSI mode

Spark 4 turns on **ANSI SQL mode** by default (`spark.sql.ansi.enabled=true`):
a cast that cannot succeed, an integer overflow, a division by zero or an
impossible date raises an error instead of quietly giving `NULL` or a wrapped
number, as Spark 3 did. Exercise b runs each case with ANSI on, with it off, and
in DuckDB, which mostly agrees with ANSI Spark.

3a keeps it on. Silver must equal dbt exactly, and a silent `NULL` would hide a
mismatch in a column nobody looks at. Bronze relies on it too: a `dt=` folder
whose name is not a date fails the query instead of landing rows without a day
(`_with_metadata` in `bronze.py`). Where `NULL` is the wanted answer, Spark has
`try_cast`, `try_add` and `try_divide`.

### A5. The session factory, line by line

Every Spark session comes from one function, `get_spark(settings)` in
[lakehouse/spark.py](../src/ridequeues/lakehouse/spark.py):

| Setting | Value | Why |
| --- | --- | --- |
| master | `local[N]`, `N = RQ_SPARK_CORES` (default 2) | One JVM with N task threads; this PC also runs the collector, the dashboard and dbt builds of about 27 GB |
| `spark.driver.memory` | `RQ_SPARK_DRIVER_MEMORY` (default `2g`) | The JVM's heap; in local mode the driver does all the work |
| `-XX:ActiveProcessorCount=N` | in `spark.driver.extraJavaOptions` | The JVM sizes its garbage-collector and compiler threads for N processors, not 20 |
| `spark.driver.extraClassPath` | the pinned Delta jars | Never `spark.jars.packages` (below) |
| `spark.sql.extensions`, `spark.sql.catalog.spark_catalog` | Delta's | Delta's SQL (`OPTIMIZE`, `VACUUM`, `DESCRIBE HISTORY`) and tables |
| `spark.sql.session.timeZone` | `UTC`, checked by `assert_utc` after start | Spark turns timestamps into text and dates in the session zone, and silver's keys must match dbt's UTC text |
| `spark.sql.parquet.outputTimestampType` | `TIMESTAMP_MICROS` | Microsecond UTC instants, not the legacy INT96 encoding (module 2) |
| `spark.sql.shuffle.partitions` | `N * 2`, so 4 | Spark's default of 200 would mean 200 mostly empty tasks on two cores |
| `spark.databricks.delta.snapshotPartitions`, `spark.sql.sources.parallelPartitionDiscovery.parallelism` | 2 and 4 | The defaults (50 and 10,000 tasks) are sized for clusters |
| `spark.network.timeout` | `600s` (default 120 s) | In local mode the driver is the only executor, in the same process, so this only decides how long a silent JVM may pause before Spark removes that executor and fails the run. A live check failed that way on 2026-10-24, when Windows paged the JVM out for a dbt build for over two minutes |
| `spark.ui.enabled`, `spark.driver.host`, `spark.driver.bindAddress` | `false`, `127.0.0.1` | No web UI, and nothing listening beyond this PC |
| `spark.sql.warehouse.dir` | `<lakehouse>/_spark` | Tables are addressed by path, but Spark wants a warehouse folder; this keeps it out of the working directory |
| `PYSPARK_PYTHON`, `PYSPARK_DRIVER_PYTHON` | the running interpreter | Python workers use the project's Python, not the Microsoft Store stub (Appendix B) |
| Windows only: `spark.hadoop.fs.file.impl`, `spark.delta.logStore.file.impl`, `spark.sql.streaming.checkpointFileManagerClass`, `-Dhadoop.home.dir` | the bare local file system, `LocalLogStore`, the file-system checkpoint manager, an empty Hadoop home | Spark writes local files without `winutils.exe` (Appendix B). Linux runs Spark's defaults, as CI, WSL 2 and Databricks do |

Two kinds of setting behave differently. **JVM settings** (heap, class path,
Java options) are fixed when the JVM starts, which happens with the first
session a Python process builds; PySpark never stops that JVM, not even on
`spark.stop()`. **SQL settings** (time zone, shuffle partitions) belong to a
session: they can change, and sessions that share the JVM
(`spark.newSession()`) can differ. Exercise c shows both.

Delta's own quickstart builds the session this way:

```python
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.master("local[2]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
```

`configure_spark_with_delta_pip` adds one setting,
`spark.jars.packages=io.delta:delta-spark_4.2_2.13:4.4.1`, which makes Spark's
launcher fetch Delta's jars from Maven Central with **Ivy** (a Java dependency
resolver) at every start. RideQueues does not use it
([jars.py](../src/ridequeues/lakehouse/jars.py)): Ivy also pulled Hadoop 3.4.2
client jars, which clash with the Hadoop 3.5.0 inside PySpark 4.2; on Windows,
jars delivered as packages make Spark call Hadoop's `chmod`, which needs
`winutils.exe`; and a job should not need the network. Instead
`ridequeues lakehouse setup` downloads exactly three jars once and checks each
one's size, SHA-256 and SHA-1 against pins in the code. Jobs only read them.
`setup` also installs DuckDB's `delta` extension (part C5), the lakehouse's only
other download.

### A6. Exercises

**a) Build a plan, read it, then run it.** Save as `lab_a_lazy.py`:

```python
"""Part A, exercise a: build a plan, look at it, then run it."""

import time
from pathlib import Path

from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.ingestion.storage import WAIT_TIMES_SCHEMA
from ridequeues.lakehouse.sources import arrow_to_spark
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo")))
wait_times = Path("data/demo/raw/wait_times").absolute().as_posix()

started = time.monotonic()
raw = (
    spark.read.schema(arrow_to_spark(WAIT_TIMES_SCHEMA))  # declared, so no file is sampled
    .option("recursiveFileLookup", "true")  # every file below; no columns from folder names
    .option("pathGlobFilter", "*.parquet")
    .parquet(wait_times)
)
print(f"files listed in {time.monotonic() - started:.3f} s")

started = time.monotonic()
long_waits = (
    raw.where(F.col("wait_minutes") >= 60)
    .groupBy("park_id")
    .agg(F.count(F.lit(1)).alias("readings_of_an_hour_or_more"))
)
print(f"plan built in {time.monotonic() - started:.3f} s")
long_waits.explain()
print("input partitions:", raw.rdd.getNumPartitions())

started = time.monotonic()
rows = long_waits.collect()  # the action: only now does Spark read any rows
print(f"action ran in {time.monotonic() - started:.1f} s")
for row in sorted(rows):
    print(row["park_id"], row["readings_of_an_hour_or_more"])
```

```bash
$PY $LAB/lab_a_lazy.py
```

```text
files listed in 0.860 s
plan built in 0.218 s
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- HashAggregate(keys=[park_id#1L], functions=[count(1)])
   +- Exchange hashpartitioning(park_id#1L, 4), ENSURE_REQUIREMENTS, [plan_id=15]
      +- HashAggregate(keys=[park_id#1L], functions=[partial_count(1)])
         +- Project [park_id#1L]
            +- Filter (isnotnull(wait_minutes#8L) AND (wait_minutes#8L >= 60))
               +- FileScan parquet [park_id#1L,wait_minutes#8L] Batched: true, DataFilters: […], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/D:/…/data/demo/raw/..., PartitionFilters: [], PushedFilters: [IsNotNull(wait_minutes), GreaterThanOrEqual(wait_minutes,60)], ReadSchema: struct<park_id:bigint,wait_minutes:bigint>


input partitions: 10
action ran in 1.8 s
1 4556
4 2040
6 2034
51 4614
56 3734
64 2260
160 3436
275 4138
```

The wait-times contract has twelve columns; `ReadSchema` names two. Questions:
no row was read before the action, so what did "plan built in 0.218 s" spend its
time on? (Change `"park_id"` to `"park"` in `groupBy` and see which line
fails.) Which line is the shuffle, and why does it make 4 partitions? Why does
the count appear twice, as `partial_count(1)` and `count(1)`?

**b) Watch ANSI mode refuse.** Save as `lab_a_ansi.py`:

```python
"""Part A, exercise b: ANSI mode turns a silent NULL into an error."""

from pathlib import Path

import duckdb

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo")))
legacy = spark.newSession()  # the same JVM, with its own SQL settings
legacy.conf.set("spark.sql.ansi.enabled", "false")  # Spark 3's default
print("spark.sql.ansi.enabled:", spark.conf.get("spark.sql.ansi.enabled"))

QUERIES = (
    "SELECT CAST('12a' AS INT)",
    "SELECT try_cast('12a' AS INT)",
    "SELECT 2147483647 + 1",
    "SELECT 1 / 0",
    "SELECT to_date('2026-13-01', 'yyyy-MM-dd')",
)


def spark_result(session, sql: str) -> str:
    try:
        return repr(session.sql(sql).first()[0])
    except Exception as error:  # PySpark names each error with a condition
        return f"error {error.getCondition()}"


def duckdb_result(sql: str) -> str:
    sql = sql.replace("to_date('2026-13-01', 'yyyy-MM-dd')", "strptime('2026-13-01', '%Y-%m-%d')")
    sql = sql.replace("try_cast(", "TRY_CAST(")
    try:
        return repr(duckdb.sql(sql).fetchone()[0])
    except duckdb.Error as error:
        return f"error {type(error).__name__}"


for sql in QUERIES:
    print(sql)
    print("  Spark 4 (ANSI):", spark_result(spark, sql))
    print("  ANSI off:      ", spark_result(legacy, sql))
    print("  DuckDB:        ", duckdb_result(sql))
```

```bash
$PY $LAB/lab_a_ansi.py
```

```text
spark.sql.ansi.enabled: true
SELECT CAST('12a' AS INT)
  Spark 4 (ANSI): error CAST_INVALID_INPUT
  ANSI off:       None
  DuckDB:         error ConversionException
SELECT try_cast('12a' AS INT)
  Spark 4 (ANSI): None
  ANSI off:       None
  DuckDB:         None
SELECT 2147483647 + 1
  Spark 4 (ANSI): error ARITHMETIC_OVERFLOW
  ANSI off:       -2147483648
  DuckDB:         error OutOfRangeException
SELECT 1 / 0
  Spark 4 (ANSI): error DIVIDE_BY_ZERO
  ANSI off:       None
  DuckDB:         inf
SELECT to_date('2026-13-01', 'yyyy-MM-dd')
  Spark 4 (ANSI): error CANNOT_PARSE_TIMESTAMP
  ANSI off:       None
  DuckDB:         error InvalidInputException
```

Standard error also shows each refused query as a JSON line from PySpark's
`SQLQueryContextLogger`, with the full message (for example "Use `try_divide`
to tolerate divisor being 0"). Questions: with ANSI off, which answer is not
`NULL` but a wrong number? DuckDB gives `inf` for `1 / 0`: what type does its
`/` return for two integers (try `SELECT typeof(1 / 2)` in DuckDB)? Where in
silver would replacing `cast` with `try_cast` hide a bug?

**c) See what the factory set.** Save as `lab_a_session.py`:

```python
"""Part A, exercise c: what the session factory set, and what the JVM sees."""

import os
from pathlib import Path

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark, jvm_pid

settings = Settings(data_dir=Path("data/demo"))
spark = get_spark(settings)
for key in (
    "spark.master",
    "spark.driver.memory",
    "spark.driver.extraJavaOptions",
    "spark.sql.session.timeZone",
    "spark.sql.shuffle.partitions",
    "spark.sql.warehouse.dir",
):
    print(f"{key} = {spark.conf.get(key)}")
runtime = spark.sparkContext._jvm.java.lang.Runtime.getRuntime()
print("default parallelism:", spark.sparkContext.defaultParallelism)
print("JVM processors:", runtime.availableProcessors())
print("JVM max heap MiB:", runtime.maxMemory() // 2**20)
print("Python pid:", os.getpid(), " JVM pid:", jvm_pid(spark))

# Ask again with other settings: the session (and its JVM) already exists.
again = get_spark(
    settings, extra_conf={"spark.driver.memory": "4g", "spark.sql.shuffle.partitions": "8"}
)
print("same session:", again is spark)
print("JVM max heap MiB now:", runtime.maxMemory() // 2**20)
print("shuffle partitions now:", again.conf.get("spark.sql.shuffle.partitions"))
```

```bash
$PY $LAB/lab_a_session.py
```

```text
spark.master = local[2]
spark.driver.memory = 2g
spark.driver.extraJavaOptions = -XX:ActiveProcessorCount=2 -Dhadoop.home.dir=C:/Users/User/.ridequeues/spark-jars/delta-4.4.1/hadoop-home
spark.sql.session.timeZone = UTC
spark.sql.shuffle.partitions = 4
spark.sql.warehouse.dir = file:/D:/Repos/RideQueues/.worktrees/module-3-lakehouse/data/demo/lakehouse/_spark
default parallelism: 2
JVM processors: 2
JVM max heap MiB: 2048
Python pid: 46132  JVM pid: 35236
same session: True
JVM max heap MiB now: 2048
shuffle partitions now: 8
```

Standard error explains the last three lines:
`WARN SparkSession: Using an existing Spark session; only runtime SQL configurations will take effect.`
Questions: which of the two settings asked for the second time took effect,
and what would you do to run a job with a 4 GB heap? Why does a JVM on a
20-processor PC report 2 processors? Which process would you watch in Task
Manager to see Spark's memory?

---

## Part C: Delta Lake

### C1. A folder of Parquet files and a transaction log

**Delta Lake** is a table format: a Delta table is a folder of ordinary Parquet
data files plus a `_delta_log/` folder, the **transaction log**. The log is a
sequence of numbered commits, `00000000000000000000.json`, `...001.json` and so
on, each a list of *actions*, one JSON object per line:

- `protocol`: the reader and writer versions a client needs. Every lakehouse
  table is at 1 and 2, with no optional table features (such as deletion
  vectors or column mapping), so DuckDB reads them all (spec Section 3).
- `metaData`: the schema and the partition columns.
- `add` and `remove`: a data file joining or leaving the table. Each `add`
  carries `stats`: the file's row count and each column's minimum, maximum and
  null count (for the first 32 columns). A reader can skip a file whose range
  rules out a filter, which is called *data skipping*.
- `commitInfo`: what the commit did (`WRITE`, `STREAMING UPDATE`, `OPTIMIZE`...)
  with its metrics.
- `txn`: a streaming query's progress, part D's exactly-once bookkeeping.

Version *n* of the table is what commits 0 to *n* add up to: every file added
and not removed since. A writer first writes its new data files, which no reader
looks at yet, then writes the next commit file in one step; the table changes
only when that file appears, so readers see the old version or the new one,
never a mix. Two writers cannot both create commit 5. On Windows `LocalLogStore`
guarantees that only inside one JVM, which is why the lakehouse allows one
writer at a time (H2).

Every 10 commits Delta also writes a **checkpoint** of the log,
`00000000000000000010.checkpoint.parquet`: the whole table state in one Parquet
file, with `_last_checkpoint` pointing at the newest, so a reader does not
replay hundreds of JSON files. This is a different thing from part D's
streaming checkpoint, which only shares the name. Other files you will meet:
`00000000000000000000.crc` is Delta's summary of the table at that version (file
count, size), hidden `.<name>.crc` files beside data and log files are Hadoop's
per-file checksums, and the empty `_staged_commits/` folder belongs to
*coordinated commits*, a newer commit protocol for tables a catalog manages,
unused here.

### C2. Versions, history and time travel

``DESCRIBE HISTORY delta.`<path>` `` lists the commits, newest first. Because old
data files stay on disk after a commit removes them, any version can still be
read: `spark.read.format("delta").option("versionAsOf", 0).load(path)` (or
`timestampAsOf`) is **time travel**. It is also why an overwrite is safe:
silver's full refresh writes new files and one commit that removes the old
ones, and a query that started on the old version finishes on it.

The flip side: the folder holds every version's files, so only a reader that
follows the log sees the table. A plain Parquet reader pointed at the folder
reads them all, as exercise b shows.

### C3. `OPTIMIZE` and `ZORDER`

Many small files make every read slow: each file costs an open, a footer read
and a task's share of scheduling. `OPTIMIZE` rewrites a table's small files as
fewer large ones (up to 1 GB by default) in one commit; the old files stay for
time travel. `OPTIMIZE ... WHERE _source_day = '2026-10-01'` touches only that
partition, and a partition already in one file is left alone without a commit.
`lakehouse maintain` runs it once for each newly sealed bronze day (H5).

`OPTIMIZE ... ZORDER BY (columns)` also re-sorts the rows while rewriting. A
*Z-order* interleaves the bits of several columns' values, so rows close in all
of them land in the same file; with one column it is a sort. Afterwards each
file covers a narrow range of those columns, and data skipping can ignore most
files for a filter on them. Z-ordering is not incremental: every run rewrites
every file of the partitions it covers. On bronze that would rewrite all of
history on every run, so bronze is never Z-ordered (spec Section 7). Exercise d
shows it on silver instead.

### C4. `VACUUM` and retention

`VACUUM` deletes the files that no version inside the retention period needs:
files a later commit removed, and leftovers of failed writes. The retention is
the table property `delta.deletedFileRetentionDuration`, 7 days by default,
which the lakehouse never changes; Delta's retention check refuses a shorter
`RETAIN` (`DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT`), and Delta 4.4.1 ignores
`RETAIN n HOURS` for any n above 0 with a warning. `VACUUM ... DRY RUN` lists
what it would delete. Time travel reaches only versions whose files survive;
the log's own JSON files are kept 30 days (`delta.logRetentionDuration`) and
tidied when a checkpoint is written.

### C5. Reading Delta from DuckDB

DuckDB's `delta` extension reads the log too: `LOAD delta;`, then `SELECT ...
FROM delta_scan('<table folder>')`. DuckDB keeps optional features like this in
*extensions*, files it downloads from its own repository into a per-user folder
(`~/.duckdb/extensions/<DuckDB version>/<platform>`). `lakehouse setup` runs
`INSTALL delta` once, which downloads it (an `INSTALL` of an installed extension
does nothing), and prints its version as `duckdb_delta`. `lakehouse check` uses
it to prove every table stays readable outside Spark, and the equivalence tests
use it to compare silver with dbt's warehouse (part G); both only `LOAD` it, with
DuckDB's automatic installs turned off, so they never download. Without it,
`check` reports `duckdb_unavailable` and says to run `setup`. Spark's
`timestamp` columns arrive as `TIMESTAMP WITH TIME ZONE`.

### C6. Exercises

**a) Build the lakehouse and read a commit by hand.** This builds bronze and
silver for the whole demo; parts D and F explain the two halves.

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse run
```

```text
{
  "run_id": "20261022T234933Z-40984312",
  "command": "run",
  "args": {},
  "status": "succeeded",
  "started_at": "2026-10-22T23:49:33.858464+00:00",
  "finished_at": "2026-10-22T23:51:13.502057+00:00",
  "duration_seconds": 99.64,
  "timings": {
    "bronze.wait_times": 48.843,
    "bronze.collection_log": 25.219,
    "bronze.parks": 0.484,
    "bronze.park_registry": 0,
    "silver.parks": 2.594,
    "silver.poll_log": 1.047,
    "silver.wait_polls": 7.937,
    "silver.complete_polls": 1.407,
    "silver.wait_readings": 6.657
  },
  "counts": {
    "bronze": {
      "wait_times": {
        "queries": 29,
        "rows": 1742492,
        "failed": 0,
        "days": {
          "2026-09-24": 816,
          "2026-09-25": 59988,
          …
        },
        "sealed": [
          "2026-09-24",
          …
          "2026-10-19"
        ],
        "reopened": []
      },
      "collection_log": {
        "queries": 29,
        "rows": 44864,
        …
      },
      "parks": {
        "queries": 1,
        "rows": 8,
        …
      },
      "park_registry": {
        "queries": 0,
        …
      }
    },
    "source_row": true,
    "silver": {
      "parks": {
        "version": 0,
        "rows": 8
      },
      …
      "wait_readings": {
        "version": 0,
        "rows": 871380
      }
    }
  },
  "errors": [],
  "peak_rss_bytes": 2797768704
}
```

It took 100 s and at most 2.6 GiB of memory here. Look at what it made:

```bash
ls data/demo/lakehouse data/demo/lakehouse/silver/parks data/demo/lakehouse/silver/parks/_delta_log
```

```text
data/demo/lakehouse:
_ckpt
_runs
_state
bronze
silver

data/demo/lakehouse/silver/parks:
_delta_log
part-00000-26e3aafb-8df6-4b2e-af4e-7e65bb934b67-c000.snappy.parquet

data/demo/lakehouse/silver/parks/_delta_log:
00000000000000000000.crc
00000000000000000000.json
_staged_commits
```

Save as `lab_c_log.py` (it needs no Spark):

```python
"""Part C, exercise a: read a Delta table's transaction log by hand (no Spark needed)."""

import json
import sys
from pathlib import Path

table = Path(sys.argv[1] if len(sys.argv) > 1 else "data/demo/lakehouse/silver/parks")
for commit in sorted((table / "_delta_log").glob("*.json")):
    print(commit.name)
    for line in commit.read_text(encoding="utf-8").splitlines():
        ((action, body),) = json.loads(line).items()  # each line holds one action
        if action == "commitInfo":
            print(f"  commitInfo: {body['operation']} {body.get('operationParameters')}")
            print(f"    metrics: {body.get('operationMetrics')}")
        elif action == "metaData":
            fields = json.loads(body["schemaString"])["fields"]
            names = ", ".join(field["name"] for field in fields[:4])
            print(f"  metaData: {len(fields)} columns ({names}, ...)")
            print(f"    partitioned by {body['partitionColumns']}")
        elif action == "add":
            stats = json.loads(body["stats"])
            low, high = stats["minValues"].get("park_id"), stats["maxValues"].get("park_id")
            print(f"  add: {body['path'][:24]}... {body['size']} bytes, {stats['numRecords']} rows")
            print(f"    stats: park_id from {low} to {high}")
        elif action == "remove":
            print(f"  remove: {body['path'][:24]}...")
        else:
            print(f"  {action}: {body}")
```

```bash
$PY $LAB/lab_c_log.py
```

```text
00000000000000000000.json
  commitInfo: WRITE {'mode': 'Overwrite', 'partitionBy': '[]', 'canOverwriteSchema': True}
    metrics: {'numFiles': '1', 'numRemovedFiles': '0', 'numRemovedBytes': '0', 'numOutputRows': '8', 'numOutputBytes': '6502'}
  metaData: 19 columns (park_id, park_name, operator, operator_id, ...)
    partitioned by []
  protocol: {'minReaderVersion': 1, 'minWriterVersion': 2}
  add: part-00000-26e3aafb-8df6... 6502 bytes, 8 rows
    stats: park_id from 1 to 275
```

Questions: where does the table keep its schema? How could a reader use
"park_id from 1 to 275" to answer `WHERE park_id = 999` without opening the
file? What would a higher `minReaderVersion` have meant for DuckDB?

**b) An overwrite keeps the old files.** Rebuild silver, read the log again,
then save `lab_c_overwrite.py`:

```python
"""Part C, exercise b: an overwrite keeps the old files; only the log says which are current."""

from pathlib import Path

import duckdb

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark

table = Path("data/demo/lakehouse/silver/parks").absolute().as_posix()
spark = get_spark(Settings(data_dir=Path("data/demo")))

history = spark.sql(f"DESCRIBE HISTORY delta.`{table}`")
history.select(
    "version", "operation", "operationParameters.mode", "operationMetrics.numOutputRows"
).show()
print("Parquet files in the folder:", len(list(Path(table).glob("*.parquet"))))
with duckdb.connect() as db:
    db.execute("INSTALL delta")
    db.execute("LOAD delta")
    every_file = db.sql(f"SELECT count(*) FROM read_parquet('{table}/*.parquet')").fetchone()
    current = db.sql(f"SELECT count(*) FROM delta_scan('{table}')").fetchone()
    print("DuckDB read_parquet of every file:", every_file[0])
    print("DuckDB delta_scan of the table:   ", current[0])

print("VACUUM would delete now:", spark.sql(f"VACUUM delta.`{table}` DRY RUN").count(), "files")
try:
    spark.sql(f"VACUUM delta.`{table}` RETAIN 0 HOURS")
except Exception as error:
    print("VACUUM ... RETAIN 0 HOURS refused:", error.getCondition())
```

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse silver
$PY $LAB/lab_c_log.py
$PY $LAB/lab_c_overwrite.py
```

```text
{
  "run_id": "20261022T235155Z-c866a490",
  "command": "silver",
  …
  "duration_seconds": 35.938,
  …
  "counts": {
    "silver": {
      "parks": {
        "version": 1,
        "rows": 8
      },
      …
  "peak_rss_bytes": 2402582528
}
00000000000000000000.json
  commitInfo: WRITE {'mode': 'Overwrite', 'partitionBy': '[]', 'canOverwriteSchema': True}
  …
00000000000000000001.json
  commitInfo: WRITE {'mode': 'Overwrite', 'partitionBy': '[]', 'canOverwriteSchema': True}
    metrics: {'numFiles': '1', 'numRemovedFiles': '1', 'numRemovedBytes': '6502', 'numOutputRows': '8', 'numOutputBytes': '6502'}
  add: part-00000-9c3f015d-a1d0... 6502 bytes, 8 rows
    stats: park_id from 1 to 275
  remove: part-00000-26e3aafb-8df6...
+-------+---------+---------+-------------+
|version|operation|     mode|numOutputRows|
+-------+---------+---------+-------------+
|      1|    WRITE|Overwrite|            8|
|      0|    WRITE|Overwrite|            8|
+-------+---------+---------+-------------+

Parquet files in the folder: 2
DuckDB read_parquet of every file: 16
DuckDB delta_scan of the table:    8
VACUUM would delete now: 0 files
VACUUM ... RETAIN 0 HOURS refused: DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT
```

Questions: which action in `00000000000000000001.json` tells a Delta reader to
skip the first file? Why would `RETAIN 0 HOURS` be dangerous for a query that
started on version 0 a minute ago? On which date could `VACUUM` first delete
that file?

**c) Travel through bronze's history.** Each bronze day is its own streaming
query, and each query's batch is one commit. Save as `lab_c_timetravel.py`:

```python
"""Part C, exercise c: every streaming batch is a version, and old versions stay readable."""

from pathlib import Path

from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark

table = Path("data/demo/lakehouse/bronze/wait_times")
path = table.absolute().as_posix()
spark = get_spark(Settings(data_dir=Path("data/demo")))

history = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").orderBy("version")
print("versions:", history.count())
history.select(
    "version",
    "operation",
    F.substring("operationParameters.queryId", 1, 8).alias("query"),
    "operationParameters.epochId",
    "operationMetrics.numOutputRows",
).show(3)

latest = history.agg(F.max("version")).first()[0]
for version in (0, 1, latest):
    frame = spark.read.format("delta").option("versionAsOf", version).load(path)
    days = frame.select("_source_day").distinct().count()
    print(f"version {version}: {frame.count():,} rows from {days} day(s)")

log = sorted(entry.name for entry in (table / "_delta_log").iterdir())
print("log checkpoints:", [name for name in log if "checkpoint" in name])
```

```bash
$PY $LAB/lab_c_timetravel.py
```

```text
versions: 29
+-------+----------------+--------+-------+-------------+
|version|       operation|   query|epochId|numOutputRows|
+-------+----------------+--------+-------+-------------+
|      0|STREAMING UPDATE|f4bb090a|      0|          816|
|      1|STREAMING UPDATE|0c8264ad|      0|        59988|
|      2|STREAMING UPDATE|7d9361a5|      0|        63444|
+-------+----------------+--------+-------+-------------+
only showing top 3 rows
version 0: 816 rows from 1 day(s)
version 1: 60,804 rows from 2 day(s)
version 28: 1,742,492 rows from 29 day(s)
log checkpoints: ['.00000000000000000010.checkpoint.parquet.crc', '.00000000000000000020.checkpoint.parquet.crc', '._last_checkpoint.crc', '00000000000000000010.checkpoint.parquet', '00000000000000000020.checkpoint.parquet', '_last_checkpoint']
```

Questions: every version has a different query and an `epochId` (batch number)
of 0; what does that say about how bronze ran? Which two days make version 1's
60,804 rows? Why does silver `parks` have no `checkpoint.parquet`?

**d) Z-order a silver table.** This rewrites silver `wait_polls` (the next
`lakehouse silver` replaces it anyway), so the script holds the writer lock
while it does (H2). A small maximum file size makes several files out of the
demo's 7 MB. Save as `lab_c_zorder.py`:

```python
"""Part C, exercise d: Z-order a silver table and watch each file's range of ride ids shrink."""

from pathlib import Path

from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.layout import Lakehouse, writer_lock
from ridequeues.lakehouse.spark import get_spark

settings = Settings(data_dir=Path("data/demo"))
table = Path("data/demo/lakehouse/silver/wait_polls").absolute().as_posix()
spark = get_spark(settings)
RIDE = 1  # any ride id


def show_files(title: str) -> None:
    frame = spark.read.format("delta").load(table)
    files = frame.groupBy(F.substring("_metadata.file_name", 1, 10).alias("file")).agg(
        F.count(F.lit(1)).alias("rows"),
        F.min("ride_id").alias("lowest_ride"),
        F.max("ride_id").alias("highest_ride"),
    )
    print(title)
    files.orderBy("lowest_ride", "file").show(truncate=False)
    holding = frame.where(F.col("ride_id") == RIDE).select("_metadata.file_name").distinct()
    print(f"files holding ride {RIDE}: {holding.count()}")


show_files("before")
# The writer lock: no lakehouse command may write while this rewrites the table.
with writer_lock(Lakehouse(settings), "walkthrough: OPTIMIZE ZORDER"):
    spark.conf.set("spark.databricks.delta.optimize.maxFileSize", str(2**20))  # 1 MiB
    result = spark.sql(f"OPTIMIZE delta.`{table}` ZORDER BY (ride_id)").first()
metrics = result["metrics"]
print(f"OPTIMIZE removed {metrics['numFilesRemoved']} files and added {metrics['numFilesAdded']}")
show_files("after")
```

```bash
$PY $LAB/lab_c_zorder.py
```

```text
before
+----------+------+-----------+------------+
|file      |rows  |lowest_ride|highest_ride|
+----------+------+-----------+------------+
|part-00000|871711|1          |17607       |
|part-00001|870781|1          |17607       |
+----------+------+-----------+------------+

files holding ride 1: 2
OPTIMIZE removed 2 files and added 7
after
+----------+------+-----------+------------+
|file      |rows  |lowest_ride|highest_ride|
+----------+------+-----------+------------+
|part-00000|248176|1          |140         |
|part-00001|230732|140        |4622        |
|part-00002|245211|4622       |5627        |
|part-00003|266332|5627       |6177        |
|part-00004|238636|6177       |6841        |
|part-00005|265959|6841       |10463       |
|part-00006|247446|10463      |17607       |
+----------+------+-----------+------------+

files holding ride 1: 1
```

`_metadata` is a hidden column Spark's file readers offer: the file each row
came from, with its size and modification time. Questions: which values in the
log let Delta skip six of the seven files for `WHERE ride_id = 1`? Before the
rewrite, why did both files span every ride? What happens to the Z-order at the
next `lakehouse silver`, and what would that mean for Z-ordering silver in 3b?

---

## Part D: Bronze with Structured Streaming

### D1. What bronze holds

Bronze is the collector's rows, unchanged, in four Delta tables, one per raw
dataset that core silver needs (spec Section 4):

| Bronze table | Raw files | Queries |
| --- | --- | --- |
| `wait_times` | `raw/wait_times/park_id=*/dt=<day>/*.parquet` | one per day |
| `collection_log` | `raw/collection_log/park_id=*/dt=<day>/*.parquet` | one per day |
| `parks` | `raw/parks/dt=*/*.parquet` | one for the dataset |
| `park_registry` | `raw/park_registry/dt=*/*.parquet` | one for the dataset |

Each row also gets five columns saying where it came from: `_source_file` (the
raw file's path relative to `raw/`, the form the compaction manifest uses),
`_source_row` (its position in the file), `_source_modified_at` (the file's
modification time), `_ingested_at` and `_source_day`. The tables are
append-only: a row is never changed or deleted.

`_source_day` is the table's partition column, so each day's files sit in their
own folder, `_source_day=2026-09-25/`. This is a second meaning of *partition*:
in A1 it was a slice of rows in memory; in a table it is a folder of files that
share one value, which lets `OPTIMIZE ... WHERE` or a filtered query touch one
day only.

Bronze reads the raw files differently from dbt, which reads them through
compaction: dbt takes every `*.parquet` at any depth and keeps extra historical
columns (`union_by_name`), while bronze reads only the declared columns of these
day folders, and a late file in a sealed day waits for `--reopen` (D5). In 3a
both sides read the same files in every test, so the difference cannot affect
the comparison.

### D2. Sources, sinks, micro-batches and `availableNow`

**Structured Streaming** is Spark's engine for data that keeps arriving. A
*streaming query* connects a **source** (here the Parquet files under some raw
folders) to a **sink** (here a bronze Delta table) and processes the input in
**micro-batches**: each batch takes the files that are new since the last one,
transforms their rows and appends them to the sink in one commit. The *trigger*
decides when batches run; `trigger(availableNow=True)` means "process every file
that exists now, then stop", so a streaming query can run like a batch job while
keeping streaming's bookkeeping. A day normally goes in one micro-batch;
`maxFilesPerTrigger` (50,000) is only a safety cap.

A stream reads with a declared schema, converted from the collector's Arrow
contract: Spark does not guess a stream's schema from its files, and guessing
would let one odd file change a table's types. `park_id` comes from each file's
content, not from its `park_id=` folder name. Two source options matter:
`pathGlobFilter="*.parquet"` (the empty `_schema.parquet` beside the day folders
is never matched) and a large `maxFileAge`, because by default a file source
ignores an unseen file a week older than the newest it has seen, and a restored
file can be that old.

Tiny raw files are packed together: bronze lowers
`spark.sql.files.openCostInBytes` to 64 KB so one task reads hundreds of them,
and Delta's *optimized writes* regroup each day's rows before writing, so a day
lands as one data file.

### D3. Checkpoints and exactly-once

A streaming query remembers its progress in a **checkpoint**, a folder given as
`checkpointLocation`. Bronze keeps one per busy dataset and day,
`_ckpt/b/<table>/<yyyymmdd>/`, and one per small dataset, `_ckpt/b/<table>/all/`:

- `metadata`: the query's id.
- `offsets/<n>`: what batch *n* will read, written **before** the batch runs.
- `sources/0/<n>`: the file source's log, the files batch *n* read. Every 10
  batches the log is compacted into one `<n>.compact` file.
- `commits/<n>`: written **after** batch *n* is safely in the sink.

The Delta sink adds the other half: in the same commit as a batch's rows it
writes a `txn` action, `appId` = the query's id and `version` = the batch number.
Together these give **exactly-once**: every file's rows land once, even if a run
is interrupted and repeated. A rerun with no new files starts no batch. A run
that died after its Delta commit but before `commits/<n>` replays batch *n* from
`offsets/<n>` with the same files, and the sink sees that its `txn` already
holds that batch and writes nothing. `test_interrupted_run_resumes` in
`tests/test_lakehouse_bronze.py` stops a query part way and checks this.

The table and its checkpoints therefore belong together. Delete the checkpoints
but keep the table, and the next run would start new queries that remember
nothing and ingest every file again, as duplicates; so bronze refuses to start
a day's query when the table holds rows of that day but its checkpoint is gone,
and records the day as failed. Delete the table but keep the checkpoints, and
the next run ingests nothing. That is why `reset` exists (D6). However rows come
to land twice, `check` finds them: each row of a raw file has its position in
the file, `_source_row`, so a file landed twice repeats a `(_source_file,
_source_row)` pair (`duplicate_rows`).

The file source log remembers each file by its **full path, as text**. On
Windows one folder has many spellings, `data/demo` and `Data/demo`, or a working
directory a shell typed in lower case, and to Spark each spelling names new
files: before this was fixed, a second run with another spelling ingested every
file of an open day again. So bronze gives Spark the raw folder as it is spelled
on disk (Python's `Path.resolve()`), and records it in
`_ckpt/b/<table>/raw_root.json`. A run whose raw folder is somewhere else, as
after moving the dataset, is refused before it changes anything, and `check`
reports `raw_root_changed`; put raw back or reset the table.

### D4. One query per day

A file source lists every file under its path at each run and remembers each one
in its checkpoint. Live `wait_times` holds about 1.24 million files and grows by
roughly 30,000 to 40,000 a day, so one stream over the whole tree would grow its
start-up listing, its checkpoint and its driver memory without limit. The raw
datasets are already split into `dt=` folders, so each busy dataset and day gets
its own query and checkpoint: each lists and remembers one day. The two small
datasets have a handful of files and one query each. `lakehouse bronze`'s
`--since`, `--until` and `--max-days` limit which days run, so a long backfill
can go in bounded sessions.

### D5. Sealing and reopening

After a day's query succeeds, a day more than `RQ_LAKEHOUSE_SEAL_AFTER_DAYS`
(default 2) days older than today (UTC) is **sealed**: bronze writes
`_state/sealed/<table>/<yyyymmdd>.json` with the day's raw file count, its rows
in bronze and its distinct `_source_file` count, and from then on skips the day
without listing its folders. With the default, today and the two days before
stay open. As nothing looks at a sealed day again, the seal is written only when
the day's ledger balances: every raw file with rows is in bronze, exactly once.
A file that landed after the query listed the day's folders, or rows that landed
twice, leave the day open and record it as failed, so the next run takes the
file (or `check` reports the duplicates).

`lakehouse bronze --reopen <day>` first removes the day's seal, so the same run
looks at the day again; the day's checkpoint still knows every file it read, so
only new files land, and the day is sealed again. `lakehouse check` compares
each seal with the files on disk, which is how you find a late file (exercise c).

### D6. Resetting a table

`lakehouse reset --layer bronze --dataset <table>` removes a bronze table
**together with** its checkpoints and seals, so the next run ingests every file
once. It takes the writer lock, renames every piece to
`<name>.deleting-<time>` first and deletes only when all are aside. On Windows a
rename fails while any program holds a file inside open; reset then renames back
what it moved, removes nothing and exits 1. `--dry-run` lists what would go. A
silver reset removes the silver tables only; the next `lakehouse silver`
rebuilds them.

### D7. Exercises

**a) Run bronze again.** Part C's first exercise ran bronze once. Run it again:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse bronze
```

```text
{
  "run_id": "20261022T235412Z-4c44bcd7",
  "command": "bronze",
  "args": {
    "dataset": null,
    "since": null,
    "until": null,
    "max_days": null,
    "reopen": null,
    "tables": [
      "wait_times",
      "collection_log",
      "parks",
      "park_registry"
    ]
  },
  "status": "succeeded",
  …
  "duration_seconds": 8.141,
  …
  "counts": {
    "bronze": {
      "wait_times": {
        "queries": 3,
        "rows": 0,
        "failed": 0,
        "days": {
          "2026-10-20": 0,
          "2026-10-21": 0,
          "2026-10-22": 0
        },
        "sealed": [],
        "reopened": []
      },
      "collection_log": {
        "queries": 3,
        "rows": 0,
        …
      },
      "parks": {
        "queries": 1,
        "rows": 0,
        …
      },
      "park_registry": {
        "queries": 0,
        …
      }
    },
    "source_row": true
  },
  "errors": [],
  "peak_rss_bytes": 419422208
}
```

Questions: why were only three days of each busy dataset queried, and why does
`park_registry` have no query at all (look in `data/demo/raw/park_registry`)?
The first run sealed 2026-09-24 to 2026-10-19; run this once more after
midnight UTC: which day is sealed then, and why only that one? Why did this run
peak at 0.39 GiB when the first one took 2.61 GiB?

**b) Look inside a checkpoint.** The checkpoint of the newest wait-times day:

```bash
C=data/demo/lakehouse/_ckpt/b/wait_times/20261022
find $C -type f | sort
for f in metadata offsets/0 commits/0 sources/0/0; do echo "== $f"; cut -c1-160 $C/$f; done
```

```text
data/demo/lakehouse/_ckpt/b/wait_times/20261022/.metadata.crc
data/demo/lakehouse/_ckpt/b/wait_times/20261022/commits/.0.crc
data/demo/lakehouse/_ckpt/b/wait_times/20261022/commits/0
data/demo/lakehouse/_ckpt/b/wait_times/20261022/metadata
data/demo/lakehouse/_ckpt/b/wait_times/20261022/offsets/.0.crc
data/demo/lakehouse/_ckpt/b/wait_times/20261022/offsets/0
data/demo/lakehouse/_ckpt/b/wait_times/20261022/sources/0/.0.crc
data/demo/lakehouse/_ckpt/b/wait_times/20261022/sources/0/0
== metadata
{"id":"573ebdc2-4c1c-4673-93d9-c32c2a01eec2"}
== offsets/0
v1
{"batchWatermarkMs":0,"batchTimestampMs":1792713653863,"conf":{"spark.sql.streaming.stateStore.providerClass":"org.apache.spark.sql.execution.streaming.state.HD
{"logOffset":0}
== commits/0
v1
{"nextBatchWatermarkMs":0}
== sources/0/0
v1
{"path":"file:///D:/Repos/RideQueues/.worktrees/module-3-lakehouse/data/demo/raw/wait_times/park_id=51/dt=2026-10-22/050000000000_demo-day-2026-10-22-27_b3bb88b
{"path":"file:///D:/Repos/RideQueues/.worktrees/module-3-lakehouse/data/demo/raw/wait_times/park_id=1/dt=2026-10-22/060000000000_demo-day-2026-10-22-27_9b58f398
…
{"path":"file:///D:/Repos/RideQueues/.worktrees/module-3-lakehouse/data/demo/raw/wait_times/park_id=275/dt=2026-10-22/000000000000_demo-day-2026-10-22-27_27b62a
```

(Your id differs. This one comes from after exercise d's reset.) The sink's half
is in the table's log. Save as `lab_d_txn.py`:

```python
"""Part D, exercise b: find the Delta commit a streaming checkpoint's query made (no Spark)."""

import json
import sys
from pathlib import Path

checkpoint, table = Path(sys.argv[1]), Path(sys.argv[2])
query_id = json.loads((checkpoint / "metadata").read_text(encoding="utf-8"))["id"]
print("query id in the checkpoint:", query_id)
for commit in sorted((table / "_delta_log").glob("*.json")):
    actions = [json.loads(line) for line in commit.read_text(encoding="utf-8").splitlines()]
    txn = [action["txn"] for action in actions if "txn" in action]
    if txn and txn[0]["appId"] == query_id:
        print(f"{commit.name}: txn appId {txn[0]['appId']}, version {txn[0]['version']}")
        for action in actions:
            if "add" in action:
                print(f"  add {action['add']['path'][:44]}...")
```

```bash
$PY $LAB/lab_d_txn.py $C data/demo/lakehouse/bronze/wait_times
```

```text
query id in the checkpoint: 573ebdc2-4c1c-4673-93d9-c32c2a01eec2
00000000000000000028.json: txn appId 573ebdc2-4c1c-4673-93d9-c32c2a01eec2, version 0
  add _source_day=2026-10-22/part-00000-a8d54baf-1...
```

Questions: the source log lists 10 files and batch 0; what would a batch 1 need
before it could start? If this run had died after writing
`00000000000000000028.json` but before `commits/0`, what would the next run do,
and which line above would stop a duplicate? Why does the path in the source log
start with `file:///`, and where does bronze turn it into `_source_file`?

**c) A late file in a sealed day.** The collector never writes into an old day,
but a restore or a manual fix could. Copy one of park 160's files in a sealed
day under a new name: a replay of a real poll, landing late.

```bash
DAY=$(ls data/demo/raw/wait_times/park_id=160 | sed -n 2p | cut -d= -f2)   # park 160's second day
FOLDER=data/demo/raw/wait_times/park_id=160/dt=$DAY
SEAL=data/demo/lakehouse/_state/sealed/wait_times/$(echo $DAY | tr -d -).json
echo $DAY; cat $SEAL; echo
cp "$(ls $FOLDER/*.parquet | head -1)" "$FOLDER/235959000000_walkthrough_late-copy.parquet"
$PY -m ridequeues.cli --data-dir data/demo lakehouse bronze --dataset wait_times
$PY -m ridequeues.cli --data-dir data/demo lakehouse check; echo "exit code $?"
```

```text
2026-09-26
{
  "files": 11,
  "rows": 63444,
  "distinct_source_files": 11,
  "sealed_at": "2026-10-22T23:49:49.657570+00:00"
}
{
  "run_id": "20261022T235503Z-631fb3eb",
  "command": "bronze",
  …
      "wait_times": {
        "queries": 3,
        "rows": 0,
        "failed": 0,
        "days": {
          "2026-10-20": 0,
          "2026-10-21": 0,
          "2026-10-22": 0
        },
        "sealed": [],
        "reopened": []
      }
  …
}
{
  "ok": false,
  "problems": [
    {
      "table": "bronze.wait_times",
      "day": "2026-09-26",
      "problem": "raw_changed_since_seal",
      "detail": "The seal counted 11 raw files and 12 are on disk now; bronze skips a sealed day, so run `ridequeues --data-dir D:/Repos/RideQueues/.worktrees/module-3-lakehouse/data/demo lakehouse bronze --dataset wait_times --reopen 2026-09-26`"
    }
  ],
  "tables": {
    "bronze.wait_times": {
      "rows": 1742492,
      "duckdb_rows": 1742492
    },
    …
  }
}
exit code 1
```

Follow the advice, check again, and compact the day:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse bronze --dataset wait_times --reopen $DAY
cat $SEAL; echo
$PY -m ridequeues.cli --data-dir data/demo lakehouse check; echo "exit code $?"
ls data/demo/lakehouse/bronze/wait_times/_source_day=$DAY
$PY -m ridequeues.cli --data-dir data/demo lakehouse maintain
ls data/demo/lakehouse/bronze/wait_times/_source_day=$DAY
```

```text
{
  "run_id": "20261022T235545Z-c7c0b468",
  "command": "bronze",
  "args": {
    "dataset": [
      "wait_times"
    ],
    …
    "reopen": [
      "2026-09-26"
    ],
  …
      "wait_times": {
        "queries": 4,
        "rows": 8772,
        "failed": 0,
        "days": {
          "2026-09-26": 8772,
          "2026-10-20": 0,
          "2026-10-21": 0,
          "2026-10-22": 0
        },
        "sealed": [
          "2026-09-26"
        ],
        "reopened": [
          "2026-09-26"
        ]
      }
  …
}
{
  "files": 12,
  "rows": 72216,
  "distinct_source_files": 12,
  "sealed_at": "2026-10-22T23:55:58.528124+00:00"
}
{
  "ok": true,
  "problems": [],
  …
}
exit code 0
part-00000-c6dbb857-fb85-4e54-8b85-bd55a9d108e0.c000.snappy.parquet
part-00000-e5425db5-dbdd-4d1a-b2e0-8fdc6b7cb9b1.c000.snappy.parquet
{
  "run_id": "20261022T235640Z-02a9303f",
  "command": "maintain",
  …
  "duration_seconds": 26.906,
  …
  "counts": {
    "optimized": {
      "wait_times": {
        "2026-09-24": {
          "files_removed": 0,
          "files_added": 0
        },
        "2026-09-25": {
          "files_removed": 0,
          "files_added": 0
        },
        "2026-09-26": {
          "files_removed": 2,
          "files_added": 1
        },
        …
      },
      "collection_log": {
        …
      }
    },
    "vacuum": {
      "bronze.wait_times": {
        "files": 0,
        "bytes": 0
      },
      …
    }
  },
  "errors": [],
  "peak_rss_bytes": 1313959936
}
part-00000-c6dbb857-fb85-4e54-8b85-bd55a9d108e0.c000.snappy.parquet
part-00000-e5425db5-dbdd-4d1a-b2e0-8fdc6b7cb9b1.c000.snappy.parquet
part-00000-e58c23fa-f990-4fba-b19a-55b0ad235aac.c000.snappy.parquet
```

`maintain` compacted only the reopened day: every other sealed day was already
one file, and `_state/optimized.json` records which seal each day's compaction
belongs to. Questions: the first bronze run after the copy added nothing; which
file told it to skip the day without listing it? Where do the 8,772 rows come
from? Why are there three data files in the day's folder after `maintain`, and
when may two of them be deleted?

**d) Undo it, and see why bronze cannot forget.** Remove the copy and check:

```bash
rm "$FOLDER/235959000000_walkthrough_late-copy.parquet"
$PY -m ridequeues.cli --data-dir data/demo lakehouse check; echo "exit code $?"
```

```text
{
  "ok": false,
  "problems": [
    {
      "table": "bronze.wait_times",
      "day": "2026-09-26",
      "problem": "raw_changed_since_seal",
      "detail": "The seal counted 12 raw files and 11 are on disk now; bronze skips a sealed day, so run `ridequeues --data-dir D:/Repos/RideQueues/.worktrees/module-3-lakehouse/data/demo lakehouse bronze --dataset wait_times --reopen 2026-09-26`"
    }
  ],
  …
}
exit code 1
```

The advice is the same as before, but this time a file left. Follow it anyway:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse bronze --dataset wait_times --reopen $DAY
cat $SEAL; echo
$PY -m ridequeues.cli --data-dir data/demo lakehouse check; echo "exit code $?"
```

```text
{
  "run_id": "20261022T235805Z-295c868c",
  "command": "bronze",
  …
}
{
  "files": 11,
  "rows": 72216,
  "distinct_source_files": 12,
  "sealed_at": "2026-10-22T23:58:20.365649+00:00"
}
{
  "ok": true,
  "problems": [],
  "tables": {
    "bronze.wait_times": {
      "rows": 1751264,
      "duckdb_rows": 1751264
    },
    …
  }
}
exit code 0
```

`check` is green, yet bronze holds 1,751,264 rows, 8,772 more than raw.
Bronze is append-only: a reopen can add a file's rows but never remove them,
so it resealed the day as it found it, and a sealed day's ledger is no longer
compared file by file. (This gap was found while writing this walkthrough; see
H4.) The remedy for a file that left is a reset:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse reset --layer bronze --dataset wait_times --dry-run
$PY -m ridequeues.cli --data-dir data/demo lakehouse reset --layer bronze --dataset wait_times
$PY -m ridequeues.cli --data-dir data/demo lakehouse bronze --dataset wait_times
$PY -m ridequeues.cli --data-dir data/demo lakehouse check; echo "exit code $?"
```

```text
{
  "layer": "bronze",
  "tables": [
    "wait_times"
  ],
  "dry_run": true,
  "paths": [
    "data\\demo\\lakehouse\\bronze\\wait_times",
    "data\\demo\\lakehouse\\_ckpt\\b\\wait_times",
    "data\\demo\\lakehouse\\_state\\sealed\\wait_times"
  ]
}
{
  "run_id": "20261022T235917Z-fc608e99",
  "command": "reset",
  …
  "duration_seconds": 0.109,
  "timings": {},
  "counts": {
    "reset": {
      "layer": "bronze",
      "tables": [
        "wait_times"
      ],
      "removed": [
        "data\\demo\\lakehouse\\bronze\\wait_times",
        "data\\demo\\lakehouse\\_ckpt\\b\\wait_times",
        "data\\demo\\lakehouse\\_state\\sealed\\wait_times"
      ]
    }
  },
  "errors": [],
  "peak_rss_bytes": null
}
{
  "run_id": "20261022T235918Z-c7a40db9",
  "command": "bronze",
  …
  "duration_seconds": 97.125,
  …
      "wait_times": {
        "queries": 29,
        "rows": 1742492,
        "failed": 0,
        …
  "peak_rss_bytes": 1186119680
}
{
  "ok": true,
  "problems": [],
  "tables": {
    "bronze.wait_times": {
      "rows": 1742492,
      "duckdb_rows": 1742492
    },
    …
  }
}
exit code 0
```

The reset started no Spark (`peak_rss_bytes` is `null`) and also removed
`wait_times` from `_state/optimized.json`. Questions: after the mistaken reopen,
the seal said 11 files but 12 distinct source files; which comparison would have
caught that? What would the next bronze run have done had reset removed only the
table and kept `_ckpt/b/wait_times`? Why does reset move everything aside before
deleting anything?

---

## Part E: The JSON evidence

Part E is module 3c-B, built on branch `module-3c-evidence` on 2026-10-23,
stacked on 3b, and merged as PR #10 the same day.

### E1. What the evidence is

Every HTTP request the service makes leaves its answer on disk exactly as it
arrived. The collector saves each attempt's response body, then a
`.metadata.json` file beside it saying what was asked, when, and what came back
(`write_evidence` in `ingestion/storage.py`), so a poll retried after a 503
leaves a pair for each attempt. The enrichment jobs do the same for the weather,
holiday and published-hours APIs (`_fetch` in `enrichment.py`):

| Raw files | What they are |
| --- | --- |
| `raw/evidence/park_id=<N>/dt=<day>/<time>_<cycle>_<id>.json` | A park's wait times, one file per attempt of a poll |
| `raw/evidence/dt=<day>/<time>_<cycle>_<id>.json` | The park catalogue (`parks.json`), which is no one park's |
| `raw/enrichment_evidence/<host>/dt=<day>/<id>.json` | A weather, holiday or published-hours answer, in a folder per API host |
| `<the body's name>.metadata.json`, beside each body | The `url`, `http_status`, `observed_at` and the body's `sha256`; the collector adds `cycle_id`, `park_id`, `attempt`, `requested_at` and `headers` |

The Parquet datasets hold what the service made of these answers; the evidence
is the answers themselves, the receipts. The goal of 3c-B is that every file the
collector writes lands in bronze (spec Section 1). Then `check` can prove that no
answer changed after it was saved (a checksum) and that each poll's rows match
the answer they came from (a reconciliation). Nothing reads the evidence tables
yet (3b decision E10). Live, 141 parks polled in about 280 cycles a day make
about 39,500 polls, so about 79,000 Queue-Times files a day, more with retries,
plus the enrichment answers. `raw/evidence` held 1,259,688 files on 2026-09-26,
twice the `wait_times` folder, and the example poll there left a 5.9 KB body and
1.7 KB of metadata
([ingestion walkthrough, section 4](ingestion_walkthrough.md#4-what-lands-on-disk)):
about 300 MB of raw JSON a day, if that poll is typical.

Both folders land in two bronze tables they share, one row per file:

| Table | Holds | Columns |
| --- | --- | --- |
| `evidence_bodies` | The response bodies | `park_id`, `host`, `sha256`, `length`, `body`, `body_is_exact`, `content`, `_parse_error`, `parsed`, `_rescued_data`, then bronze's `_source_file`, `_source_modified_at`, `_ingested_at` and `_source_day` |
| `evidence_metadata` | The `.metadata.json` files | `park_id`, `host`, `sha256`, `length`, `text`, `text_is_exact`, `content`, `parsed` (the JSON as one struct), then the same four |

`park_id` comes from a `park_id=` folder (NULL for the catalogue and the
enrichment answers), `host` from an enrichment file's host folder. In
`evidence_metadata`, `sha256` is the metadata file's own checksum and
`parsed.sha256` the body's, as recorded when it arrived. Both tables are
partitioned by `_source_day`, like the Parquet ones.

### E2. Bytes, not text

Spark's `text` and `json` sources would change the evidence: they decode the
bytes, split lines or parse values, so what lands is no longer what arrived.
Bronze reads with the **`binaryFile`** source instead, which hands over each
file whole, as one row: `path`, `modificationTime`, `length`, and `content`, the
file's bytes. The schema is declared, as for every stream (D2). Two things follow:

- **A checksum of what arrived.** `sha256 = sha2(content, 256)` is the SHA-256
  of the exact bytes, as Python's `hashlib.sha256` computes it, so it can be
  compared with the checksum the metadata recorded when the answer arrived (E6).
- **Text for SQL, and the bytes when the text is not exact.**
  `body = make_valid_utf8(cast(content as string))`. The cast keeps the bytes as
  they are, valid or not, but a Parquet text column must be valid UTF-8, the
  encoding JSON uses: DuckDB refuses a table holding an invalid string, the whole
  table and not just the row (3b spec Section 8). So `make_valid_utf8` replaces
  each invalid byte sequence with U+FFFD, the replacement character (`�`).
  `body_is_exact = is_valid_utf8(...)` says whether that changed anything; when
  it did, `content` keeps the original bytes, and otherwise `content` is NULL, as
  `body` holds the very same bytes. A metadata file is evidence too and gets the
  same rule (`text`, `text_is_exact`, `content`).

The source's options:

| Option | Value | Why |
| --- | --- | --- |
| `pathGlobFilter` | `*.json` | The bodies and their `.metadata.json`; not the writer's temporary files (`.<id>.tmp`) |
| `maxFilesPerTrigger` | 10,000 | A micro-batch is kept while both tables take it (E3); a live day is about eight batches |
| `maxFileAge` | `36500d` | As for Parquet: never skip a file that lands late (D2) |

Each folder runs one query per day, like a busy Parquet dataset (D4). One
Queue-Times day has two layouts, the parks' folders and the catalogue's own
`dt=` folder, and one glob reads both:
`evidence/{park_id=*/dt=2026-10-23,dt=2026-10-23}`. In the globs of Hadoop, the
file listing under Spark (A3), `{a,b}` means either pattern, slashes included.
The enrichment folder's is `enrichment_evidence/*/dt=2026-10-23`.

Spark's `binaryFile` source reads no empty file. An error answer without
content (a 503, say) leaves an empty body, which lands no row; its metadata
lands, and records the SHA-256 of no bytes at all, `e3b0c442…b855`. The ledger
and the pairs (E6) account for the empty file through that record.

`_source_file` comes from `_metadata.file_path`, the file's URI, as in every
bronze table (D1), and not from the source's own `path` column. Bronze's
`source_file_column` undoes a URI's percent-encoding, and `path` has none, so a
`%` in a folder's name failed the query (`CANNOT_DECODE_URL`; a test pins it).

### E3. Two tables from one stream: `foreachBatch`

D3's queries write one table each, and the Delta sink makes them exactly-once
by itself: it writes a `txn` action, the query's id and the batch's number, in
the same commit as the rows. The evidence needs two tables from one stream, and
a streaming query has one sink. So its query uses **`foreachBatch`**: Spark
hands each micro-batch to a Python function as an ordinary DataFrame, with the
batch's number, and the function writes it where it likes. Here it appends the
bodies to one table, then the metadata to the other (`_writer` in
`evidence.py`). The query runs in the JVM, which calls the Python function back
through Py4J (A3, in the other direction): that is what the lines
`Callback Server Starting` and `Python Server ready to receive messages` in a
bronze run's log mean.

Exactly-once is now the function's job. The checkpoint works as in D3: Spark
writes `offsets/<n>` before batch *n* runs and `commits/<n>` after the function
returns. If a run stops between the bodies' append and the metadata's (killed,
or the power goes), the next run finds `offsets/<n>` without `commits/<n>`,
runs batch *n* again with the same files, and calls the function again with the
same number. The bodies must not land twice.

Delta's **idempotent writes** see to that. Each append names a writer and a
number (`_append` in `evidence.py`):

```python
(
    rows.write.format("delta")
    .mode("append")
    .partitionBy("_source_day")
    .option("txnAppId", app)  # the writer: the query's id
    .option("txnVersion", batch_id)  # its number: the micro-batch's
    .save(table)
)
```

Delta writes the pair into the commit as a `txn` action, as the Delta sink does,
and skips an append whose writer has already committed that number or a higher
one; a skipped append writes no commit at all. The writer must be the same in
every run, so the function asks Spark for the query's id, which Spark sets on
the thread that runs the micro-batches:
`batch.sparkSession.sparkContext.getLocalProperty("sql.streaming.queryId")`.
That id is the one in the checkpoint's `metadata` file (D3), so it survives a
restart, and each folder and day has its own query, so its own id. A run's id,
or a random one, would be new in every run, and nothing would ever be skipped.
Exercise c stops a batch between its two appends and shows each step.

Two more rules of the function:

- **Each file is read once.** Both appends read the batch, so the function keeps
  it (`persist`, in memory and spilling to disk) while they do. That is why a
  batch takes at most 10,000 files.
- **A body and its metadata are never paired here.** They are two files written
  one after the other, so a query that lists a folder between the two writes
  takes the body and leaves the metadata to the next run. They are paired when
  they are checked (E6).

A batch function's error reaches the query's error only as "An exception was
raised by the Python Proxy. Return Message: Traceback (most recent call
last):", the one line a run record keeps, so the function also keeps the error
it raised, and the run record names that one.

### E4. A park's wait times, parsed, and rescued data

The bodies in a park folder are a park's wait times, the JSON the collector
turns into `wait_times` rows. Bronze also reads them into three columns
(`_parse_waits` in `evidence.py`), which are NULL for every other body: the
catalogue and the enrichment answers stay text.

- **`_parse_error`**: the body is not one JSON object. Spark has two parsers and
  the rule needs both. `try_parse_json` parses strictly: it returns NULL for
  what is not JSON (an HTML error page, a body cut short) and for a key given
  twice, but it takes any JSON value, an array or `null` too.
  `from_json(body, 'map<string,variant>')` reads the top level as keys and
  values, and is NULL unless the body is one object. So
  `_parse_error = try_parse_json(body) IS NULL OR from_json(body, 'map<string,variant>') IS NULL`.
  **VARIANT** is Spark 4's type for any JSON value (a number, a string, an
  object, ...), kept with its type.
- **`parsed`**: the body read with a schema of the fields the service reads,
  typed as it checks them: `lands`, each with an `id`, a `name` and its `rides`,
  and the `rides` in no land, each with `id`, `name`, `is_open`, `wait_time` and
  `last_updated`. NULL on a parse error. `from_json` runs in its default
  **PERMISSIVE** mode: a value that does not fit its type, such as
  `"wait_time": "five"`, reads as NULL, and the whole body goes into an extra
  field, `parsed._corrupt_record` (the option `columnNameOfCorruptRecord`). In
  dbt terms, a `try_cast` of every field plus a column that flags the row and
  keeps the original.
- **`_rescued_data`**: the top-level keys the schema does not declare, as one
  JSON object; NULL when there are none, and on a parse error. It is the map
  parse above less `lands` and `rides` (`map_filter`), turned back into JSON
  text (`to_json`). As each value is a VARIANT, `5` stays a number and `"5"` a
  string, where a `map<string,string>` parse would give the text `5` for both.
  The name and the idea come from Databricks, whose Auto Loader keeps such data
  in a `_rescued_data` column; open-source Spark has no such option, so bronze
  builds the column itself.

What each kind of change in a body does, all probed (`_parse_waits` and the
plan's "Found in T2" list them):

| Change in a body | Bronze | Elsewhere |
| --- | --- | --- |
| A new top-level key | Kept in `_rescued_data`, with its JSON type | |
| A ride field whose type changed (`"wait_time": "five"`) | That field NULL, the body in `parsed._corrupt_record` | The service refuses the body and lands no rows; its `collection_log` row has the error, and `check` reports the poll (E6) |
| A new field in a ride (`"single_rider_wait": 10`) | Dropped, and nothing says so | Bronze `wait_times.payload_json` keeps each ride's fields (exercise b) |
| A number in a text field (`"name": 5`) | Read as its text, not flagged | The service refuses the body |
| A number, or a time without a zone, in `last_updated` | Read as seconds since 1970, or as a UTC time, not flagged | The service refuses the body |
| A declared field that is missing (`{}`) | NULL, not flagged | The service refuses the body |
| A key given twice | `_parse_error`, so nothing parsed | Python's parser keeps the last value, so the service lands the rides, and `check` reports the poll (exercise d) |
| Two JSON values (`{...} {...}`) | The first one is read | |
| Bytes that are not UTF-8 | Parsed from the text, U+FFFD included; `content` keeps the bytes | The service cannot decode the body (`UnicodeDecodeError`) and lands no rows, so `check` reports the poll if the body lists rides |

### E5. Days, seals and reset

Each evidence folder's day has its own checkpoint,
`_ckpt/b/evidence/<yyyymmdd>/` or `_ckpt/b/enrichment_evidence/<yyyymmdd>/`, and
is sealed once it is old enough, as a busy Parquet dataset's day is (D5), in
`_state/sealed/<folder>/<yyyymmdd>.json`. The seal is written only when the
day's ledger balances: every file with bytes is in bronze once, as one row. Its
marker holds `files` (the files with bytes), `empty_files`, and `rows` and
`distinct_source_files`, the folder's rows of the day in both tables.

The seal also reconciles the empty files, with the rule `check` applies to an
open day (E6): an empty body is accounted for by its metadata, which records the
SHA-256 of no bytes. An empty file that nothing accounts for (an empty body whose
metadata was never saved, say) does not keep the day open, as bronze can land
nothing more of it. The day is sealed, and the marker counts such files in
`unaccounted_empty_files`, with the first five in `unaccounted_examples`, for
`check` to report without listing the day again.

Plain `lakehouse bronze` lands the nine Parquet datasets only. The evidence lands
when named: `--dataset evidence`, `--dataset enrichment_evidence`, or both,
after any Parquet dataset named with them, and `--since`, `--until`,
`--max-days` and `--reopen` work as for a dataset. So a Parquet backfill never
starts the evidence's, which is the largest and runs last (3c spec Section 6
and decision C12). `lakehouse run` lands the nine Parquet datasets, then builds
silver; it lands no evidence, which silver does not read. Isolated and live
bronze runs (3b) plan, journal and resume evidence days like Parquet days; their
plan says "files not known" for them, because the compaction manifest that
counts the Parquet files never lists the evidence.

Both folders land in the same two tables, so a reset of either removes both:
the two tables and both folders' checkpoints and seals. Resetting one alone
would delete the other's rows while its checkpoints still remember its files,
which would then never land again (D3). Exercise e lists what goes.

### E6. What `check` adds

`check` pairs each body with its metadata by name, `<stem>.json` beside
`<stem>.metadata.json`, in a full outer join of the two tables (`evidence.check`).
It reports one problem per folder, day and kind, with a count and the first five
files or polls, so a backlog gives one line per day, not one per file:

| Problem | Meaning | What to do |
| --- | --- | --- |
| `evidence_checksum_mismatch` | A body's `sha256` differs from the one its metadata recorded when it arrived (either folder) | The body or its metadata changed after the service saved it, and evidence must never change: compare with the backup's copy (module 1) and find out why. Bronze keeps the bytes it read |
| `evidence_unpaired` | On a sealed day, a body without its metadata, or metadata without its body | The partner was never saved, or has gone: look in the backup. A file that comes back needs `--reopen` |
| `evidence_ledger` | On a day that is not sealed: a raw file with bytes that bronze lacks, a file in bronze no longer in raw, or an empty file nothing accounts for. On a sealed day: the empty files its seal found nothing accounts for (E5) | `lakehouse bronze --dataset <folder>`; find out why a file left (put it back, or reset); an empty body whose metadata recorded bytes lost them, and one without metadata lost its metadata: look in the backup |
| `evidence_count_mismatch` | A Queue-Times poll whose latest 2xx answer lists another number of rides than bronze `wait_times` has rows of its `(cycle_id, park_id)`; a poll whose rows have not landed yet is not counted | Read the poll's `collection_log` row: a body the service refused has its error there (E4 lists what it refuses). A body with a key given twice is the known exception (decision W12). Otherwise rows were lost |
| `missing_evidence` | A poll the collection log records with an HTTP status has no answer with that status in the evidence | The answer's evidence was not saved (the log's error then says "Response evidence write failed") or was lost: look in the backup |

The rules behind them:

- **Pairs only on sealed days.** On an open day the partner can still land, in
  a later run.
- **An empty body is accounted for by its metadata.** It lands no row, so its
  metadata never has a partner in bronze. Metadata that records the SHA-256 of no
  bytes is therefore not unpaired, and accounts for the empty file in the
  ledger; without that rule every failed poll with an empty body would be a
  problem. An empty `.metadata.json` is never accounted for.
- **The latest 2xx answer.** A poll is a `(cycle_id, park_id)`; each attempt
  has its own evidence, and only a 2xx answer gave rows. Of a poll's 2xx
  answers the highest `attempt` counts, then the latest file name.
- **Listings, as the collector counts them.** It lands a row for each ride of
  each land, then for each ride in no land, even when a ride is listed twice:
  `size(flatten(lands.rides)) + size(rides)`. A list the body lacks counts 0
  (`size` of NULL is -1 or NULL by Spark's settings, so the code says 0), and so
  does a body that does not parse, or an empty one.
- **Rows that have not landed are not lost.** The collector writes a poll's
  evidence first, then its wait times, so bronze can hold the answer and not yet
  the rows: a day query failed, the evidence landed alone, or the wait-times file
  was written after its query listed the folder. A poll with no rows in bronze,
  on a day bronze has not sealed for `wait_times`, is not counted while its
  `wait_times` file is still in raw (the file's name holds the poll's cycle id),
  and the `wait_times` ledger reports that file as `not_in_bronze` (H4). On a
  sealed day every file with rows was in bronze when it was sealed, so raw is
  not looked at. A body the service refused, or a file lost from raw, is
  reported at once.
- **A failed poll's answers are evidence too.** The collector saves every answer
  it gets, whatever its status, before it retries or logs the poll, and logs the
  status of the last one. So a poll logged with an HTTP status needs an answer
  recording that status: a 503 whose evidence was not saved is reported, as a
  200 is.
- **Demo polls need no evidence.** The demo logs polls that it never made
  (`is_demo`). A poll that timed out logs no status, and may have no evidence.

### E7. Not covered yet

- `status` and `maintain` cover the nine Parquet datasets: evidence days are not
  compacted, the two tables are not vacuumed, and `status` does not list them.
- `check` does not compare a sealed evidence day with its seal
  (`raw_changed_since_seal`, `seal_mismatch`), look for files landed twice, or
  check the evidence checkpoints and raw root; and DuckDB does not count the two
  tables (exercise a: `tables` lists the Parquet ones). Bronze itself still
  refuses a moved raw folder and a lost checkpoint, and will not seal a day with
  a file landed twice.
- A raw file that changes after it landed goes unnoticed: bronze keeps the bytes
  it read, the checksum check compares bronze with the metadata, and the ledger
  compares names. The Parquet ledger is the same.
- **Live data has no evidence check yet.** `lakehouse check` runs on demo and
  lab folders only: it refuses a folder without `demo.json` and takes no
  `--live` (H1), and after 3b's merge `check --live` is refused without
  `--against-warehouse`, as plain `check` lists raw folders, millions of them
  live. 3b's live check compares the nine Parquet datasets with the warehouse,
  not the evidence. So on live data the evidence is verified only as bronze
  seals each day: every file with bytes landed once, or the day stays open, and
  the empty files are reconciled (E5). The checksums, the pairs and the poll
  reconciliation of E6 do not run there. Where they will is decision C13 of the
  3c spec, which recommends a bounded `check --evidence --live` over sealed days,
  in an isolated child, once 3b is merged.
- Nothing ran on live data. The spec backfills the evidence last, after the
  Parquet backfill and a passing live check (Section 6).

### E8. Exercises

The demo has no evidence, so these exercises make a small dataset of their own,
`data/evidence-lab` (inside `data/`, which git ignores), with the service's own
writers. Exercise a's script writes a cycle of polls five days ago and one
today: a poll retried after a 503 with an empty body, an HTML error page from a
proxy, a body that is not UTF-8, a new top-level key, a new ride field, a poll
that timed out, the park catalogue and a weather answer. It also writes
`demo.json`, as `ridequeues demo` does, because the data is made up and the
lakehouse commands refuse a folder without the marker (H1). File names end in a
random id and the days follow your clock, so yours differ; the outputs below
were made on 2026-10-23 from 10:44 UTC. Each Spark command here takes 15 to 30
seconds. The exercises need module 3c-B's code: until it is merged, run them
from the root of `.worktrees/module-3c-evidence`, with `PY` and `LAB` set as in
"Before the exercises".

**a) Build a small evidence folder and land it.** Save as `lab_e_build.py`:

```python
"""Part E, exercise a: a small evidence folder, written by the service's own writers.

Usage: python lab_e_build.py DATA_DIR [--next-cycle]

Without --next-cycle, DATA_DIR must not exist yet: the script makes it a dataset
with a demo.json marker (its data is made up, as a demo's is) and writes a cycle
of polls five days ago, a cycle today and one weather response. --next-cycle
adds a second cycle today. A poll leaves what the collector leaves: each
attempt's body and .metadata.json, the wait times parsed from a 2xx answer, and
the poll's row in the collection log.
"""

import hashlib
import json
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from ridequeues.config import Settings
from ridequeues.enrichment import FORECAST_URL, _fetch
from ridequeues.ingestion.parsing import parse_wait_times
from ridequeues.ingestion.storage import write_collection_log, write_evidence, write_wait_times

data_dir, next_cycle = Path(sys.argv[1]), "--next-cycle" in sys.argv
settings = Settings(data_dir=data_dir, enrichment_request_delay_seconds=0)
today = datetime.now(UTC).replace(hour=0, minute=5, second=0, microsecond=0)
old = (today - timedelta(days=5)).replace(hour=12)


def ride(ride_id, at, wait=5, **more):
    """One ride, as Queue-Times lists it."""
    updated = (at - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    fields = {"id": ride_id, "name": f"Ride {ride_id}", "is_open": True, "wait_time": wait}
    return {**fields, "last_updated": updated, **more}


def waits(*rides, **top):
    """A park's wait times: the first ride in a land, the others in no land."""
    lands = [{"id": 1, "name": "Main Street", "rides": list(rides[:1])}]
    return json.dumps({"lands": lands, "rides": list(rides[1:]), **top}).encode("utf-8")


def save(park_id, at, attempt, status, body):
    """One answer, saved as the collector saves it: the body, then its metadata."""
    page = "parks.json" if park_id is None else f"parks/{park_id}/queue_times.json"
    metadata = {
        "url": f"https://queue-times.com/{page}",
        "cycle_id": f"cycle-{at:%Y%m%d-%H%M}",
        "park_id": park_id,
        "attempt": attempt,
        "requested_at": (at - timedelta(milliseconds=250)).isoformat(),
        "observed_at": at.isoformat(),
        "http_status": status,
        "headers": {"content-type": "application/json; charset=utf-8"},
        "sha256": hashlib.sha256(body).hexdigest(),
    }
    write_evidence(body, metadata, settings, at, metadata["cycle_id"], park_id)


def poll(park_id, at, *answers):
    """One poll of a park: each attempt's (status, body), its wait times and its log row."""
    cycle, status = f"cycle-{at:%Y%m%d-%H%M}", None  # no answer: the request timed out
    for attempt, (status, body) in enumerate(answers, start=1):
        save(park_id, at, attempt, status, body)
    rows, error = [], "ReadTimeout: timed out" if status is None else None
    if status is not None and 200 <= status < 300:
        try:  # as the collector does: a body it cannot read lands no rows
            rows = parse_wait_times(json.loads(body), park_id, at, cycle)
            write_wait_times(rows, settings, park_id, at, cycle)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
    elif status is not None:
        error = f"CollectionRequestError: HTTP {status}"
    log = {"cycle_id": cycle, "park_id": park_id, "observed_at": at, "http_status": status}
    log |= {"ride_count": len(rows), "duration_ms": 250.0, "error": error, "is_demo": False}
    write_collection_log([log], settings, park_id, at, cycle)


if next_cycle:
    at = today + timedelta(minutes=5)
    for park_id in (160, 51, 56):
        poll(park_id, at, (200, waits(ride(park_id * 100 + 1, at), ride(park_id * 100 + 2, at))))
    poll(4, at, (200, waits(ride(401, at, wait="five"))))  # a field changed its type
    poll(6, at, (200, waits(ride(601, at))[:-1] + b', "rides": []}'))  # "rides" given twice
    sys.exit()

data_dir.mkdir(parents=True)
marker = {"is_demo": True, "generator": "lab_e_build.py"}
(data_dir / "demo.json").write_text(json.dumps(marker), encoding="utf-8")

save(None, old, 1, 200, json.dumps([{"id": 1, "name": "Operator", "parks": []}]).encode())
poll(160, old, (200, waits(ride(16001, old), ride(16002, old))))
poll(51, old, (503, b""), (200, waits(ride(5101, old), ride(5102, old))))

poll(160, today, (200, waits(ride(16001, today), ride(16002, today))))
proxy_page = b"<html><body><h1>502 Bad Gateway</h1></body></html>"
added = ride(5102, today, single_rider_wait=10)  # a ride field the schema does not declare
poll(51, today, (502, proxy_page), (200, waits(ride(5101, today), added)))
poll(56, today, (200, waits(ride(5601, today), ride(5602, today), refresh=300, refresh_s="300")))
poll(4, today, (200, b'{"lands": [], "rides": [], "note": "caf\xe9"}'))  # Latin-1, not UTF-8
poll(6, today)  # timed out


def forecast(request):
    return httpx.Response(200, json={"latitude": 52.37, "longitude": 4.9, "hourly": {}})


with httpx.Client(transport=httpx.MockTransport(forecast)) as client:
    _fetch(settings, client, FORECAST_URL, {"latitude": 52.37, "longitude": 4.9})
```

```bash
EV=data/evidence-lab
$PY $LAB/lab_e_build.py $EV
find $EV/raw/evidence $EV/raw/enrichment_evidence -type f -printf '%5s %p\n' | sort -k2
cat "$(grep -l '"http_status": 503' $EV/raw/evidence/park_id=51/*/*.metadata.json)"; echo
```

```text
   46 data/evidence-lab/raw/enrichment_evidence/api.open-meteo.com/dt=2026-10-23/cba2db109a2c4bb991d1dd9c0dfc8648.json
  237 data/evidence-lab/raw/enrichment_evidence/api.open-meteo.com/dt=2026-10-23/cba2db109a2c4bb991d1dd9c0dfc8648.metadata.json
   44 data/evidence-lab/raw/evidence/dt=2026-10-18/120500000000_cycle-20261018-1205_b0cbf5b49a7442eaa6522b62f781029a.json
  397 data/evidence-lab/raw/evidence/dt=2026-10-18/120500000000_cycle-20261018-1205_b0cbf5b49a7442eaa6522b62f781029a.metadata.json
  295 data/evidence-lab/raw/evidence/park_id=160/dt=2026-10-18/120500000000_cycle-20261018-1205_f15c20ac53294cc1b83222b0acfa054c.json
  412 data/evidence-lab/raw/evidence/park_id=160/dt=2026-10-18/120500000000_cycle-20261018-1205_f15c20ac53294cc1b83222b0acfa054c.metadata.json
  295 data/evidence-lab/raw/evidence/park_id=160/dt=2026-10-23/000500000000_cycle-20261023-0005_692358269cd64fc596a4d607642fb06a.json
  412 data/evidence-lab/raw/evidence/park_id=160/dt=2026-10-23/000500000000_cycle-20261023-0005_692358269cd64fc596a4d607642fb06a.metadata.json
   42 data/evidence-lab/raw/evidence/park_id=4/dt=2026-10-23/000500000000_cycle-20261023-0005_ddeacd81985144ea8167e4c882711397.json
  408 data/evidence-lab/raw/evidence/park_id=4/dt=2026-10-23/000500000000_cycle-20261023-0005_ddeacd81985144ea8167e4c882711397.metadata.json
  291 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-18/120500000000_cycle-20261018-1205_b711bdc7ae574bfabb3fe712b7798302.json
  410 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-18/120500000000_cycle-20261018-1205_b711bdc7ae574bfabb3fe712b7798302.metadata.json
    0 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-18/120500000000_cycle-20261018-1205_b935c262b6dd4c46832f3475dbaec960.json
  410 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-18/120500000000_cycle-20261018-1205_b935c262b6dd4c46832f3475dbaec960.metadata.json
   50 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-23/000500000000_cycle-20261023-0005_3d48cf2fd5c04aa9a14301d1d8226d46.json
  410 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-23/000500000000_cycle-20261023-0005_3d48cf2fd5c04aa9a14301d1d8226d46.metadata.json
  316 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-23/000500000000_cycle-20261023-0005_5d801d9320344196963fad5ae61f35b9.json
  410 data/evidence-lab/raw/evidence/park_id=51/dt=2026-10-23/000500000000_cycle-20261023-0005_5d801d9320344196963fad5ae61f35b9.metadata.json
  327 data/evidence-lab/raw/evidence/park_id=56/dt=2026-10-23/000500000000_cycle-20261023-0005_52c1fcbbda27412b9c33a8ae1fce26c8.json
  410 data/evidence-lab/raw/evidence/park_id=56/dt=2026-10-23/000500000000_cycle-20261023-0005_52c1fcbbda27412b9c33a8ae1fce26c8.metadata.json
{
  "url": "https://queue-times.com/parks/51/queue_times.json",
  "cycle_id": "cycle-20261018-1205",
  "park_id": 51,
  "attempt": 1,
  "requested_at": "2026-10-18T12:04:59.750000+00:00",
  "observed_at": "2026-10-18T12:05:00+00:00",
  "http_status": 503,
  "headers": {
    "content-type": "application/json; charset=utf-8"
  },
  "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
}
```

The sizes are bytes. Now land it. Plain `bronze` lands the nine Parquet
datasets, and the evidence lands when its folders are named (E5). Then look at
the older day's seal, and check:

```bash
$PY -m ridequeues.cli --data-dir $EV lakehouse bronze
$PY -m ridequeues.cli --data-dir $EV lakehouse bronze --dataset evidence --dataset enrichment_evidence
cat $EV/lakehouse/_state/sealed/evidence/$(date -u -d '5 days ago' +%Y%m%d).json; echo
$PY -m ridequeues.cli --data-dir $EV lakehouse check; echo "exit code $?"
```

```text
{
  "run_id": "20261023T104441Z-d0ca3f0b",
  "command": "bronze",
  "args": {
    "dataset": null,
    …
    "tables": [
      "wait_times",
      "collection_log",
      …
      "ride_overrides"
    ]
  },
  "status": "succeeded",
  …
  "duration_seconds": 13.0,
  "timings": {
    "bronze.wait_times": 6.844,
    "bronze.collection_log": 1.625,
    …
  },
  "counts": {
    "bronze": {
      "wait_times": {
        "queries": 2,
        "rows": 10,
        …
      },
      "collection_log": {
        "queries": 2,
        "rows": 7,
        …
      },
      …
    },
    "source_row": true
  },
  "errors": [],
  "peak_rss_bytes": 933183488,
  "isolation": null
}
{
  "run_id": "20261023T104455Z-ed72deaf",
  "command": "bronze",
  "args": {
    "dataset": [
      "evidence",
      "enrichment_evidence"
    ],
    …
    "tables": [
      "evidence",
      "enrichment_evidence"
    ]
  },
  "status": "succeeded",
  …
  "duration_seconds": 15.578,
  "timings": {
    "bronze.evidence": 9.297,
    "bronze.enrichment_evidence": 1.703
  },
  "counts": {
    "bronze": {
      "evidence": {
        "queries": 2,
        "rows": 17,
        "failed": 0,
        "days": {
          "2026-10-18": 7,
          "2026-10-23": 10
        },
        "sealed": [
          "2026-10-18"
        ],
        "reopened": []
      },
      "enrichment_evidence": {
        "queries": 1,
        "rows": 2,
        "failed": 0,
        "days": {
          "2026-10-23": 2
        },
        "sealed": [],
        "reopened": []
      }
    }
  },
  "errors": [],
  "peak_rss_bytes": 1364295680,
  "isolation": null
}
{
  "files": 7,
  "empty_files": 1,
  "unaccounted_empty_files": 0,
  "unaccounted_examples": [],
  "rows": 7,
  "distinct_source_files": 7,
  "sealed_at": "2026-10-23T10:45:07.700885+00:00"
}
{
  "ok": true,
  "problems": [],
  "tables": {
    "bronze.wait_times": {
      "rows": 10,
      "duckdb_rows": 10
    },
    "bronze.collection_log": {
      "rows": 7,
      "duckdb_rows": 7
    }
  }
}
exit code 0
```

For an evidence folder, `rows` counts files: each file is one row of one of the
two tables. Questions: the first `bronze` landed none of the evidence; what
would a live Parquet backfill have started too, had plain `bronze` landed it
(E5)? The `evidence` folder holds 18 files and bronze landed 17; which one did
it skip, and which file accounts for it? How can one query a day take the
catalogue too, which sits in no park folder (E2)? Why was only the older day
sealed, and why does its seal count 7 files when its folder holds 8? What
would `unaccounted_empty_files` say had the 503's metadata never been saved
(E5)? The second run's log (standard error) shows `Callback Server Starting`
before its first query, and the first run's never does; why (E3)? `check`
lists two tables under `tables`; why not the evidence tables (E7)?

**b) Bytes, text and parsing, read by DuckDB.** No Spark this time. Save as
`lab_e_read.py`:

```python
"""Part E, exercise b: the evidence in bronze, read by DuckDB without Spark.

Usage: python lab_e_read.py DATA_DIR
"""

import hashlib
import sys
from pathlib import Path

import duckdb

from ridequeues.lakehouse import duckdb_delta

# The text holds U+FFFD and DuckDB draws its tables with box characters: Windows
# prints neither in its default encoding.
sys.stdout.reconfigure(encoding="utf-8")
data_dir = Path(sys.argv[1])
raw, bronze = data_dir / "raw", data_dir / "lakehouse" / "bronze"
db = duckdb.connect()
duckdb_delta.load(db)
db.execute("SET TimeZone = 'UTC'")  # else DuckDB shows times in this PC's zone
for table in ("evidence_bodies", "evidence_metadata", "wait_times"):
    db.execute(f"CREATE VIEW {table} AS FROM delta_scan('{(bronze / table).as_posix()}')")


def show(title, query):
    print(f"-- {title}")
    db.sql(query).show(max_width=160)


show(
    "every body: its bytes, whether its text is exact, and how it parsed",
    """SELECT _source_day AS day, coalesce(host, 'park ' || park_id, 'catalogue') AS origin,
              length, body_is_exact AS exact, content IS NOT NULL AS bytes_kept, _parse_error,
              _rescued_data
       FROM evidence_bodies ORDER BY _source_file""",
)
show(
    "the body that is not UTF-8",
    "SELECT body, content FROM evidence_bodies WHERE NOT body_is_exact",
)
show(
    "park 51's attempts on the older day, as their metadata recorded them",
    """SELECT parsed.attempt, parsed.http_status, parsed.sha256 FROM evidence_metadata
       WHERE park_id = 51 AND _source_day = (SELECT min(_source_day) FROM evidence_metadata)
       ORDER BY parsed.attempt""",
)
show(
    "a ride field the schema does not declare: dropped from parsed, kept by wait_times",
    """SELECT 'parsed' AS source, to_json(parsed.rides[1]) AS ride FROM evidence_bodies
       WHERE body LIKE '%single_rider_wait%'
       UNION ALL
       SELECT 'wait_times', payload_json FROM wait_times
       WHERE payload_json LIKE '%single_rider_wait%'""",
)

name, in_bronze = db.execute(
    "SELECT _source_file, sha256 FROM evidence_bodies WHERE park_id = 160 ORDER BY 1 DESC LIMIT 1"
).fetchone()
(recorded,) = db.execute(
    "SELECT parsed.sha256 FROM evidence_metadata WHERE _source_file = ?",
    [name.removesuffix(".json") + ".metadata.json"],
).fetchone()
print(f"-- the checksum of {name}")
print("on disk:  ", hashlib.sha256((raw / name).read_bytes()).hexdigest())
print("in bronze:", in_bronze)
print("recorded: ", recorded)
```

```bash
$PY $LAB/lab_e_read.py $EV
```

```text
-- every body: its bytes, whether its text is exact, and how it parsed
┌────────────┬────────────────────┬────────┬─────────┬────────────┬──────────────┬───────────────────────────────────┐
│    day     │       origin       │ length │  exact  │ bytes_kept │ _parse_error │           _rescued_data           │
│    date    │      varchar       │ int64  │ boolean │  boolean   │   boolean    │              varchar              │
├────────────┼────────────────────┼────────┼─────────┼────────────┼──────────────┼───────────────────────────────────┤
│ 2026-10-23 │ api.open-meteo.com │     46 │ true    │ false      │ NULL         │ NULL                              │
│ 2026-10-18 │ catalogue          │     44 │ true    │ false      │ NULL         │ NULL                              │
│ 2026-10-18 │ park 160           │    295 │ true    │ false      │ false        │ NULL                              │
│ 2026-10-23 │ park 160           │    295 │ true    │ false      │ false        │ NULL                              │
│ 2026-10-23 │ park 4             │     42 │ false   │ true       │ false        │ {"note":"caf�"}                   │
│ 2026-10-18 │ park 51            │    291 │ true    │ false      │ false        │ NULL                              │
│ 2026-10-23 │ park 51            │     50 │ true    │ false      │ true         │ NULL                              │
│ 2026-10-23 │ park 51            │    316 │ true    │ false      │ false        │ NULL                              │
│ 2026-10-23 │ park 56            │    327 │ true    │ false      │ false        │ {"refresh":300,"refresh_s":"300"} │
└────────────┴────────────────────┴────────┴─────────┴────────────┴──────────────┴───────────────────────────────────┘

-- the body that is not UTF-8
┌────────────────────────────────────────────┬───────────────────────────────────────────────────────────────────────┐
│                    body                    │                                content                                │
│                  varchar                   │                                 blob                                  │
├────────────────────────────────────────────┼───────────────────────────────────────────────────────────────────────┤
│ {"lands": [], "rides": [], "note": "caf�"} │ {\x22lands\x22: [], \x22rides\x22: [], \x22note\x22: \x22caf\xE9\x22} │
└────────────────────────────────────────────┴───────────────────────────────────────────────────────────────────────┘

-- park 51's attempts on the older day, as their metadata recorded them
┌─────────┬─────────────┬──────────────────────────────────────────────────────────────────┐
│ attempt │ http_status │                              sha256                              │
│  int64  │    int64    │                             varchar                              │
├─────────┼─────────────┼──────────────────────────────────────────────────────────────────┤
│       1 │         503 │ e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 │
│       2 │         200 │ b0b15a11db1b6518c593371d43f11f4db9162b2be0040c9807f03487cbb6ea54 │
└─────────┴─────────────┴──────────────────────────────────────────────────────────────────┘

-- a ride field the schema does not declare: dropped from parsed, kept by wait_times
┌────────────┬─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│   source   │                                                                ride                                                                 │
│  varchar   │                                                                json                                                                 │
├────────────┼─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┤
│ parsed     │ {"id":5102,"name":"Ride 5102","is_open":true,"wait_time":5,"last_updated":"2026-10-23 00:04:00+00"}                                 │
│ wait_times │ {"id": 5102, "name": "Ride 5102", "is_open": true, "wait_time": 5, "last_updated": "2026-10-23T00:04:00Z", "single_rider_wait": 10} │
└────────────┴─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘

-- the checksum of evidence/park_id=160/dt=2026-10-23/000500000000_cycle-20261023-0005_692358269cd64fc596a4d607642fb06a.json
on disk:   3fd96fa7c60ea817204d358f19adc4e8dceffce8abc422bff9dd268875a8ffd9
in bronze: 3fd96fa7c60ea817204d358f19adc4e8dceffce8abc422bff9dd268875a8ffd9
recorded:  3fd96fa7c60ea817204d358f19adc4e8dceffce8abc422bff9dd268875a8ffd9
```

Questions: why is `bytes_kept` false for every body but park 4's, and what would
DuckDB have done had bronze stored that body's bytes as text unchanged (E2)? Why
is `_parse_error` NULL for the weather answer and the catalogue, and which body
has it true; does `check` count that answer's rides (E6)? What would a
`map<string,string>` parse have made of park 56's `300` and `"300"`? Compute
`hashlib.sha256(b"").hexdigest()` in Python and compare it with attempt 1's
`sha256`: which two rules of E6 rely on that value? Which of the three
checksums at the end would change if the raw file were edited now, and would
`check` notice (E7)?

**c) Stop a micro-batch between its two appends.** The script saves one more
answer, then runs bronze for the `evidence` folder twice, the first time
stopping right after the bodies' append, as a run killed at that moment would.
It calls `run_bronze` directly, as part F's exercise c does, and takes the writer
lock first (H2). Save as `lab_e_stop.py`:

```python
"""Part E, exercise c: stop a micro-batch between its two appends, then run it again.

Usage: python lab_e_stop.py DATA_DIR

Saves one more answer today, then runs bronze for the evidence folder twice. The
first run stops right after the bodies' append, as a run killed at that moment
would; the second takes the batch up again from the query's checkpoint. Holds
the writer lock while it writes, as bronze does (part H2).
"""

import hashlib
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from ridequeues.config import Settings
from ridequeues.ingestion.storage import write_evidence
from ridequeues.lakehouse import evidence
from ridequeues.lakehouse.bronze import run_bronze
from ridequeues.lakehouse.layout import Lakehouse, writer_lock
from ridequeues.lakehouse.spark import get_spark

settings = Settings(data_dir=Path(sys.argv[1]))
lakehouse = Lakehouse(settings)
now = datetime.now(UTC)
body = b'{"lands": [], "rides": []}'
url = "https://queue-times.com/parks/275/queue_times.json"
metadata = {"url": url, "cycle_id": "lab-stop", "park_id": 275, "attempt": 1}
metadata |= {"observed_at": now.isoformat(), "http_status": 200}
metadata["sha256"] = hashlib.sha256(body).hexdigest()
print("saved", write_evidence(body, metadata, settings, now, "lab-stop", 275).name)
checkpoint = lakehouse.checkpoint("evidence", now.date())
real_append = evidence._append


def append(rows, table, app, batch_id):
    """The batch function's append, printed; it raises after the bodies' when stopping."""
    print(f"append to {table.name}: txnAppId {app}, txnVersion {batch_id}")
    real_append(rows, table, app, batch_id)
    if stopping and table.name == "evidence_bodies":
        raise RuntimeError("stopped between the two appends")


def batches(folder):
    return sorted(int(name.name) for name in (checkpoint / folder).iterdir() if name.stem.isdigit())


def show_state():
    """The checkpoint's batches, and the commits of each table that hold this query's txn."""
    query = json.loads((checkpoint / "metadata").read_text(encoding="utf-8"))["id"]
    print(f"query {query}: offsets {batches('offsets')}, commits {batches('commits')}")
    for table in ("evidence_bodies", "evidence_metadata"):
        log = sorted((lakehouse.bronze(table) / "_delta_log").glob("*.json"))
        found = []
        for commit in log:
            for line in commit.read_text(encoding="utf-8").splitlines():
                txn = json.loads(line).get("txn", {})
                if txn.get("appId") == query:
                    found.append(f"commit {int(commit.stem)} has txnVersion {txn['version']}")
        print(f"{table}: {len(log)} commits; {', '.join(found)}")


spark = get_spark(settings)
evidence._append = append
with writer_lock(lakehouse, "lab_e_stop"):
    for stopping in (True, False):
        print("-- run 1, stopped after the bodies' append" if stopping else "-- run 2")
        for query in run_bronze(settings, spark, tables=["evidence"]).queries:
            print(f"bronze {query.table}, {query.day}: {query.rows} files; error: {query.error}")
        show_state()
for table in ("evidence_bodies", "evidence_metadata"):
    rows = spark.read.format("delta").load(lakehouse.bronze(table).as_posix())
    print(table, "rows of the new answer:", rows.where("_source_file LIKE '%lab-stop%'").count())
```

```bash
$PY $LAB/lab_e_stop.py $EV
```

```text
saved 104527017080_lab-stop_b32806cbe8714bd39216ec058ce06512.json
-- run 1, stopped after the bodies' append
append to evidence_bodies: txnAppId cef26e21-90ad-4a37-9121-ee709bc48842, txnVersion 1
bronze evidence, 2026-10-23: 0 files; error: RuntimeError: stopped between the two appends
query cef26e21-90ad-4a37-9121-ee709bc48842: offsets [0, 1], commits [0]
evidence_bodies: 4 commits; commit 1 has txnVersion 0, commit 3 has txnVersion 1
evidence_metadata: 3 commits; commit 1 has txnVersion 0
-- run 2
append to evidence_bodies: txnAppId cef26e21-90ad-4a37-9121-ee709bc48842, txnVersion 1
append to evidence_metadata: txnAppId cef26e21-90ad-4a37-9121-ee709bc48842, txnVersion 1
bronze evidence, 2026-10-23: 2 files; error: None
query cef26e21-90ad-4a37-9121-ee709bc48842: offsets [0, 1], commits [0, 1]
evidence_bodies: 4 commits; commit 1 has txnVersion 0, commit 3 has txnVersion 1
evidence_metadata: 4 commits; commit 1 has txnVersion 0, commit 3 has txnVersion 1
evidence_bodies rows of the new answer: 1
evidence_metadata rows of the new answer: 1
```

The run's error is the one the batch function raised (E3). Standard error shows
Spark's side of it: `[FOREACH_BATCH_USER_FUNCTION_ERROR] An error occurred in
the user provided function in foreach batch sink`, and the Python traceback
after `An exception was raised by the Python Proxy`. Questions: after run 1,
the checkpoint has `offsets` 0 and 1 but `commits` 0 only; what did that tell
run 2? Run 2 called the bodies' append again, with the same `txnAppId` and
`txnVersion`, and the table got no new commit; where did Delta find that it
already had that batch? Why is the batch numbered 1, not 0, and which queries
made commits 0 and 2 of `evidence_bodies`? What would have landed had the
script passed the run's id as `txnAppId`?

**d) A changed source, and damaged evidence.** A second cycle today, at 00:10,
has two answers the service handles in its own way, park 4's
`"wait_time": "five"` and park 6's `"rides"` given twice. Then three kinds of
damage before bronze lands the cycle, and one after. Bronze lands the three
datasets the cycle wrote, named, and takes the evidence after the other two:

```bash
DAY=$(date -u +%Y-%m-%d)
Q=$EV/raw/evidence
$PY $LAB/lab_e_build.py $EV --next-cycle
# A byte of park 160's new answer changes after the service saved it:
sed -i 's/"wait_time": 5/"wait_time": 6/' $(ls $Q/park_id=160/dt=$DAY/0010*.json | grep -v metadata)
# Park 51's new wait times are lost, and park 56's new answer, body and metadata:
rm $EV/raw/wait_times/park_id=51/dt=$DAY/0010*.parquet
rm $Q/park_id=56/dt=$DAY/0010*
$PY -m ridequeues.cli --data-dir $EV lakehouse bronze --dataset wait_times --dataset collection_log --dataset evidence
# A body that landed in exercise a leaves raw:
FIRST=$(ls $Q/park_id=160/dt=$DAY/0005*.json | grep -v metadata)
mv $FIRST $LAB/
$PY -m ridequeues.cli --data-dir $EV lakehouse check; echo "exit code $?"
```

```text
{
  "run_id": "20261023T104542Z-0b1245bd",
  "command": "bronze",
  …
  "status": "succeeded",
  …
  "counts": {
    "bronze": {
      "wait_times": {
        "queries": 1,
        "rows": 5,
        …
      },
      "collection_log": {
        "queries": 1,
        "rows": 5,
        …
      },
      "evidence": {
        "queries": 1,
        "rows": 8,
        "failed": 0,
        "days": {
          "2026-10-23": 8
        },
        "sealed": [],
        "reopened": []
      }
    },
  …
}
{
  "ok": false,
  "problems": [
    {
      "table": "bronze.evidence",
      "day": "2026-10-23",
      "problem": "evidence_checksum_mismatch",
      "detail": "1 body whose sha256 differs from the one the metadata recorded: evidence/park_id=160/dt=2026-10-23/001000000000_cycle-20261023-0010_81a23cc24d744cb386921ba825c4a977.json; the file changed after the service saved it, or the metadata did"
    },
    {
      "table": "bronze.evidence",
      "day": "2026-10-23",
      "problem": "evidence_ledger",
      "detail": "1 raw file in bronze no longer in raw: evidence/park_id=160/dt=2026-10-23/000500000000_cycle-20261023-0005_692358269cd64fc596a4d607642fb06a.json"
    },
    {
      "table": "bronze.evidence",
      "day": "2026-10-23",
      "problem": "evidence_count_mismatch",
      "detail": "In 3 polls, the latest 2xx answer lists another number of rides than bronze wait_times holds: cycle-20261023-0010 (park 4): 1 listed, 0 in wait_times, cycle-20261023-0010 (park 51): 2 listed, 0 in wait_times, cycle-20261023-0010 (park 6): 0 listed, 1 in wait_times. A body the service refused lands no rows: its row in collection_log says why"
    },
    {
      "table": "bronze.evidence",
      "day": "2026-10-23",
      "problem": "missing_evidence",
      "detail": "1 poll logged with an HTTP status has no answer with that status in the evidence: cycle-20261023-0010 (park 56, HTTP 200). The service saves each answer before it logs the poll"
    }
  ],
  "tables": {
    "bronze.wait_times": {
      "rows": 15,
      "duckdb_rows": 15
    },
    "bronze.collection_log": {
      "rows": 12,
      "duckdb_rows": 12
    }
  }
}
exit code 1
```

Before reading on, match each problem to its cause. Then look at the cycle's
polls as the collection log and the evidence saw them. Save as
`lab_e_polls.py`:

```python
"""Part E, exercise d: one cycle's polls, as the collection log and the evidence saw them.

Usage: python lab_e_polls.py DATA_DIR CYCLE_ID
"""

import sys
from pathlib import Path

import duckdb

from ridequeues.lakehouse import duckdb_delta

sys.stdout.reconfigure(encoding="utf-8")  # DuckDB draws its tables with box characters
data_dir, cycle = Path(sys.argv[1]), sys.argv[2]
bronze = data_dir / "lakehouse" / "bronze"
db = duckdb.connect()
duckdb_delta.load(db)
for table in ("evidence_bodies", "evidence_metadata", "collection_log"):
    db.execute(f"CREATE VIEW {table} AS FROM delta_scan('{(bronze / table).as_posix()}')")
query = """
    SELECT log.park_id, log.http_status, log.ride_count, body.sha256 IS NOT NULL AS saved,
           body._parse_error, body.parsed._corrupt_record IS NOT NULL AS corrupt,
           split_part(log.error, chr(10), 1) AS error
    FROM collection_log AS log
    LEFT JOIN evidence_metadata AS meta
      ON meta.parsed.cycle_id = log.cycle_id AND meta.parsed.park_id = log.park_id
    LEFT JOIN evidence_bodies AS body
      ON body._source_file = replace(meta._source_file, '.metadata.json', '.json')
    WHERE log.cycle_id = ?
    ORDER BY log.park_id
"""
db.sql(query, params=[cycle]).show(max_width=160)
```

```bash
$PY $LAB/lab_e_polls.py $EV cycle-$(date -u +%Y%m%d)-0010
```

```text
┌─────────┬─────────────┬────────────┬─────────┬──────────────┬─────────┬──────────────────────────────────────────────────────┐
│ park_id │ http_status │ ride_count │  saved  │ _parse_error │ corrupt │                        error                         │
│  int64  │    int64    │   int64    │ boolean │   boolean    │ boolean │                       varchar                        │
├─────────┼─────────────┼────────────┼─────────┼──────────────┼─────────┼──────────────────────────────────────────────────────┤
│       4 │         200 │          0 │ true    │ false        │ true    │ ValidationError: 1 validation error for QueuePayload │
│       6 │         200 │          1 │ true    │ true         │ false   │ NULL                                                 │
│      51 │         200 │          2 │ true    │ false        │ false   │ NULL                                                 │
│      56 │         200 │          2 │ false   │ NULL         │ false   │ NULL                                                 │
│     160 │         200 │          2 │ true    │ false        │ false   │ NULL                                                 │
└─────────┴─────────────┴────────────┴─────────┴──────────────┴─────────┴──────────────────────────────────────────────────────┘
```

Put the body back and check again:

```bash
mv $LAB/$(basename $FIRST) $(dirname $FIRST)/
$PY -m ridequeues.cli --data-dir $EV lakehouse check; echo "exit code $?"
```

```text
{
  "ok": false,
  "problems": [
    {
      "table": "bronze.evidence",
      "day": "2026-10-23",
      "problem": "evidence_checksum_mismatch",
      …
    },
    {
      "table": "bronze.evidence",
      "day": "2026-10-23",
      "problem": "evidence_count_mismatch",
      …
    },
    {
      "table": "bronze.evidence",
      "day": "2026-10-23",
      "problem": "missing_evidence",
      …
    }
  ],
  …
}
exit code 1
```

<details>
<summary>Answers: where each problem comes from</summary>

- **`evidence_checksum_mismatch`: park 160's new answer.** `sed` changed a byte
  after the service saved the body. Bronze's `sha256` is the checksum of the
  bytes it read, the metadata's is the one recorded when the answer arrived.
  The body still lists two rides, so its count matches. Live, the first step is
  the backup's copy of the file; the evidence is never rewritten.
- **`evidence_ledger`: park 160's body from exercise a.** It left raw after it
  landed. On an open day `check` compares the names both ways, as the Parquet
  ledger does (`missing_from_raw`), so the line went once the file was back.
- **`evidence_count_mismatch`: three polls, three causes.** Park 4: the service
  refused the body (`corrupt` is true, and the log has the `ValidationError`),
  so its ride never reached `wait_times`; the spec's equality reports this by
  design. Park 51: the body and the log both say 2 rides (`ride_count`), but the
  wait-times file was lost before bronze took it. Had the file still been in
  raw, waiting for the next bronze run, the poll would not have been counted,
  and the `wait_times` ledger would have reported the file instead (E6). Park 6:
  the body gives `"rides"` twice, so bronze calls it a parse error and counts no
  rides, while Python's parser kept the last `"rides"` and the service landed
  the land's ride (decision W12).
- **`missing_evidence`: park 56.** The log says HTTP 200 and 2 rides, but the
  answer's body and metadata are gone (`saved` is false), so no answer records
  that 200. Its wait times are in bronze; without its answer the poll cannot be
  counted either.
- **The second check** still has three problems. Bronze keeps the evidence as it
  read it, so a changed body, a refused one or a lost answer stays a problem
  until someone finds out why; no command clears it.

</details>

**e) Reset either folder.** A dry run starts no Spark:

```bash
$PY -m ridequeues.cli --data-dir $EV lakehouse reset --layer bronze --dataset enrichment_evidence --dry-run
```

```text
{
  "layer": "bronze",
  "tables": [
    "enrichment_evidence"
  ],
  "dry_run": true,
  "paths": [
    "data\\evidence-lab\\lakehouse\\bronze\\evidence_bodies",
    "data\\evidence-lab\\lakehouse\\bronze\\evidence_metadata",
    "data\\evidence-lab\\lakehouse\\_ckpt\\b\\evidence",
    "data\\evidence-lab\\lakehouse\\_state\\sealed\\evidence",
    "data\\evidence-lab\\lakehouse\\_ckpt\\b\\enrichment_evidence"
  ]
}
```

Questions: why does a reset of the enrichment folder remove
`_ckpt/b/evidence` too? Had it removed the two tables but only the enrichment
folder's checkpoints and seals, what would the next bronze run have landed? The
lab folder is yours: remove it when you are done (`rm -rf $EV`).

---

## Part F: Silver

### F1. Five tables, rebuilt in full

Silver holds one cleaned row per real-world fact, built by
[silver.py](../src/ridequeues/lakehouse/silver.py) from bronze with exactly
dbt's rules (spec Section 5):

| Silver table | One row per | Mirrors | In short |
| --- | --- | --- | --- |
| `parks` | park | `stg_parks` | The latest catalogue row, corrected column by column by the latest registry row |
| `poll_log` | poll (cycle and park) | `stg_collection_log` | The latest log row of each poll |
| `wait_polls` | poll and ride | `stg_wait_times` | The first raw row of each poll and ride, with `raw_row_count`, local times and the stale, outlier and unknown flags |
| `complete_polls` | poll | `int_complete_polls` | Polls that succeeded and received every ride they listed, numbered per park (`poll_sequence`) |
| `wait_readings` | reading (ride and source time) | `fact_wait_observation`, without `ride_key` | The first complete poll that received each reading, with `poll_count`, `last_observed_at`, `park_collision` and `source_conflict` |

A *reading* is one value the source published for a ride, known by the source's
own time (`source_updated_at`) or, when it gave none, by the time it was received.
`ride_key` comes from dbt's ride history, which moves to silver in 3b.

Each `lakehouse silver` run is a **full refresh**: it rebuilds all five tables
from all of bronze and writes each over its previous version in one Delta
commit. The tables are written in that order, and each is read back from its new
version before the next one is built. A DataFrame is a plan, so building
`wait_readings` from the plan of `wait_polls` would make Spark recompute
`wait_polls` from bronze once for every table that uses it. An error stops the
run; the next run rebuilds all five anyway. Part 3c-A splits three of the
tables into day folders and adds an incremental refresh beside this full one
(Part F3).

### F2. Window functions and de-duplication

A **window function** computes a value for each row from a group of related
rows (its *window*) without collapsing them, as `groupBy` would. dbt's staging
models de-duplicate with one:

```sql
row_number() over (partition by cycle_id, park_id, ride_id
                   order by observed_at, source_updated_at desc, ride_name) as row_rank
... where row_rank = 1
```

Silver writes the same in PySpark (`_first` in `silver.py`):

```python
window = Window.partitionBy("cycle_id", "park_id", "ride_id").orderBy(
    *order_nulls_last("observed_at", "-source_updated_at", "ride_name")
)
numbered = frame.withColumn("_row", F.row_number().over(window))
first = numbered.where(F.col("_row") == 1).drop("_row")
```

`partitionBy` makes the groups, `orderBy` the order inside each, and
`row_number()` numbers the rows 1, 2, 3, so keeping row 1 keeps each group's
first row. An aggregate over a window without `orderBy`, such as
`F.count(F.lit(1)).over(Window.partitionBy(...))` for `raw_row_count`, sees the
whole group. With an `orderBy` it would see a running frame, from the first row
to the current one, and count 1, 2, 3; that is why `build_wait_readings` uses
one window for `row_number()` and another, unordered, for `poll_count` and
`last_observed_at`. Every window needs a shuffle that brings each group's rows
into one task: `Exchange hashpartitioning(...)` in exercise b's plan.

### F3. Where DuckDB and Spark disagree

The reviews found that a straight translation of dbt's SQL into Spark returns
different values in about a dozen places. Each rule below has a helper in
[rules.py](../src/ridequeues/lakehouse/rules.py) and a unit test; exercise a
shows most of them side by side.

| Rule | DuckDB (dbt) | Spark by default | Silver |
| --- | --- | --- | --- |
| 1. NULLs in sorts | Last, both directions | First when ascending | `order_nulls_last` for every sort and window |
| 2. Minutes between instants | `datediff('second', a, b) / 60.0` counts second boundaries: 10:00:00.9 to 10:00:01.1 is 1 | `timestampdiff` measures elapsed time: 0. In SQL text `/ 60.0` gives a `decimal(27,6)` | `minutes_between`: `(unix_seconds(b) - unix_seconds(a)) / 60.0` in the DataFrame API, a DOUBLE |
| 3. Timestamp text in keys | `2026-09-09 10:00:00.12+00` | `2026-09-09 10:00:00.12` | `ts_key_text`: Spark's text plus `+00` |
| 4. Local time | Each local field reads the FROM clause's `local_time`, not the new alias | A chain of `withColumn` calls would read the new column | `local_fields`: one temporary zone-less value, every field derived from it at once |
| 5. Weekday | `isodow`: Monday 1 to Sunday 7 | `dayofweek`: Sunday 1 | `extract(DAYOFWEEK_ISO ...)` |
| 6. Flags | `coalesce(age > 20 or age < -5, true)`, outlier `coalesce(..., false)`, unknown without coalesce | the same SQL works | `is_stale`, `is_outlier`, `is_unknown`, with limits from Settings and `dbt_project.yml`, as dbt gets them |
| 7. Counting rows | `count(*)` | `count(column)` skips NULLs | `count(lit(1))` |
| 8. Offset text | `+05:30`, `-04:00`, zero as `+00:00` | no such helper | `iso_offset_suffix` |
| 9. DOUBLE to integer | Rounds half to even: 2.5 to 2, 3.5 to 4 | Truncates: 3.5 to 3 | dbt's `floor()` is kept, so both agree |
| 10. String order | Byte by byte | Byte by byte (`UTF8_BINARY`, Spark 4's default collation) | nothing to do |
| 11. Zone names | Refuses `+05:30` ("Unknown TimeZone") | Reads `+05:30` as an offset | `checked_zone` fails the query the same way; it also refuses `UTC+05:30`, which DuckDB reads as +05:00 (spec D17) |

Java's and DuckDB's time-zone databases agreed on every hour of 2026 and 2027
for every zone the parks use; `test_time_zone_databases_agree` keeps checking
that.

Two of dbt's sorts are not total, so DuckDB itself may keep either of two rows:
one ride listed twice in a payload with the same time and name, and two log rows
of one poll at the same time. 3a does not change dbt; the comparison treats such
a *tied group* as matching when the columns every candidate shares agree (G2).
Part 3c-A gives silver alone final tie-breakers, so that an incremental and a
full refresh keep the same row (F3.8); dbt is unchanged, and adding them to dbt
too is left to module 4.

### F4. Why the old `transform_wait_times` differs

Before this module, `ridequeues spark-export` ran `transform_wait_times` from
`spark_etl.py`, an earlier PySpark version of the readings table. The spec
rejected it as a seed for silver, and T1 removed it with `spark-export`,
because it does not implement dbt's rules (spec Section 5, "Not a seed"):

1. No per-poll de-duplication: it ranks raw rows, so a replayed file or a ride
   listed twice counts twice.
2. No completeness: readings from incomplete or failed polls are kept.
3. Elapsed-time staleness without the `-5` rule: a source far in the future is
   not stale.
4. Collision folded into conflict: one ride id in two parks counts as a
   conflict.
5. Scrubbed names: it trims and collapses spaces in `ride_name`; dbt keeps the
   source's names.
6. Hard-coded limits: 600 minutes for outliers, in the code.

Exercise c runs it beside silver. Predict first.

### F5. Exercises

**a) One question, two engines.** Save as `lab_f_rules.py`:

```python
"""Part F, exercise a: one question, two engines, and where their answers part."""

from pathlib import Path

import duckdb

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo")))
duck = duckdb.connect()
duck.execute("SET TimeZone = 'UTC'")  # as dbt's profile does

A, B = "2026-09-09 10:00:00.9", "2026-09-09 10:00:01.1"
CASES = (
    (
        "Rule 1: an ascending sort of 2, NULL, 1",
        "SELECT collect_list(coalesce(cast(n AS STRING), 'NULL')) FROM "
        "(SELECT n FROM VALUES (2), (NULL), (1) AS t(n) ORDER BY n)",
        "SELECT list(coalesce(cast(n AS VARCHAR), 'NULL') ORDER BY n) "
        "FROM (VALUES (2), (NULL), (1)) AS t(n)",
    ),
    (
        "Rule 2: seconds from 10:00:00.9 to 10:00:01.1",
        f"SELECT timestampdiff(SECOND, TIMESTAMP '{A}', TIMESTAMP '{B}')",
        f"SELECT datediff('second', TIMESTAMPTZ '{A}+00', TIMESTAMPTZ '{B}+00')",
    ),
    (
        "Rule 2: ... the way silver counts them",
        f"SELECT unix_seconds(TIMESTAMP '{B}') - unix_seconds(TIMESTAMP '{A}')",
        f"SELECT datediff('second', TIMESTAMPTZ '{A}+00', TIMESTAMPTZ '{B}+00')",
    ),
    (
        "Rule 2: the type of a whole number / 60.0 in SQL",
        "SELECT typeof(CAST(90 AS BIGINT) / 60.0)",
        "SELECT typeof(CAST(90 AS BIGINT) / 60.0)",
    ),
    (
        "Rule 3: a timestamp as text",
        "SELECT CAST(TIMESTAMP '2026-09-09 10:00:00.120000' AS STRING)",
        "SELECT CAST(TIMESTAMPTZ '2026-09-09 10:00:00.120000+00' AS VARCHAR)",
    ),
    (
        "Rule 5: the weekday of Sunday 2026-09-13",
        "SELECT dayofweek(DATE '2026-09-13')",
        "SELECT extract(isodow FROM DATE '2026-09-13')",
    ),
    (
        "Rule 9: 2.5 and 3.5 (DOUBLE) cast to an integer",
        "SELECT array(CAST(CAST(2.5 AS DOUBLE) AS INT), CAST(CAST(3.5 AS DOUBLE) AS INT))",
        "SELECT [CAST(CAST(2.5 AS DOUBLE) AS INTEGER), CAST(CAST(3.5 AS DOUBLE) AS INTEGER)]",
    ),
    (
        "Rule 11: 10:00 UTC in the zone '+05:30'",
        "SELECT CAST(convert_timezone('UTC', '+05:30', TIMESTAMP_NTZ '2026-09-09 10:00:00') "
        "AS STRING)",
        "SELECT CAST(timezone('+05:30', TIMESTAMPTZ '2026-09-09 10:00:00+00') AS VARCHAR)",
    ),
)


def run_spark(sql: str) -> str:
    try:
        return repr(spark.sql(sql).first()[0])
    except Exception as error:
        return f"error {error.getCondition()}"


def run_duckdb(sql: str) -> str:
    try:
        return repr(duck.sql(sql).fetchone()[0])
    except duckdb.Error as error:
        return f"error {type(error).__name__}: {str(error).splitlines()[0][:60]}"


for title, spark_sql, duckdb_sql in CASES:
    print(title)
    print("  Spark: ", run_spark(spark_sql))
    print("  DuckDB:", run_duckdb(duckdb_sql))
```

```bash
$PY $LAB/lab_f_rules.py
```

```text
Rule 1: an ascending sort of 2, NULL, 1
  Spark:  ['NULL', '1', '2']
  DuckDB: ['1', '2', 'NULL']
Rule 2: seconds from 10:00:00.9 to 10:00:01.1
  Spark:  0
  DuckDB: 1
Rule 2: ... the way silver counts them
  Spark:  1
  DuckDB: 1
Rule 2: the type of a whole number / 60.0 in SQL
  Spark:  'decimal(27,6)'
  DuckDB: 'DOUBLE'
Rule 3: a timestamp as text
  Spark:  '2026-09-09 10:00:00.12'
  DuckDB: '2026-09-09 10:00:00.12+00'
Rule 5: the weekday of Sunday 2026-09-13
  Spark:  1
  DuckDB: 7
Rule 9: 2.5 and 3.5 (DOUBLE) cast to an integer
  Spark:  [2, 3]
  DuckDB: [2, 4]
Rule 11: 10:00 UTC in the zone '+05:30'
  Spark:  '2026-09-09 15:30:00'
  DuckDB: error NotImplementedException: Not implemented Error: Unknown TimeZone '+05:30'!
```

Questions: if silver sorted with Spark's default, which row would win dbt's
`order by ... ride_name` for a ride listed once with a name and once without?
`source_age_minutes` is a DOUBLE in dbt; what would the comparison report if
silver computed it in Spark SQL text instead? Why does a fixed-offset zone fail
silver's run instead of being accepted, given that Spark can compute it?

**b) One reading, the polls that received it.** The demo has "stale entries": a
source time that stops moving while the polls go on. Save as `lab_f_window.py`:

```python
"""Part F, exercise b: one reading, the polls that received it, and the window that keeps one."""

import contextlib
import io
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.rules import order_nulls_last
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo")))
silver = Path("data/demo/lakehouse/silver").absolute().as_posix()
readings = spark.read.format("delta").load(f"{silver}/wait_readings")
readings.groupBy("poll_count").count().orderBy("poll_count").show()

one = readings.where("poll_count = 10").orderBy("ride_id", "source_identity_at").first()
print(f"reading: ride {one.ride_id} ({one.ride_name}), source time {one.source_updated_at}")

polls = spark.read.format("delta").load(f"{silver}/wait_polls")
complete = spark.read.format("delta").load(f"{silver}/complete_polls").select("cycle_id", "park_id")
received = polls.join(complete, ["cycle_id", "park_id"]).where(
    (F.col("ride_id") == one.ride_id) & (F.col("source_updated_at") == one.source_updated_at)
)
reading = Window.partitionBy("ride_id", "source_updated_at")  # one group per reading
first = reading.orderBy(*order_nulls_last("observed_at", "cycle_id", "park_id"))
receipts = received.select(
    "cycle_id",
    "observed_at",
    "wait_minutes",
    "source_age_minutes",
    "is_stale",
    F.row_number().over(first).alias("receipt"),
    F.count(F.lit(1)).over(reading).alias("poll_count"),
    F.max("observed_at").over(reading).alias("last_observed_at"),
)
receipts.orderBy("observed_at").show(truncate=False)

plan = io.StringIO()
with contextlib.redirect_stdout(plan):
    receipts.explain()
for line in plan.getvalue().splitlines():
    if "Window [" in line or "Exchange" in line:
        print(line.strip()[:150])
```

```bash
$PY $LAB/lab_f_window.py
```

```text
+----------+------+
|poll_count| count|
+----------+------+
|         1|   524|
|         2|870824|
|        10|    32|
+----------+------+

reading: ride 2 (Indiana Jones® and the Temple of Peril), source time 2026-09-28 03:25:00
+--------------------+-------------------+------------+------------------+--------+-------+----------+-------------------+
|cycle_id            |observed_at        |wait_minutes|source_age_minutes|is_stale|receipt|poll_count|last_observed_at   |
+--------------------+-------------------+------------+------------------+--------+-------+----------+-------------------+
|demo-4-20260928T1100|2026-09-28 11:00:00|10          |35.0              |true    |1      |10        |2026-09-28 11:45:00|
|demo-4-20260928T1105|2026-09-28 11:05:00|10          |40.0              |true    |2      |10        |2026-09-28 11:45:00|
…
|demo-4-20260928T1145|2026-09-28 11:45:00|10          |80.0              |true    |10     |10        |2026-09-28 11:45:00|
+--------------------+-------------------+------------+------------------+--------+-------+----------+-------------------+

+- Window [count(1) windowspecdefinition(ride_id#609L, source_updated_at#614, specifiedwindowframe(RowFrame, unboundedpreceding$(), unboundedfollowing
+- Window [row_number() windowspecdefinition(ride_id#609L, source_updated_at#614, observed_at#613 ASC NULLS LAST, cycle_id#607 ASC NULLS LAST, park_id
+- Exchange hashpartitioning(ride_id#609L, source_updated_at#614, 4), ENSURE_REQUIREMENTS, [plan_id=657]
+- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false], input[1, bigint, false]),false), [plan_id=653]
```

The demo polls every 5 minutes and most source times change every 10, so most
readings arrive twice. The `BroadcastExchange` is the join with
`complete_polls`: Spark copied that small table to every task instead of
shuffling the large one. Questions: silver keeps receipt 1; which of its columns
come from receipt 1 and which from all ten? What would `poll_count` show on each
row if it used the ordered window `first`? Why is even the first receipt stale?

**c) Predict, then run the old code beside silver.** For each of the six
differences in F4, predict whether the demo can show it, and which case of the
edge-case dataset (G1) would. Then get the old module from history, before T1
deleted it:

```bash
git show 84d285d^:src/ridequeues/spark_etl.py > $LAB/old_spark_etl.py
```

Save as `lab_f_old_vs_new.py`:

```python
"""Part F, exercise c: the removed transform_wait_times beside silver, column by column.

Usage: python lab_f_old_vs_new.py OLD_SPARK_ETL_PY DATA_DIR [--build-edge-cases]

With --build-edge-cases, DATA_DIR must be an empty folder: the script writes the
edge-case raw dataset there, builds its dbt warehouse, then bronze and silver.
"""

import importlib.util
import sys
from pathlib import Path

from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.sources import SOURCES
from ridequeues.lakehouse.spark import get_spark

old_path, data_dir = Path(sys.argv[1]), Path(sys.argv[2])
if "--build-edge-cases" in sys.argv:
    sys.path.insert(0, "tests")  # run from the worktree root
    from lakehouse_fixtures import build_edge_case_dataset

    from ridequeues.lakehouse.bronze import run_bronze
    from ridequeues.lakehouse.silver import run_silver

    settings = build_edge_case_dataset(data_dir)  # raw files and the dbt warehouse
    spark = get_spark(settings)
    run_bronze(settings, spark)
    run_silver(settings, spark)
else:
    settings = Settings(data_dir=data_dir)
    spark = get_spark(settings)

spec = importlib.util.spec_from_file_location("old_spark_etl", old_path)
old = importlib.util.module_from_spec(spec)
spec.loader.exec_module(old)

lake = settings.lakehouse_dir.absolute().as_posix()
raw_rows = spark.read.format("delta").load(f"{lake}/bronze/wait_times")
raw_rows = raw_rows.select(*SOURCES["wait_times"].schema.names)
before = old.transform_wait_times(raw_rows, stale_after_minutes=settings.stale_after_minutes)
after = spark.read.format("delta").load(f"{lake}/silver/wait_readings")
print(f"readings: old {before.count()}, silver {after.count()}")

key = ["ride_id", "source_timestamp_missing", "source_identity_at"]
both = before.alias("o").join(after.alias("n"), key, "full_outer")
o, n = F.col("o.observed_at_utc"), F.col("n.observed_at")
on_both_sides = o.isNotNull() & n.isNotNull()
CHECKS = {
    "only in the old output": n.isNull(),
    "only in silver": o.isNull(),
    "first receipt (observed_at)": on_both_sides & (o != n),
    "poll_count": F.col("o.poll_count") != F.col("n.poll_count"),
    "is_stale": F.col("o.is_stale") != F.col("n.is_stale"),
    "conflict (old has_source_conflict, silver source_conflict)": F.col("o.has_source_conflict")
    != F.col("n.source_conflict"),
    "ride_name": on_both_sides & ~F.col("o.ride_name").eqNullSafe(F.col("n.ride_name")),
    "is_outlier (old is_wait_outlier)": F.col("o.is_wait_outlier") != F.col("n.is_outlier"),
}
for title, differs in CHECKS.items():
    rows = both.where(differs).orderBy(*key)
    examples = [f"ride {row.ride_id}" for row in rows.select("ride_id").limit(3).collect()]
    print(f"{title}: {rows.count()} {', '.join(examples)}")
```

First on the demo, then on the edge-case dataset in an empty temporary folder
(it builds its dbt warehouse first, about a minute in all):

```bash
$PY $LAB/lab_f_old_vs_new.py $LAB/old_spark_etl.py data/demo
EDGE=$(mktemp -d)
$PY $LAB/lab_f_old_vs_new.py $LAB/old_spark_etl.py "$EDGE" --build-edge-cases
```

```text
readings: old 871380, silver 871380
only in the old output: 0 
only in silver: 0 
first receipt (observed_at): 0 
poll_count: 0 
is_stale: 0 
conflict (old has_source_conflict, silver source_conflict): 0 
ride_name: 0 
is_outlier (old is_wait_outlier): 0 
readings: old 45, silver 41
only in the old output: 4 ride 701, ride 722, ride 731
only in silver: 0 
first receipt (observed_at): 0 
poll_count: 5 ride 701, ride 702, ride 721
is_stale: 1 ride 714
conflict (old has_source_conflict, silver source_conflict): 2 ride 721, ride 9001
ride_name: 1 ride 721
is_outlier (old is_wait_outlier): 0 
```

On 871,380 demo readings the old code agrees with silver in every column it
shares: the demo cannot tell them apart. That is spec decision D9 in one line
of output, and the reason the edge-case dataset is the gate. To read the second
result, open `tests/lakehouse_fixtures.py` (rides 701, 702 and 721 to 742 are
park 601's, 9001 is in parks 601 and 602) and query the folder's silver tables
(`$EDGE/lakehouse/silver`, as in exercise b).

<details>
<summary>Answers: which difference each line shows</summary>

- **Only in the old output (4).** Completeness: ride 701's reading at 11:20
  comes from poll c080, which has no log row, and rides 731 and 732 from c065,
  which logged three listings but received two rides. Per-poll de-duplication:
  ride 722 was listed twice in c060, once without a source time; dbt keeps the
  listing with a time, while the old code turns the other into a reading of its
  own.
- **`poll_count` (5).** Completeness again for rides 701 and 702 at 10:45: the
  incomplete poll c075 also received them. Per-poll de-duplication for rides
  741 and 742 (poll c070's file landed twice) and ride 721 (listed twice in
  c060).
- **`is_stale` (1).** Ride 714's source is 5:01 ahead: stale for dbt
  (`age < -5`), not for the old code.
- **Conflict (2).** Ride 9001 is in two parks: dbt reports a `park_collision`,
  not a conflict, and the old code folds one into the other. Ride 721's two
  listings in one poll (waits 5 and 6) look like a conflict to code that does
  not de-duplicate each poll first.
- **`ride_name` (1).** Ride 721's second listing has no name. The old code sorts
  by `ride_name` with Spark's default, NULLs first, so it keeps the nameless
  row; dbt sorts NULLs last (rule 1). Not in F4's list: the old code also
  lacked rule 1.
- **Never shown.** Scrubbed names: no dataset here has a name with extra spaces.
  Hard-coded limits: 600 is also `max_wait_minutes` in `dbt_project.yml` today,
  so ride 717 (601 minutes) is an outlier for both; change the variable and they
  part.

</details>

---

## Part F2: Ride history

Part F2 continues Part F with part 3b's sixth silver table, `ride_versions`, and
the `ride_key` column it gives `wait_readings`.
Its sections are numbered F2.1 to F2.6; section F2 of Part F, on window
functions, is the background for all of them.

### F2.1. What a ride version is

A park renames a ride, moves it to another land, or closes it for a month and
reopens it. dbt's `dim_ride` keeps each such stretch as a row of its own, with
the period it was true (`valid_from` to `valid_to`, NULL while it lasts),
instead of overwriting the ride's one row. Warehouses call this a **type 2
slowly changing dimension (SCD2)**: "slowly changing" because a ride's details
change now and then, "type 2" because the history is kept as new rows (type 1
would overwrite them). A reading then joins the version that was true when it
was received, so a reading from before a rename keeps the old name.

`dim_ride` mixes two things: the **history**, worked out from the polls, and
**curation**: display names, a ride type, and whether a ride counts in
comparisons, from the `ride_overrides` seed and the owner's ride edits. Silver's
`ride_versions` is the history alone (decision E6). Curation is a business rule
and stays in dbt; module 4's `dim_ride` becomes `ride_versions` joined to it.

| `ride_versions` | dbt's `dim_ride` | Meaning |
| --- | --- | --- |
| `park_id`, `ride_id` | the same | The ride |
| `ride_name`, `land_name` | `source_ride_name`, `source_land_name` | As the source published them; dbt's own `ride_name` and `land_name` are curated |
| `land_id`, `is_demo` | the same | |
| `valid_from`, `valid_to` | the same | The stretch `[valid_from, valid_to)`; `valid_to` is NULL while it lasts |
| `is_retired` | the same | A stretch in which the ride was missing |
| `is_current` | the same | `valid_to IS NULL` |
| `ride_key` | the same | The row's key, which `wait_readings` carries |

Only in dbt: the curated `ride_name` and `land_name`, `ride_type`,
`classification_source`, `include_in_comparison` and `suggested_ride_type` (a
guess from the ride's name).

### F2.2. Gaps and islands

Finding the versions is a classic SQL puzzle called **gaps and islands**: in an
ordered run of rows, find the stretches that belong together (the islands) and
the breaks between them (the gaps). The usual answer has three steps, and
`dim_ride.sql` applies them to each ride's appearances in its park's complete
polls, in `poll_sequence` order (the number `complete_polls` gives each complete
poll of a park, F1):

1. **Mark the starts.** `lag` reads the previous row's values. A row starts an
   island when there is no previous row, when its poll is not the previous
   one's number plus one (the ride was missing from a complete poll in between:
   a gap), or when its name, land name or land id differs.
2. **Number the islands.** A running `sum` of the marks (1 at a start, else 0)
   gives each row its island's number: the sum grows by one at each start and
   holds until the next. A window with an `orderBy` sums from the first row to
   the current one (F2), which is the running total needed here.
3. **Group by the number.** Each island becomes a version; its `valid_from` is
   the earliest `observed_at` of its rows.

`build_ride_versions` in [silver.py](../src/ridequeues/lakehouse/silver.py)
writes steps 1 and 2 like this (`land_name` and `land_id` are the coalesced
values of F2.3):

```python
starts = (
    F.col("_previous_sequence").isNull()
    | (F.col("poll_sequence") != F.col("_previous_sequence") + 1)
    | (F.col("ride_name") != F.col("_previous_name"))
    | (land_name != F.col("_previous_land_name"))
    | (land_id != F.col("_previous_land_id"))
)
labeled = previous.withColumn("_version", F.sum(F.when(starts, 1).otherwise(0)).over(by_poll))
```

Exercise a takes two hand-made rides through the three steps.

### F2.3. Three-valued logic: a missing name starts nothing

SQL's comparisons have three answers: true, false and **NULL** (unknown).
`'Wheel' <> NULL` is not true but NULL, because SQL cannot know whether an
unknown name differs. `CASE WHEN <NULL> THEN 1 ELSE 0 END` takes the `ELSE`, and
so does PySpark's `F.when(...).otherwise(0)`. So in dbt's rule a poll that lists
a ride without a name never starts a version, and nor does the next poll, when
the name comes back. A **null-safe** comparison (SQL's `IS DISTINCT FROM`,
PySpark's `eqNullSafe`) treats NULL as a value of its own and would start a
version at both polls: arguably a cleaner history, but not dbt's, and silver
must equal dbt. The review's probe found that switching to a null-safe
comparison changes two rows on each side of the edge-case fixture. The lands are
compared as `coalesce(land_name, '')` and `coalesce(land_id, -1)`, so there a
missing value is a value; only the name keeps the three-valued rule.

Step 3 then groups by the **raw** name, land name, land id and `is_demo`, not by
the coalesced values (rule b). A nameless poll inside an island started nothing,
yet forms a group of its own, and so does a land that flips between NULL and
`''`: one island becomes two rows whose stretches overlap. A reading in that
time falls into both (F2.5). This is dbt's behaviour, reproduced exactly;
whether dbt should change is a question for module 4.

### F2.4. Where a version ends, and the retired rows

A version's `valid_to` is the poll log's time of its park's complete poll after
the version's last one: the first moment the ride was seen changed (rule c). It
is the poll log's time (`complete_polls.observed_at`), not a reading's; when
that poll has none, the version stays current.

When the ride did not appear in that next poll, it was missing for a while, and
dbt marks the stretch with a **retired row** (rule d): from the version's
`valid_to` to the start of the ride's next version, or open-ended when it never
came back. A retired row exists only when `valid_to` is set and comes before the
next version's start, and it keeps the ended version's name, land and
`is_demo`. `is_current` is `valid_to IS NULL` for every row (rule e), so a ride
that is gone for good has a current retired row.

The next version's start comes from `lead(valid_from)` ordered by `valid_from`
alone. When two versions start at one instant, which comes first is arbitrary
in dbt: one more of the orderings dbt leaves open (3a's D11). The test fixture
keeps renames away from equal-time polls. In 3b silver's choice was arbitrary
too; since 3c-A silver orders such versions by their number, then their raw
values (F3.8), and module 4 is proposed the same tie-breaker for dbt.

A row's key is `md5(park_id:ride_id:valid_from:is_retired)`, with `valid_from`
written as DuckDB writes a timestamp (F3's rule 3) and `is_retired` as `true` or
`false` (rule f). Overlapping rows can share their start, so `ride_key` is never
assumed unique, and `lakehouse check` never reports it as a duplicate key.

### F2.5. `ride_key` on `wait_readings`

`wait_readings` now carries `ride_key` second, as `fact_wait_observation` does,
from exactly dbt's join (decision E7): the version of the ride, in the park of
the reading's first receipt, whose `[valid_from, valid_to)` holds that receipt's
`observed_at`, retired rows aside, as a plain left join:

```python
holds = (
    (F.col("_version_park_id") == F.col("park_id"))
    & (F.col("_version_ride_id") == F.col("ride_id"))
    & (F.col("observed_at") >= F.col("_valid_from"))
    & (F.col("_valid_to").isNull() | (F.col("observed_at") < F.col("_valid_to")))
)
```

The `<` at `valid_to` matters: a reading received exactly when a version ends
belongs to the next version (with `<=` the edge-case comparison fails, plan T5).
Where versions overlap, the left join returns the reading once for each, on both
sides alike, so the comparison still matches (it compares multisets, G2), and
`lakehouse check` reports the repeated `observation_key` as `duplicate_keys`, as
dbt's own `unique` test would fail. A reading that no version holds keeps a NULL
`ride_key`.

### F2.6. Exercises

These need 3b's code and a demo lakehouse built with it, in the 3b worktree
(`/d/Repos/RideQueues/.worktrees/module-3b-lakehouse`). Part J's exercise a
builds one (or run `$PY -m ridequeues.cli --data-dir data/demo lakehouse run`).

**a) Gaps and islands by hand.** Ride 10 is missing from poll 3 and renamed at
poll 6. Ride 20 has no name in poll 2 and disappears after poll 3. Predict each
ride's rows before you run it. Save as `lab_f2_islands.py`:

```python
"""Part F2, exercise a: gaps and islands on two hand-made rides, as dbt's dim_ride finds them."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.silver import build_ride_versions
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo")))
# In UTC: PySpark reads a datetime without a zone in this PC's own time zone.
START = datetime(2026, 9, 9, 10, 0, tzinfo=UTC)


def at(poll: int) -> datetime:
    """Poll 1 at 10:00, then one every five minutes."""
    return START + timedelta(minutes=5 * (poll - 1))


# Six complete polls of park 1; observed_at is the poll log's time.
complete_polls = spark.createDataFrame(
    [(f"c{poll}", 1, at(poll), poll) for poll in range(1, 7)],
    "cycle_id string, park_id int, observed_at timestamp, poll_sequence int",
)
# What each poll listed. Ride 10 is missing from poll 3 and renamed at poll 6.
# Ride 20 has no name in poll 2 and is gone after poll 3.
LISTED = {
    10: {1: "Coaster", 2: "Coaster", 4: "Coaster", 5: "Coaster", 6: "Coaster II"},
    20: {1: "Wheel", 2: None, 3: "Wheel"},
}
wait_polls = spark.createDataFrame(
    [
        (f"c{poll}", 1, ride, name, 7, "Land", False, at(poll))
        for ride, polls in LISTED.items()
        for poll, name in polls.items()
    ],
    "cycle_id string, park_id int, ride_id int, ride_name string, land_id int, "
    "land_name string, is_demo boolean, observed_at timestamp",
)

# The islands, step by step: a poll starts a version when it is not the park's next
# complete poll, or when the name differs. `!=` is SQL's <>, NULL when a side is NULL;
# eqNullSafe is SQL's IS NOT DISTINCT FROM, which never gives NULL.
by_poll = Window.partitionBy("park_id", "ride_id").orderBy("poll_sequence")
appearances = wait_polls.join(
    complete_polls.select("cycle_id", "park_id", "poll_sequence"), ["cycle_id", "park_id"]
)
previous_sequence = F.lag("poll_sequence").over(by_poll)
previous_name = F.lag("ride_name").over(by_poll)
gap = previous_sequence.isNull() | (F.col("poll_sequence") != previous_sequence + 1)
starts = F.when(gap | (F.col("ride_name") != previous_name), 1).otherwise(0)
starts_null_safe = F.when(gap | ~F.col("ride_name").eqNullSafe(previous_name), 1).otherwise(0)
appearances.select(
    "ride_id",
    "poll_sequence",
    "ride_name",
    starts.alias("starts"),
    F.sum(starts).over(by_poll).alias("version"),
    starts_null_safe.alias("null_safe_starts"),
).orderBy("ride_id", "poll_sequence").show()

history = build_ride_versions(wait_polls, complete_polls)
history.select(
    "ride_id",
    "ride_name",
    F.date_format("valid_from", "HH:mm").alias("valid_from"),
    F.date_format("valid_to", "HH:mm").alias("valid_to"),
    "is_retired",
    "is_current",
    F.substring("ride_key", 1, 8).alias("ride_key"),
).orderBy("ride_id", "valid_from", "is_retired").show()
```

```bash
$PY $LAB/lab_f2_islands.py
```

```text
+-------+-------------+----------+------+-------+----------------+
|ride_id|poll_sequence| ride_name|starts|version|null_safe_starts|
+-------+-------------+----------+------+-------+----------------+
|     10|            1|   Coaster|     1|      1|               1|
|     10|            2|   Coaster|     0|      1|               0|
|     10|            4|   Coaster|     1|      2|               1|
|     10|            5|   Coaster|     0|      2|               0|
|     10|            6|Coaster II|     1|      3|               1|
|     20|            1|     Wheel|     1|      1|               1|
|     20|            2|      NULL|     0|      1|               1|
|     20|            3|     Wheel|     0|      1|               1|
+-------+-------------+----------+------+-------+----------------+

+-------+----------+----------+--------+----------+----------+--------+
|ride_id| ride_name|valid_from|valid_to|is_retired|is_current|ride_key|
+-------+----------+----------+--------+----------+----------+--------+
|     10|   Coaster|     10:00|   10:10|     false|     false|8aa1b818|
|     10|   Coaster|     10:10|   10:15|      true|     false|8324ba95|
|     10|   Coaster|     10:15|   10:25|     false|     false|fa135a05|
|     10|Coaster II|     10:25|    NULL|     false|      true|8296d097|
|     20|     Wheel|     10:00|   10:15|     false|     false|78794a7a|
|     20|      NULL|     10:05|   10:10|     false|     false|1f03bba8|
|     20|      NULL|     10:10|    NULL|      true|      true|5b1ae4c1|
+-------+----------+----------+--------+----------+----------+--------+
```

Questions: why does ride 20's poll 2 start nothing, and what would a null-safe
comparison do instead (`null_safe_starts`)? Which row says that ride 20 is
gone, and why does it begin at 10:10, when poll 3 still listed the ride? Why
does ride 10 have a retired row after its first version but none after its
second? Then write down the rows a null-safe comparison would give ride 20.

<details>
<summary>Ride 20 with a null-safe comparison</summary>

Polls 2 and 3 would each start a version, so the three polls make three
versions in a row, none overlapping: `Wheel` from 10:00 to 10:05, a nameless
version from 10:05 to 10:10, `Wheel` from 10:10 to 10:15, and a current retired
row from 10:15, when poll 4 no longer listed it. dbt's rule instead keeps polls
1 to 3 as one island, which the raw-name grouping splits into `Wheel` (polls 1
and 3: 10:00 to 10:15) and a nameless row inside it (10:05 to 10:10). The
nameless row's end comes before the next start (there is none), so it gets the
retired row, from 10:10.

</details>

**b) The demo's ride history, against dbt.** This reads silver with DuckDB and
attaches the demo's published warehouse the way the live check does (K2). Save
as `lab_f2_demo.py`:

```python
"""Part F2, exercise b: the demo's ride history in silver, beside dbt's dim_ride."""

from pathlib import Path

from ridequeues.config import Settings
from ridequeues.lakehouse import duckdb_delta
from ridequeues.lakehouse.livecheck import pin_version

table = Path("data/demo/lakehouse/silver/ride_versions").absolute().as_posix()
SILVER = f"delta_scan('{table}')"
SUMMARY = """
    SELECT count(*), count(DISTINCT (park_id, ride_id)),
      count(*) FILTER (WHERE is_retired), count(*) FILTER (WHERE is_current)
    FROM {}
"""
# dim_ride's history columns, under silver's names. Its curation columns stay in dbt.
HISTORY = """
    SELECT park_id, ride_id, {name} AS ride_name, land_id, {land} AS land_name, is_demo,
      valid_from, valid_to, is_retired, is_current, ride_key
    FROM {source}
"""
silver = HISTORY.format(name="ride_name", land="land_name", source=SILVER)
dbt = HISTORY.format(name="source_ride_name", land="source_land_name", source="dim_ride")
# Three of the rides with more than one row, with dbt's curated columns beside silver's.
SEVERAL = f"""
    SELECT s.park_id, s.ride_id, s.ride_name, strftime(s.valid_from, '%m-%d %H:%M'),
      coalesce(strftime(s.valid_to, '%m-%d %H:%M'), 'NULL'), d.ride_name, d.ride_type
    FROM {SILVER} s JOIN dim_ride d USING (ride_key)
    WHERE s.park_id IN (1, 160, 275) AND (s.park_id, s.ride_id) IN (
      SELECT (park_id, ride_id) FROM {SILVER} GROUP BY ALL HAVING count(*) > 1
    )
    ORDER BY s.park_id, s.ride_id, s.valid_from
"""

# pin_version is the live check's first step: read current.json once and attach
# the version it names, read-only, with dbt's names in use.
with pin_version(Settings(data_dir=Path("data/demo"))) as pinned:
    db = pinned.db
    duckdb_delta.load(db)
    print("Published version", pinned.version)
    for side, source in (("silver ride_versions", SILVER), ("dbt dim_ride", "dim_ride")):
        rows, rides, retired, current = db.sql(SUMMARY.format(source)).fetchone()
        print(f"{side:20}  {rows} rows for {rides} rides: {retired} retired, {current} current")
    for first, second, label in ((silver, dbt, "only in silver"), (dbt, silver, "only in dbt")):
        count = db.sql(f"SELECT count(*) FROM ({first} EXCEPT ALL {second})").fetchone()[0]
        print(f"Rows {label}: {count}")
    print("Three rides with two rows: park, ride, silver's name, from, to; dbt's name and type")
    for park, ride, name, start, end, curated, kind in db.sql(SEVERAL).fetchall():
        print(f"  {park:>3} {ride:>5}  {name:<34} {start} to {end:<11}  {curated} ({kind})")
```

```bash
$PY $LAB/lab_f2_demo.py
```

```text
Published version 20261023T032021_bb40c533
silver ride_versions  319 rows for 311 rides: 0 retired, 311 current
dbt dim_ride          319 rows for 311 rides: 0 retired, 311 current
Rows only in silver: 0
Rows only in dbt: 0
Three rides with two rows: park, ride, silver's name, from, to; dbt's name and type
    1 15076  Big Fun Showtime (demo former name) 09-26 06:00 to 10-10 06:00  Big Fun Showtime (demo former name) (Unclassified)
    1 15076  Big Fun Showtime                   10-10 06:00 to NULL         Big Fun Showtime (Unclassified)
  160 14114  Danse Macabre (demo former name)   09-26 05:00 to 10-10 05:00  Danse Macabre (demo former name) (Dark ride)
  160 14114  Danse Macabre                      10-10 05:00 to NULL         Danse Macabre (Dark ride)
  275  8029  20,000 Leagues Under the Sea (demo former name) 09-25 22:00 to 10-09 22:00  20,000 Leagues Under the Sea (demo former name) (Unclassified)
  275  8029  20,000 Leagues Under the Sea       10-09 22:00 to NULL         20,000 Leagues Under the Sea (Unclassified)
```

The demo renames the first ride of each park halfway through: its name carries
`(demo former name)` until the first poll of the park's fifteenth local day,
which is why the UTC hours differ by park. No ride ever misses a complete poll,
so the history has no retired rows: 311 rides make 319 rows, and every row is on
both sides. Questions: the demo has failed polls too (44,864 polls, of which
44,822 are complete); why does none of them end a version? Which printed columns
come from curation, and where does `Danse Macabre`'s `Dark ride` come from? The
live check compares `ride_versions` per UTC day of `valid_from`; how many such
days does this history have (K9 b shows the answer)?

---

## Part F3: Incremental silver

Part F3 is part 3c-A: silver kept current by an **incremental refresh**, which
recomputes only the rows bronze's new rows can change and still ends with
exactly the tables a full refresh would build.
Its sections are numbered F3.1 to F3.11; section
F3 of Part F, on where DuckDB and Spark disagree, is another thing. The code is
in [refresh.py](../src/ridequeues/lakehouse/refresh.py) and
[silver_state.py](../src/ridequeues/lakehouse/silver_state.py), and it runs the
builders of [silver.py](../src/ridequeues/lakehouse/silver.py) on fewer rows.

### F3.1. Why incremental, and the one rule

A full refresh (F1) rebuilds silver from all of bronze: under a minute for the
demo's 1.7 million wait rows, but the live history holds about 50 million and
grows by 1.2 to 1.6 million a day, so its time grows with history. The live
service builds its dbt warehouse every five minutes, and module 4 will point
dbt's history marts at silver, so silver must stay current. The spec aims at a
refresh every **hour** that takes under 10 minutes on the live PC at the 95th
percentile (95 runs in 100 finish within it; decision C1). The live ride board,
which needs five-minute freshness, keeps a path of its own in module 4.

In dbt terms this is `materialized='incremental'`: on each run,
`is_incremental()` filters the new rows, and a `unique_key` says which old rows
they replace. In dbt you write that filter and trust it. Silver's refresh has
one rule instead: **it must end with exactly the rows a full refresh would
build**, in all six tables, row for row. Two things make that hard:

- A new row can change old rows. A late poll renumbers every later poll of its
  park (`poll_sequence`, F1), a ride's next appearance can end or extend one of
  its versions (F2.4), and a corrected time zone moves every local time of a
  park.
- A run can stop between any two steps: part 3b's guards stop a child at a unit
  boundary, and a new child carries on (J5). The refresh must still end right.

The warehouse's own incremental models show what slips through otherwise: the
drift the live check finds (K7) is stored `ride_key` values that the published
`dim_ride` no longer gives.

### F3.2. What is rebuilt, and what is merged

| Silver table | Each incremental refresh | Partitioned by |
| --- | --- | --- |
| `parks` | rebuilt (8 rows on the demo) | none |
| `poll_log` | the dirty polls' rows replaced | `observed_date_utc`, the UTC day of `observed_at` |
| `wait_polls` | the dirty polls' rows replaced | `observed_date_utc` |
| `complete_polls` | the dirty polls tested again, then every park's polls numbered again; the table rewritten | none |
| `ride_versions` | rebuilt from the new `wait_polls` and `complete_polls` | none |
| `wait_readings` | the dirty readings' rows replaced | `first_receipt_date_utc`, the UTC day of the reading's first receipt |

A *dirty* poll or reading is one whose silver rows must be recomputed (F3.3 and
F3.4). `complete_polls` and `ride_versions` are rewritten whole because one poll
can move numbers and versions anywhere in its park's history; both are small
(one row per complete poll, and 319 rows on the demo). Building `ride_versions`
reads every complete poll's `wait_polls` rows, though: the review measured
about 350,000 rows a second at `local[1]` on synthetic polls, which puts the
live history's 50 million at 1.2 to 1.5 minutes at `local[2]`, growing by
about 4 seconds a day, and the pilot times it on real data (F3.10).

A **partitioned** Delta table keeps its files in one folder per value of a
column, such as `wait_polls/observed_date_utc=2026-10-23/`, and its
transaction log records each file's value (C1). A query or a `MERGE` that names
the values it needs (a **partition predicate**) reads only those folders: that
is **partition pruning**. Silver before 3c-A was not partitioned, and its rows
sat in whatever order the last shuffle left them (A1), so a change to the newest
day matched rows in every file and rewrote all of them (exercise b: 8 files of
8). The first full refresh with 3c-A's code writes the new layout. The partition
columns are new columns, which the dbt comparisons ignore (G2).

### F3.3. Dirty polls

A poll (one collection cycle of one park) is **dirty** when

- bronze has new `wait_times` or `collection_log` rows of it, or
- its park is a **time-zone park**: its effective time zone,
  `coalesce(timezone, 'UTC')`, differs between the `parks` silver holds and the
  `parks` bronze would build now.

Bronze only appends, so a dirty poll's silver rows are recomputed from **all**
of its bronze rows, old and new, by the builders a full refresh uses, and come
out as a full refresh would build them. Recomputing a poll that did not really
change costs time, never correctness.

The two zones are compared null-safely, with SQL's `IS DISTINCT FROM`, which
treats NULL as a value (F2.3): a park whose zone goes from `'UTC'` to NULL
(UTC either way) has not changed, and a park that is new to `parks`, or gone
from it, is compared with UTC. Silver localizes a poll's times in its park's
zone (F3's rule 4), so after a correction every local time of the park changes,
on every day: a time-zone park makes every poll of its history dirty
(exercise d).

### F3.4. Dirty readings, and the proof

A row of `wait_readings` is one *reading* (F1), keyed by `(ride_id,
source_timestamp_missing, source_identity_at)` and built from its *receipts*:
the complete polls whose `wait_polls` rows carry it. Its first receipt gives
its park, ride and time `t`, and its `ride_key` comes from the ride versions of
that park and ride whose `[valid_from, valid_to)` holds `t`, one row for each
(F2.5).

The refresh recomputes the **dirty readings**, `D = A ∪ B`:

- **A**: every reading that a bronze `wait_times` row of a dirty poll carries.
- **B**: every old reading whose first receipt lies in a stretch of time where
  its ride's versions changed. Take the non-retired `ride_versions` rows as
  `(park_id, ride_id, ride_key, valid_from, valid_to)`, old and new; the spec
  calls them NR. **Changed** is the rows one side has and the other lacks,
  `(NR_old EXCEPT ALL NR_new) UNION ALL (NR_new EXCEPT ALL NR_old)`, where
  `EXCEPT ALL` subtracts multisets: a row held twice on one side and once on the
  other is left over once. B holds each old reading whose first receipt is in
  the park, the ride and the `[valid_from, valid_to)` of a row of Changed.

**Why that is exact.** Take a reading outside A. No dirty poll carries it, and
only dirty polls' rows change, so its receipts, its first receipt `(p, r, t)`
and every column but `ride_key` are as they were. Its `ride_key` rows are one
per version of `(p, r)` that holds `t`, and that multiset can change only if a
version holding `t` appeared or went: a row of Changed whose stretch holds `t`.
That reading is in B. A new reading is always in A, because its first receipt is
a new row. So no reading outside D can change, and D is what the refresh
recomputes and merges. Proving the rule, rather than trusting a filter, is what
lets the gate (F3.10) be an exact comparison.

**The refinement.** When one version `(park_id, ride_id, ride_key,
valid_from)` has exactly one row on each side, only its end moved, and it holds
the same readings up to the earlier of its two ends. So only `[earlier end,
later end)` is marked, NULL (a version still open) counting as infinity. The
common case is a ride's current version that gains an end when the ride goes
missing, or loses it when the ride is back; without the refinement every
reading of that version would be dirty.

`changed_intervals` in [refresh.py](../src/ridequeues/lakehouse/refresh.py)
builds Changed with Spark's `exceptAll`, SQL's `EXCEPT ALL`:

```python
old, new = intervals(old_versions), intervals(new_versions)
changed = (
    old.exceptAll(new)
    .withColumn("_old", F.lit(True))
    .unionByName(new.exceptAll(old).withColumn("_old", F.lit(False)))
)
```

**Why not dbt's rule.** The spec's first draft took the warehouse's idea: a new
row older than the park's newest poll ("late data") marks the park's whole
history dirty. The review ran dbt's own SQL in DuckDB and found that rule too
wide and too narrow at once (finding 1). It rescans a park's history whenever it
fires, and it misses changes where nothing is late: with NULL names, a land
flipping between NULL and `''`, or two polls at one instant, an ordinary new
poll can end an overlap that holds an old reading (F2.3), and the reading gains
a row. Over 900 random changes in each mode it missed 2 changes with land flips
and 23 with equal-time polls; the rule above missed none and marked the fewest
readings. Exercise a works through the review's own example.

### F3.5. Finding new bronze rows

`_state/silver.json` records, for each bronze table silver reads, the version
the last refresh read (F3.9). Every Delta commit makes a version (C2), so the
new rows are those of the commits after it. A table still at that version has
none and is not read at all. Otherwise a **Delta stream** reads them:
Structured Streaming (D2) can take a Delta table as its *source*, whose input
is the table's commits, as bronze's input was a folder of files.

```python
stream = (
    spark.readStream.format("delta")
    .option("startingVersion", after + 1)
    .load(_absolute(str(lakehouse.bronze(table))))
)
query = (
    stream.writeStream.foreachBatch(collect)
    .option("checkpointLocation", _absolute(str(checkpoint)))
    .queryName(f"silver_new_{table}")
    .trigger(availableNow=True)
    .start()
)
```

`foreachBatch` hands each micro-batch to a Python function, `collect`, which
keeps each poll's `cycle_id` and `park_id`, the raw day folder its rows sit in
(bronze's `_source_day`) and their earliest `observed_at`. Each detail avoids a
trap that the review's probes found on Delta 4.4.1 (finding 3):

| Choice | Why |
| --- | --- |
| `startingVersion` is the recorded version plus 1 | It is **inclusive**: from the recorded version, the stream would read that commit again |
| No stream at all when the latest version is the recorded one | A stream from a version that does not exist yet fails (`DELTA_VERSION_NOT_FOUND`) |
| Never `startingVersion = latest` | It skips every commit made before the stream starts, so a run that found nothing would make the next one miss a commit |
| A new checkpoint for each run, `_ckpt/s/<table>/<run_id>`, removed before and after the stream | A checkpoint that has recorded progress (D3) ignores `startingVersion` |
| `trigger(availableNow=True)` | Read every commit there is, then stop (D2) |
| Nothing special for `OPTIMIZE` | Its commits say `dataChange=false` (the same rows in new files, C3), and a stream skips them |
| The table's Delta **table id** is recorded beside its version | A table that `reset` deleted and created again starts again at version 0, and a stream on it fails (`DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE`) |
| An unread commit older than 6 days forces a full refresh | `VACUUM` deletes a removed file 7 days on (C4), and a stream that reaches a commit whose files are gone fails |

A poll's raw files share one day folder, because the collector names both of
them by the poll's time, so every later read of a dirty poll's bronze rows names
its `_source_day`, and Delta reads that day's files only.

### F3.6. The plan, time travel, and a stop part way

A refresh writes its tables a step at a time, and a guard can stop it after any
step (J7). The review found what that breaks (finding 2): once `parks` is
rebuilt, a diff of the old and the new `parks` finds no time-zone change, and
once `ride_versions` is rebuilt, Changed is empty. A child that carried on by
looking again would skip a time-zone park's polls for good, silently.

So a refresh decides everything **before its first silver write**, and writes
it down in one step (a file renamed over the old one, as run records are, H3):
`_state/silver_plan.json`, the run's **plan**. It holds

- the bronze versions the run reads. Every step reads bronze at them by **time
  travel** (`versionAsOf`, C2), so a commit bronze makes meanwhile waits for the
  next refresh;
- the dirty polls, each with its `_source_day`;
- the time-zone parks;
- each silver table's version as the run starts. Every "old" side (old `parks`,
  old `ride_versions` for Changed, old `complete_polls` and `wait_readings`) is
  read by time travel to that version, whatever the run has written since.

A step reads only bronze at the plan's versions, old sides at the plan's
versions, and tables this run has written, so it gives the same result when it
runs again. A refresh that finds a plan takes it up as it is (`"resumed": true`
in the run record) while the plan still holds: silver's state is still the one
the plan started from, the fingerprint (F3.9) is the same, bronze's tables are
the same tables at the plan's versions or later, all six silver tables exist,
and the plan is under 6 days old (`VACUUM` again). Otherwise it is set aside and
the state decides; a table the stopped run had already rewritten then makes it
a full refresh, which is always correct. The last step, `release`, records the
state, publishes the release (F3.9) and removes the plan. A full refresh and
`lakehouse reset` remove a stored plan too.

**The plan keeps its own progress.** After each step the stored plan is written
again with that step added to its `done` list, and whoever takes the plan up
skips exactly the steps it lists. The 3c-A review found why it must be the
plan's own list (finding 1): an isolated run's journal (J5) also lists finished
steps, by name only, and in one run a child can follow two plans, an earlier
run's and then its own. Skipping by the journal, a child once skipped every step
of a fresh plan but the release, which then recorded rows silver never got. A
step stopped after its commit and before the plan records it simply runs again.

**An earlier run's plan, then this run's bronze.** A refresh that finds a plan
another run left (a guard stopped it) finishes that plan first, inside its own
`plan` unit, with the guards still asked between that plan's steps, then plans
again for the bronze it has just landed (review finding 3), as the pilot does
(F3.10). Without that, the new bronze would wait for the next refresh, an hour
later. The run record then lists two decisions, and the earlier plan's steps
under `counts.refresh.earlier`.

The plan is one line of JSON, each poll a four-item list: on the demo about 72
bytes a poll (exercise d stored 5,545 polls in 400 KB), about 100 with live
cycle ids, which are UUIDs. A time-zone correction of a park with a year of
polls, about 105,000, would make a plan of about 10 MB.

### F3.7. A delete-then-insert MERGE

Delta's `MERGE` (SQL's `MERGE INTO`) joins a **source** to the table, the
**target**, on a condition, and says in one commit what to do with target rows
that match (`WHEN MATCHED THEN UPDATE` or `DELETE`) and with source rows that
match nothing (`WHEN NOT MATCHED THEN INSERT`). The usual upsert updates each
matched row, and it fails here: `wait_readings` keeps dbt's fan-out (F2.5), so
one reading can have several rows, and how many can change (exercise a: one row,
then two). A target row matched by two source rows fails the whole `MERGE`
(`DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE`), and no update can
turn two rows into one (review finding 4, exercise b).

So every merge of the refresh deletes, then inserts, as dbt's `delete+insert`
incremental strategy does, but in one `MERGE` commit instead of a `DELETE` and
an `INSERT` (`_Work._merge`, decision C5). The source is one *delete* row per
dirty key, beside the recomputed rows tagged *insert*:

```python
same_key = " AND ".join(f"t.{column} <=> s.{column}" for column in key)
days_sql = _days_sql(f"t.{PARTITIONS[table]}", days)
(
    target.alias("t")
    .merge(source.alias("s"), f"s.{OPERATION} = 'delete' AND {same_key} AND {days_sql}")
    .whenMatchedDelete()
    .whenNotMatchedInsert(
        condition=f"s.{OPERATION} = 'insert'",
        values={column: f"s.{column}" for column in columns},
    )
    .execute()
)
```

Only a delete row can match, and it matches every target row of its key, which
is deleted; the insert rows match nothing, so they are inserted. A key can so go
from one row to two, from two to one, or to none. `<=>` is Spark's null-safe
equality (SQL's `IS NOT DISTINCT FROM`), because a NULL key is one group in a
window too.

`days_sql` is the **literal partition predicate**, such as
`t.observed_date_utc IN (DATE'2026-10-23')`: Delta reads only those days'
files, and rewrites only the files that hold a matched row. The days must hold
every old and new row of every dirty key:

- `poll_log` and `wait_polls`: the UTC days of every bronze row of the dirty
  polls. Bronze only appends, so these days hold the polls' old silver rows and
  their new ones alike.
- `wait_readings`: the days from each dirty reading's old first receipt to its
  old last receipt, the dirty polls' days, and NULL (a receipt with no time). A
  dirty reading's receipts are in dirty polls or, unchanged, among its old ones,
  so these days hold its old and its new first receipt, even when the first
  receipt moved to another day.

Each step's commit metrics go into the run record (`StepResult`): rows written,
deleted and copied unchanged, and files added and removed.

Every merge writes new files, so an hourly refresh would leave each day's folder
in more and more small files (C3). The `optimize` step compacts first the days
an earlier refresh's budget left (the state's `uncompacted`, F3.9), then the
days that this run's commits added files to (read from the `add` actions of the
transaction log's commit files), newest first, at most 30 days for each
`OPTIMIZE ... WHERE`, and it starts none after 120 seconds. Days it leaves are
listed as `uncompacted` in the run record and kept in the state, so the next
refresh compacts them first, even if it writes nothing to them (review finding
5: before, only a later refresh that wrote to such a day compacted it).
`OPTIMIZE` changes no row, so silver's state treats its commits, and `VACUUM`'s,
as keeping a table at its recorded version (F3.9). `lakehouse maintain` vacuums
silver as it vacuums bronze (H5), and compacts only bronze.

### F3.8. Ties broken for good

dbt leaves some orders open (F3's last paragraph, F2.4): one ride listed twice in
a payload with one time and name, two log rows of one poll at one instant, two
ride versions that start at one instant. DuckDB may keep either row, and Spark
keeps whichever reaches it first, which depends on how rows happen to be stored.
An incremental refresh reads fewer rows, in another order, than a full refresh,
so the two could keep different rows, and everything built from them
(completeness, versions, `ride_key`) would differ: a gate that fails now and
then, or a difference nobody can tell from a bug (review finding 7).

So silver adds final tie-breakers of its own (decision C6): bronze's
`_source_file` and `_source_row`, the raw file a row came from and its position
in it (D1), for `wait_polls`, `poll_log` and `parks`; and `(valid_from,
version, ride_name, land_id, land_name, is_demo)`, NULLs last, for the `lead`
that finds where a ride's next version starts. dbt's comparison accepts any row
of a tied group (G2), so silver still matches dbt, and the incremental-versus-
full gate can be an exact `EXCEPT ALL`. One visible change: when a named and a
nameless version of a ride start at one instant, the named one now always comes
first, so the ride gets the retired row that order gives (plan, "Found in T1");
dbt can give either.

### F3.9. The state, the fingerprint and the release

`_state/silver.json` is silver's **state**. Every refresh that finishes writes
it, full or incremental, and so do `lakehouse silver` and `run`, which are full
refreshes. Since 3c-A a full refresh pins bronze's versions as it starts and
reads every bronze table at them: otherwise each of F1's six queries reads
bronze's latest version, and a bronze commit between two of them reaches only
the later tables (plan, "Found in T2"). The demo's state after exercise c's
first refresh (recorded again after the review fixes, on 2026-10-24):

```json
{
  "fingerprint": "99537d175e4c3ee9facffc3cf4c28cf789b82561605aa2f1ae0310540fe2addd",
  "fingerprint_inputs": {
    "silver.py": "6342228f3650080367e51a201411684e9162ed13d3056954767f76aa687d08d1",
    "rules.py": "7e152529bd0bda00d83f97982809f9b74cee58458b7bacc6663e589e211aad46",
    "refresh.py": "0671fc102afb410c3de31f31bda3982b52bc0e797bae70e2712e725c0341f30e",
    "silver_state.py": "b87b76b97eb4f9c26843bd3d92a0443b196182ec2459495a4a1688f52cea9025",
    "source_schemas": "aa615bbac87d2827cf8855cb9c44e8e41733267c93028b1b6c287857fa5d0d49",
    "tzdb": "2025b",
    "spark": "4.2.0",
    "delta": "4.4.1",
    "stale_after_minutes": 20,
    "max_wait_minutes": 600
  },
  "bronze": {
    "wait_times": {
      "table_id": "194678b7-ed39-496c-9cd1-c09610b525f6",
      "version": 28,
      "commit_time": "2026-10-24T01:47:00.224000+00:00"
    },
    …
    "park_registry": null
  },
  "silver": {
    "parks": 0,
    "poll_log": 0,
    "wait_polls": 0,
    "complete_polls": 0,
    "ride_versions": 0,
    "wait_readings": 0
  },
  "full_refresh_at": "2026-10-24T01:48:25.895174+00:00",
  "uncompacted": {}
}
```

`uncompacted` lists, per day-split table, the days the last incremental
refresh's compaction budget left, which the next refresh compacts first (F3.7);
a full refresh leaves none.

The **fingerprint** is a SHA-256 over everything besides bronze's rows that
decides silver's rows: the contents of `silver.py`, `rules.py`, `refresh.py` and
`silver_state.py` (the builders, dbt's rules, and the refresh's dirty sets and
merges; Windows line ends read as Unix ones, so a checkout's line-end setting
does not count), the raw contracts of the four bronze tables silver reads, the
version of the JVM's time-zone database (`2025b` here: a new release can move a
zone's past offsets, and silver's local times come from it, Part F's F3), the
Spark and Delta versions, and the two thresholds, `stale_after_minutes` and
`max_wait_minutes`. It hashes content rather than a version number, so no edit
can forget to raise it; the price is that every edit of those four files, even
of a comment, costs one full refresh. The 3c-A build hashed only `silver.py`
and `rules.py`; the review pointed out that the refresh's own code decides
silver's rows too (finding 4). The state keeps each input beside the hash, so a
reason names the one that changed. The refresh does a full refresh instead, and
records why, when:

| The state says | Why that forces a full refresh |
| --- | --- |
| Nothing: there is no state | Nothing says what silver holds: no full refresh has finished, or a `reset` removed it |
| Another fingerprint | Something that decides silver's rows changed, and it can change past rows |
| A silver table missing, or at another version | Someone rebuilt or reset it. Commits of `OPTIMIZE` and `VACUUM` keep its rows, so they do not count |
| Another bronze table id | The table was reset and created again, or created since the state was written (the park registry's first file, say) |
| An unread bronze commit over 6 days old | `VACUUM` may delete files it added before a stream reads them |

`--full` asks for one whatever the state says.

**Each commit says which code wrote it.** Delta keeps a free-text field with
every commit, its `userMetadata`, shown by `DESCRIBE HISTORY`, and taken from a
session setting (`spark.databricks.delta.commitInfo.userMetadata`). Every silver
write of a refresh, `silver` or `run` puts `{"fingerprint": "<sha-256>"}` there
(`silver_state.tagged`). That matters for an isolated full refresh: a child can
stop after any table, and the next child builds the rest on the tables the first
wrote (J5). If the code changed in between, the six tables would mix two
versions' rows, and the 3c-A build recorded the state anyway, under the new
fingerprint (review finding 2). Now the child that writes the sixth table looks
at each table an earlier child wrote (`silver_state.written_under`), and when
any came from another fingerprint it removes the state, leaves the old release
for readers, and fails: the next refresh is a full one ("no silver state").

The **silver release**, `silver/_release.json`, is written last, in one step:
the six tables' versions and when they were released. A refresh commits its six
tables one after another, over a minute or more, so a reader that read each
table's latest version could mix a new `complete_polls` with an old
`wait_readings`. A reader that reads each table at the version the release
names always sees one refresh's tables (decision C7), and DuckDB can do that
itself: `delta_scan('<table>', version => 3)` reads version 3 (exercise d).
Module 4 pins a release, never "latest". A run stopped between the state and the
release leaves the old release, and the next refresh publishes the state's
versions before anything else.

### F3.10. The gate

How do you know an incremental refresh equals a full one? You build both and
compare them, many times. A **property test** checks a property on many
generated inputs rather than a few hand-written ones:
`test_every_incremental_refresh_equals_a_full_refresh` in
[tests/test_lakehouse_refresh.py](../tests/test_lakehouse_refresh.py) generates,
from a seed, a small lakehouse (two or three parks that share ride ids, about 20
polls) and a random sequence of 4 to 7 bronze changes, each of one to three
kinds from the spec's list: new polls, late polls, completeness flips, logs that
arrive after their wait times, replays, extra rides, time-zone corrections,
renames, disappearances, NULL names, NULL/`''` land flips and equal-time polls,
and a few more, such as a log row with no time, a poll that lists no ride and a
poll with no cycle id. Three more come from the 3c-A review's probes: a park
polled from the start that the catalogue lists only later (half the worlds
start with one), a poll landing late from days before the park's first that
received readings stuck since (their first receipt moves days back, into
another `wait_readings` day), and a change landed as two bronze runs with
`maintain`'s `OPTIMIZE` and `VACUUM` of bronze between them, whose commits the
streams must read past. After every change it refreshes incrementally, builds a
full refresh from scratch, and compares all six tables both ways with `EXCEPT
ALL` in DuckDB: they must be equal, row for row. A seed that ever fails joins
`FAILED_SEEDS` and runs every time. A change costs 25 to 50 seconds here (nearly
all of it Delta's fixed cost per commit on Windows, more when the PC is busy),
so the suite runs two seeds of four to seven changes; `RQ_REFRESH_SEEDS=10`
runs ten (validation.md lists the runs so far). Exercise e breaks the proof on
purpose and watches the test catch it.

Named tests cover the rest of the spec's list: a guard stop after each step but
the last, with a time-zone change and a version restatement pending, then the
next run; two refreshes with nothing new; a bronze reset; a reading held by one
version, then two, then one; a reading whose only poll fails; a change that
dirties no poll; untouched days keeping their files; and each input of the
fingerprint. The 3c-A review added four: a fresh plan never takes another
plan's finished steps (an isolated run whose children follow two plans), a run
finishes an earlier run's plan and then plans its own bronze, a full refresh
finished under other code records no state, and days the compaction budget left
are compacted first by the next refresh.

`lakehouse check --against-full` keeps the gate for real data. It builds a
scratch full refresh of bronze at the versions silver's state records, in
`<data_dir>/lakehouse-full/`, and compares each silver table with it partition
by partition, with the live check's order-independent hashing (K5), every
column included and no tied group let off. A partition that differs gets
samples of both sides and makes the exit code 1. It refuses when silver's state
cannot vouch for the tables (a refresh stopped part way: run `refresh` first).
Module 5 can run it weekly.

`lakehouse pilot` (J9) also times what sets the cadence: one full
`ride_versions` build (its rate, in `wait_polls` rows a second, scales to the
live history), and an incremental refresh after 5 and after 60 minutes of
synthetic polls, which it lands in its own bronze, never in raw.

### F3.11. Exercises

Run these in the 3c-A worktree (`/d/Repos/RideQueues/.worktrees/module-3c-fresh-silver`).
They land new raw files, and raw is immutable: `ridequeues demo` never rewrites
it. So they work on a copy of the demo's raw files, `data/demo-f3`, which the
last step removes. Exercise b writes toy tables under `data/f3-toy`. Exercises a,
b and e need no lakehouse; c and d build their own in the copy. The log's clock
is this PC's (Pacific time, UTC-7); records and outputs are in UTC. After the
3c-A review's fixes, exercises c and d were run again in full on 2026-10-24:
every output matched the first run's (every row count, version and file count,
and every check) but for times, ids, the open days bronze looked at, two new
fields (the plan's `done`, shown in c's record, and the state's `uncompacted`,
F3.9) and exercise d's isolated refresh, whose output below is the second
run's, as is the release read after it. Exercise e's outputs are from its
second run too, as the review changed the property test's generator.

**a) The proof by hand.** The review's own example: ride 10 is named in three
polls and listed without a name in the fourth; an ordinary fifth poll names it
again. Nothing is late. Predict which old reading changes, and whether A finds
it. Save as `lab_f3_proof.py`:

```python
"""Part F3, exercise a: the dirty readings A and B, on the review's own example."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.refresh import changed_intervals
from ridequeues.lakehouse.silver import build_ride_versions
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo-f3")))
# In UTC: PySpark reads a datetime without a zone in this PC's own time zone.
START = datetime(2026, 9, 9, 10, 0, tzinfo=UTC)


def at(poll: int) -> datetime:
    """Poll 1 at 10:00, then one every five minutes."""
    return START + timedelta(minutes=5 * (poll - 1))


# Ride 10 of park 1 in five complete polls: named in polls 1 to 3, listed without a
# name in poll 4. Poll 5 is an ordinary new poll, which names it again.
NAMES = {1: "Coaster", 2: "Coaster", 3: "Coaster", 4: None, 5: "Coaster"}


def history(polls: range) -> DataFrame:
    """ride_versions after the given polls, built as silver builds it (F2.2)."""
    complete_polls = spark.createDataFrame(
        [(f"c{poll}", 1, at(poll), poll) for poll in polls],
        "cycle_id string, park_id int, observed_at timestamp, poll_sequence int",
    )
    wait_polls = spark.createDataFrame(
        [(f"c{poll}", 1, 10, NAMES[poll], 7, "Land", False, at(poll)) for poll in polls],
        "cycle_id string, park_id int, ride_id int, ride_name string, land_id int, "
        "land_name string, is_demo boolean, observed_at timestamp",
    )
    return build_ride_versions(wait_polls, complete_polls)


def held(readings: DataFrame, ranges: DataFrame, start: str, end: str) -> Column:
    """dbt's join of a reading to a range of time of its ride (F2.5): start <= t < end."""
    return (
        (readings["park_id"] == ranges["park_id"])
        & (readings["ride_id"] == ranges["ride_id"])
        & (readings["observed_at"] >= ranges[start])
        & (ranges[end].isNull() | (readings["observed_at"] < ranges[end]))
    )


def ride_keys(readings: DataFrame, versions: DataFrame, label: str) -> DataFrame:
    """How many ride_key rows each reading gets in wait_readings, retired rows aside."""
    current = versions.where(~F.col("is_retired"))
    joined = readings.join(current, held(readings, current, "valid_from", "valid_to"), "left")
    return joined.groupBy(readings["reading"]).agg(F.count(current["ride_key"]).alias(label))


before, after = history(range(1, 5)), history(range(1, 6))
for label, versions in (("Before poll 5", before), ("After poll 5", after)):
    print(label)
    versions.select(
        "ride_name",
        F.date_format("valid_from", "HH:mm").alias("valid_from"),
        F.date_format("valid_to", "HH:mm").alias("valid_to"),
        "is_retired",
        F.substring("ride_key", 1, 8).alias("ride_key"),
    ).orderBy("valid_from", "is_retired").show()

# Changed (old EXCEPT ALL new, and new EXCEPT ALL old), as the ranges of time B marks.
marks = changed_intervals(before, after)
print("The ranges B marks")
marks.select(
    "park_id",
    "ride_id",
    F.date_format("_from", "HH:mm").alias("from"),
    F.date_format("_until", "HH:mm").alias("until"),
).orderBy("from").show()

# Each poll received one new reading of ride 10, first received at that poll's time.
readings = spark.createDataFrame(
    [(f"r{poll}", 1, 10, at(poll)) for poll in range(1, 6)],
    "reading string, park_id int, ride_id int, observed_at timestamp",
)
old = readings.where(F.col("reading") != "r5")  # wait_readings before poll 5
in_b = old.join(marks, held(old, marks, "_from", "_until"), "left_semi").select(
    "reading", F.lit(True).alias("in_B")
)
table = (
    readings.select(
        "reading",
        F.date_format("observed_at", "HH:mm").alias("received"),
        (F.col("reading") == "r5").alias("in_A"),  # poll 5 is the one dirty poll
    )
    .join(in_b, "reading", "left")
    .join(ride_keys(old, before, "rows_before"), "reading", "left")
    .join(ride_keys(readings, after, "rows_after"), "reading", "left")
)
print("Each reading: in A, in B, and its ride_key rows before and after poll 5")
in_b_or_not = F.coalesce("in_B", F.lit(False)).alias("in_B")
table.select("reading", "received", "in_A", in_b_or_not, "rows_before", "rows_after").orderBy(
    "reading"
).show()
```

```bash
$PY $LAB/lab_f3_proof.py
```

```text
Before poll 5
+---------+----------+--------+----------+--------+
|ride_name|valid_from|valid_to|is_retired|ride_key|
+---------+----------+--------+----------+--------+
|  Coaster|     10:00|   10:15|     false|8aa1b818|
|     NULL|     10:15|    NULL|     false|fa135a05|
+---------+----------+--------+----------+--------+

After poll 5
+---------+----------+--------+----------+--------+
|ride_name|valid_from|valid_to|is_retired|ride_key|
+---------+----------+--------+----------+--------+
|  Coaster|     10:00|    NULL|     false|8aa1b818|
|     NULL|     10:15|   10:20|     false|fa135a05|
|     NULL|     10:20|    NULL|      true|45aa7bcc|
+---------+----------+--------+----------+--------+

The ranges B marks
+-------+-------+-----+-----+
|park_id|ride_id| from|until|
+-------+-------+-----+-----+
|      1|     10|10:15| NULL|
|      1|     10|10:20| NULL|
+-------+-------+-----+-----+

Each reading: in A, in B, and its ride_key rows before and after poll 5
+-------+--------+-----+-----+-----------+----------+
|reading|received| in_A| in_B|rows_before|rows_after|
+-------+--------+-----+-----+-----------+----------+
|     r1|   10:00|false|false|          1|         1|
|     r2|   10:05|false|false|          1|         1|
|     r3|   10:10|false|false|          1|         1|
|     r4|   10:15|false| true|          1|         2|
|     r5|   10:20| true|false|       NULL|         1|
+-------+--------+-----+-----+-----------+----------+

SUCCESS: The process with PID 64936 (child process of PID 59600) has been terminated.
SUCCESS: The process with PID 59600 (child process of PID 60228) has been terminated.
SUCCESS: The process with PID 60228 (child process of PID 49212) has been terminated.
```

Before poll 5 the nameless poll 4 started nothing (F2.3), so it is a group of
its own inside the `Coaster` island, open-ended. Poll 5 makes the `Coaster`
group current again, so the reading first received at 10:15 (`r4`) lies in both
groups and gains a row: it is held by `[10:00, NULL)` and by `[10:15, 10:20)`.
Its own poll is not dirty, so A misses it; B marks `[10:15, NULL)` and finds it.
The second range, `[10:20, NULL)`, comes from the nameless version's end moving
from NULL to 10:20; only `r5` lies in it, and `r5` is new. The retired row from
10:20 is not in NR, as dbt's join leaves retired rows out (F2.5). Questions: why
is neither range `[10:00, ...)`, though both versions changed (the refinement)?
Change `NAMES[4]` to `"Coaster"` and predict the ranges before you run it. What
would dbt's late-data rule have marked here?

**b) A delete-then-insert MERGE, and what day folders save.** This repeats the
review's probes M1 and M2 on toy tables. Save as `lab_f3_merge.py`:

```python
"""Part F3, exercise b: a delete-then-insert MERGE, why it is needed, and what day folders save."""

import shutil
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo-f3")))
TOY = Path("data/f3-toy").absolute()  # this exercise's own tables; removed first
shutil.rmtree(TOY, ignore_errors=True)


def replace_keys(path: Path, changed: DataFrame, key: str, days: str = "") -> None:
    """Replace every row of each key in ``changed`` with ``changed``'s rows: delete-then-insert.

    The source is one delete marker per key, beside the new rows tagged insert. Only
    a marker can match (``s._op = 'delete'``), and it matches every row of its key,
    which is deleted; the insert rows match nothing, so they are inserted.
    """
    target = DeltaTable.forPath(spark, str(path))
    markers = changed.select(key).distinct().withColumn("_op", F.lit("delete"))
    source = markers.unionByName(
        changed.withColumn("_op", F.lit("insert")), allowMissingColumns=True
    )
    columns = target.toDF().columns
    (
        target.alias("t")
        .merge(source.alias("s"), f"s._op = 'delete' AND t.{key} <=> s.{key}{days}")
        .whenMatchedDelete()
        .whenNotMatchedInsert(
            condition="s._op = 'insert'", values={column: f"s.{column}" for column in columns}
        )
        .execute()
    )


def report(label: str, path: Path, files_before: int) -> None:
    metrics = DeltaTable.forPath(spark, str(path)).history(1).first()["operationMetrics"]
    print(
        f"{label}: {metrics['numTargetFilesRemoved']} of {files_before} files rewritten, "
        f"{metrics['numTargetRowsDeleted']} rows deleted, {metrics['numTargetRowsInserted']} "
        f"inserted, {metrics['numTargetRowsCopied']} copied unchanged"
    )


def files(path: Path) -> int:
    return DeltaTable.forPath(spark, str(path)).detail().first()["numFiles"]


# 200,000 readings on 20 days (10,000 a day), and new values for the newest day's last
# 1,000: what an hourly refresh changes.
rows = spark.range(200_000).select(
    F.col("id").alias("key"),
    F.date_add(F.lit("2026-10-01").cast("date"), (F.col("id") / 10_000).cast("int")).alias("day"),
    (F.col("id") % 60).alias("wait"),
)
changed = rows.where(F.col("key") >= 199_000).withColumn("wait", F.col("wait") + 5)

# 1. Unpartitioned, its rows spread over 8 files by a hash of the key, as a window's
#    shuffle leaves them: every file holds some of the changed keys.
flat = TOY / "flat"
rows.repartition(8, "key").write.format("delta").save(str(flat))
before = files(flat)
replace_keys(flat, changed, "key")
report("Unpartitioned", flat, before)

# 2. One folder per day, and the day named in the condition (a literal partition
#    predicate): Delta reads only that day's files, and rewrites only those.
daily = TOY / "daily"
rows.repartition("day").write.format("delta").partitionBy("day").save(str(daily))
before = files(daily)
replace_keys(daily, changed, "key", " AND t.day IN (DATE'2026-10-20')")
report("By day", daily, before)

# 3. Fan-out: like wait_readings, a key can have several rows. Key 1 goes from two
#    rows to one, and key 2 from one row to two.
fanout = TOY / "fanout"
old_rows = spark.createDataFrame([(1, "a"), (1, "b"), (2, "c")], "key bigint, ride_key string")
old_rows.write.format("delta").save(str(fanout))
new_rows = spark.createDataFrame([(1, "a"), (2, "c"), (2, "e")], "key bigint, ride_key string")
before = files(fanout)
try:  # an update-style MERGE: update the matched rows, insert the others
    (
        DeltaTable.forPath(spark, str(fanout))
        .alias("t")
        .merge(new_rows.alias("s"), "t.key = s.key")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
except Exception as error:  # Delta raises it from the JVM, through Py4J
    print("Update-style MERGE:", " ".join(str(error).splitlines()[:2]).split(". ")[0])
replace_keys(fanout, new_rows, "key")
report("Delete-then-insert", fanout, before)
for row in spark.read.format("delta").load(str(fanout)).orderBy("key", "ride_key").collect():
    print(f"  key {row['key']}: {row['ride_key']}")
```

```bash
$PY $LAB/lab_f3_merge.py
```

```text
Unpartitioned: 8 of 8 files rewritten, 1000 rows deleted, 1000 inserted, 199000 copied unchanged
By day: 1 of 20 files rewritten, 1000 rows deleted, 1000 inserted, 9000 copied unchanged
Update-style MERGE: [DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE] Cannot perform Merge as multiple source rows matched and attempted to modify the same target row in the Delta table in possibly conflicting ways
Delete-then-insert: 2 of 2 files rewritten, 3 rows deleted, 3 inserted, 0 copied unchanged
  key 1: a
  key 2: c
  key 2: e
SUCCESS: The process with PID 20668 (child process of PID 54696) has been terminated.
SUCCESS: The process with PID 54696 (child process of PID 6140) has been terminated.
SUCCESS: The process with PID 6140 (child process of PID 49832) has been terminated.
```

Standard error also shows Delta's own `ERROR MergeIntoCommand: Fatal error in
MERGE` with a Java stack trace: that is the update-style `MERGE` failing, which
the script catches. In the unpartitioned table every file held some of the
1,000 changed keys, so every file was rewritten and 199,000 unchanged rows were
copied: a full refresh's I/O for a 0.5% change. By day, only the newest day's
file was. In the fan-out table key 2 matched two source rows (`c` and `e`),
which the update-style `MERGE` refuses; the delete-then-insert one turned key 1's
two rows into one and key 2's one row into two. Questions: what does the
by-day `MERGE` rewrite without its `days` predicate, and what must it read to
find that out? Which key made the update-style `MERGE` fail, and what would it
have left for key 1 had it run?

**c) A refresh on the demo copy.** Make the copy and refresh it. With no state
yet, the first refresh lands bronze and then does a full refresh:

```bash
rm -rf data/demo-f3 && mkdir -p data/demo-f3
cp -r data/demo/raw data/demo/demo.json data/demo-f3/
$PY -m ridequeues.cli --data-dir data/demo-f3 lakehouse refresh; echo "exit code $?"
```

```text
2026-10-23 11:38:42,792 INFO Bronze wait_times, 2026-09-25: 816 new rows in 9.1 s
…
2026-10-23 11:40:09,801 INFO Bronze parks, every day: 8 new rows in 0.6 s
2026-10-23 11:40:09,803 INFO Silver refresh 20261023T183826Z-c3c12925: a full refresh is needed: no silver state (no full refresh has finished since silver was built or reset)
2026-10-23 11:40:16,049 INFO Silver parks: 8 rows in 4.4 s (version 0)
2026-10-23 11:40:17,516 INFO Silver poll_log: 44864 rows in 1.4 s (version 0)
2026-10-23 11:40:30,913 INFO Silver wait_polls: 1742492 rows in 12.9 s (version 0)
2026-10-23 11:40:33,647 INFO Silver complete_polls: 44822 rows in 2.7 s (version 0)
2026-10-23 11:40:41,085 INFO Silver ride_versions: 319 rows in 7.1 s (version 0)
2026-10-23 11:40:48,480 INFO Silver wait_readings: 871380 rows in 7.2 s (version 0)
{
  "run_id": "20261023T183826Z-c3c12925",
  "command": "refresh",
  …
  "status": "succeeded",
  …
  "duration_seconds": 142.078,
  …
  "counts": {
    …
    "refresh": {
      "decisions": [
        {
          "mode": "full",
          "reason": "no silver state (no full refresh has finished since silver was built or reset)",
          "resumed": false,
          "plan": null
        }
      ],
      "released": true
    },
    "silver": {
      "parks": {
        "version": 0,
        "rows": 8
      },
      …
    }
  },
  …
}
exit code 0
```

Refresh again at once: bronze lands nothing, and the refresh finds no commit
since its state.

```bash
$PY -m ridequeues.cli --data-dir data/demo-f3 lakehouse refresh; echo "exit code $?"
```

```text
2026-10-23 11:57:11,707 INFO Bronze wait_times, 2026-10-21: 0 new rows in 2.4 s
…
2026-10-23 11:57:12,755 INFO Bronze parks, every day: 0 new rows in 0.2 s
2026-10-23 11:57:22,337 INFO Silver refresh 20261023T185659Z-1a03707b: bronze has no commit since the last refresh
{
  "run_id": "20261023T185659Z-1a03707b",
  "command": "refresh",
  …
  "status": "succeeded",
  …
  "duration_seconds": 22.547,
  …
  "counts": {
    …
    "refresh": {
      "decisions": [
        {
          "mode": "none",
          "reason": null,
          "resumed": false,
          "plan": null
        }
      ]
    }
  },
  …
}
exit code 0
```

Now land one poll of park 1, five minutes after its newest, as the collector
writes one: a wait-times file and a log file in the park's day folder. Save as
`lab_f3_land.py`:

```python
"""Part F3, exercise c: land one new poll of a park in the demo copy, as the collector would."""

from datetime import timedelta
from pathlib import Path

import duckdb

from ridequeues.config import Settings
from ridequeues.ingestion.storage import write_collection_log, write_wait_times

PARK = 1
CYCLE = "f3-new-poll"  # a real cycle id is a random UUID
settings = Settings(data_dir=Path("data/demo-f3"))

db = duckdb.connect()
db.execute("SET TimeZone = 'UTC'")  # timestamps come back as UTC instants


def files(dataset: str) -> str:
    """The park's raw files of a dataset, which DuckDB reads as Parquet directly."""
    folder = (settings.raw_dir / dataset / f"park_id={PARK}").as_posix()
    return f"read_parquet('{folder}/*/*.parquet', hive_partitioning=false)"


def rows(dataset: str, cycle: str) -> list[dict]:
    """One poll's rows of a raw dataset."""
    result = db.execute(f"SELECT * FROM {files(dataset)} WHERE cycle_id = ? ORDER BY ALL", [cycle])
    names = [column[0] for column in result.description]
    return [dict(zip(names, row, strict=True)) for row in result.fetchall()]


newest = f"SELECT cycle_id, observed_at FROM {files('collection_log')} ORDER BY 2 DESC LIMIT 1"
cycle, polled_at = db.execute(newest).fetchone()
waits, log = rows("wait_times", cycle), rows("collection_log", cycle)
print(f"Park {PARK}'s newest poll: {cycle} at {polled_at:%Y-%m-%d %H:%M} UTC, {len(waits)} rides")

# Five minutes later the park is polled again. Its source has not updated since,
# so every ride shows the same reading (the same source_updated_at) once more.
later = polled_at + timedelta(minutes=5)
new_waits = [{**row, "cycle_id": CYCLE, "observed_at": later} for row in waits]
new_log = [{**row, "cycle_id": CYCLE, "observed_at": later} for row in log]
for path in (
    write_wait_times(new_waits, settings, PARK, later, CYCLE),
    write_collection_log(new_log, settings, PARK, later, CYCLE),
):
    print("Landed", path.relative_to(settings.data_dir).as_posix())
```

```bash
$PY $LAB/lab_f3_land.py
```

```text
Park 1's newest poll: demo-1-20261023T1400 at 2026-10-23 14:00 UTC, 48 rides
Landed raw/wait_times/park_id=1/dt=2026-10-23/140500000000_f3-new-poll_f568dd3f42b946d794ef49bda2e4ddba.parquet
Landed raw/collection_log/park_id=1/dt=2026-10-23/140500000000_f3-new-poll_8afa16f200ef405ba6bda6971774707f.parquet
```

Predict what each step will do: which tables merge, how many rows each deletes
and inserts, and which days' files they rewrite. Then refresh:

```bash
$PY -m ridequeues.cli --data-dir data/demo-f3 lakehouse refresh; echo "exit code $?"
```

```text
2026-10-23 11:58:08,315 INFO Bronze wait_times, 2026-10-21: 0 new rows in 1.7 s
…
2026-10-23 11:58:20,030 INFO Bronze parks, every day: 0 new rows in 0.2 s
2026-10-23 11:58:29,578 INFO Silver refresh 20261023T185800Z-758da05c: 2 polls from new bronze rows, 0 time-zone parks
2026-10-23 11:58:29,587 INFO Silver refresh 20261023T185800Z-758da05c: plan stored (1 dirty polls, 0 time-zone parks)
2026-10-23 11:58:33,496 INFO Silver refresh 20261023T185800Z-758da05c, parks: replace in 3.9 s (8 rows written, all deleted)
2026-10-23 11:58:40,463 INFO Silver refresh 20261023T185800Z-758da05c, poll_log: merge in 7.0 s (1 rows written, 0 deleted)
2026-10-23 11:58:42,554 INFO Silver refresh 20261023T185800Z-758da05c, wait_polls: merge in 2.1 s (48 rows written, 0 deleted)
2026-10-23 11:58:45,368 INFO Silver refresh 20261023T185800Z-758da05c, complete_polls: replace in 2.8 s (44823 rows written, all deleted)
2026-10-23 11:58:53,540 INFO Silver refresh 20261023T185800Z-758da05c, ride_versions: replace in 8.2 s (319 rows written, all deleted)
2026-10-23 11:59:00,286 INFO Silver refresh 20261023T185800Z-758da05c, wait_readings: merge in 6.7 s (48 rows written, 48 deleted)
2026-10-23 11:59:02,685 INFO Silver refresh 20261023T185800Z-758da05c, optimize: optimize in 2.4 s (0 rows written, 0 deleted)
2026-10-23 11:59:03,390 INFO Silver refresh 20261023T185800Z-758da05c, release: release in 0.7 s (0 rows written, 0 deleted)
{
  "run_id": "20261023T185800Z-758da05c",
  "command": "refresh",
  …
  "status": "succeeded",
  …
  "duration_seconds": 62.641,
  …
  "counts": {
    …
    "refresh": {
      "decisions": [
        {
          "mode": "incremental",
          "reason": null,
          "resumed": false,
          "plan": {
            "run_id": "20261023T185800Z-758da05c",
            "planned_at": "2026-10-23T18:58:20.031076+00:00",
            "polls": 1,
            "timezone_parks": [],
            "done": []
          }
        }
      ],
      "steps": {
        …
        "wait_polls": {
          "step": "wait_polls",
          "mode": "merge",
          "seconds": 2.093,
          "version": 1,
          "rows_written": 48,
          "rows_deleted": 0,
          "rows_copied": 0,
          "files_added": 1,
          "files_removed": 0
        },
        …
        "wait_readings": {
          "step": "wait_readings",
          "mode": "merge",
          "seconds": 6.734,
          "version": 1,
          "rows_written": 48,
          "rows_deleted": 48,
          "rows_copied": 16925,
          "files_added": 1,
          "files_removed": 2
        },
        "optimize": {
          "step": "optimize",
          "mode": "optimize",
          "seconds": 2.406,
          "version": null,
          "rows_written": 0,
          "rows_deleted": 0,
          "rows_copied": 0,
          "files_added": 2,
          "files_removed": 5
        },
        …
      },
      "compacted": {
        "poll_log": [
          "2026-10-23"
        ],
        "wait_polls": [
          "2026-10-23"
        ],
        "wait_readings": [
          "2026-10-23"
        ]
      },
      "uncompacted": {},
      "released": true
    }
  },
  …
}
exit code 0
```

The stream found the poll twice, once in each bronze table ("2 polls from new
bronze rows"), and the plan holds it once. `poll_log` and `wait_polls` only
inserted (a new poll has no old rows) and added a file without rewriting one.
The poll's 48 readings were each received before, so `wait_readings` deleted
and reinserted 48 rows, rewriting only the newest day's two files and copying
that day's other 16,925 rows; 3b's unpartitioned table would have rewritten all
of its files. `optimize` then compacted the newest day of `poll_log` and
`wait_polls`; it lists `wait_readings`' too, but that day was one file already,
so it made no commit there.
The whole command took about a minute, most of it the JVM's start, bronze's
look at the open days, and Delta's fixed cost per commit. Now read what the
refresh did from Delta's history, then time-travel to the full refresh's
version. Save as `lab_f3_history.py`:

```python
"""Part F3, exercise c: what the refresh did, from Delta's history, time travel and the release."""

import json
import re
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.layout import Lakehouse
from ridequeues.lakehouse.silver import READING
from ridequeues.lakehouse.spark import get_spark

settings = Settings(data_dir=Path("data/demo-f3"))
spark = get_spark(settings)
lakehouse = Lakehouse(settings)
FILES = {  # the metrics naming the files each kind of commit removed and added
    "WRITE": ("numRemovedFiles", "numFiles"),
    "MERGE": ("numTargetFilesRemoved", "numTargetFilesAdded"),
    "OPTIMIZE": ("numRemovedFiles", "numAddedFiles"),
}

for table in ("wait_polls", "wait_readings"):
    path = str(lakehouse.silver(table).absolute())
    print(table)
    for commit in DeltaTable.forPath(spark, path).history().orderBy("version").collect():
        operation, metrics = commit["operation"], commit["operationMetrics"]
        removed, added = (metrics.get(name, "0") for name in FILES[operation])
        print(f"  version {commit['version']}: {operation}, {removed} files removed, {added} added")
        predicate = commit["operationParameters"].get("predicate")
        if predicate:  # Spark's internal column ids (#123) left out
            print("    predicate:", re.sub(r"#\d+L?", "", predicate)[:300])

# Time travel: the dirty readings as version 0 (the full refresh) left them, and now.
readings = str(lakehouse.silver("wait_readings").absolute())
old = spark.read.format("delta").option("versionAsOf", 0).load(readings)
new = spark.read.format("delta").load(readings)
newest = old.where("park_id = 1").agg(F.max("last_observed_at")).first()[0]
then = old.where((F.col("park_id") == 1) & (F.col("last_observed_at") == newest)).select(
    *READING, F.col("poll_count").alias("polls_then"), F.col("last_observed_at").alias("_then")
)
now = new.select(
    *READING, F.col("poll_count").alias("polls_now"), F.col("last_observed_at").alias("_now")
)
moved = (
    then.join(now, list(READING))
    .groupBy("polls_then", "polls_now")
    .agg(
        F.count(F.lit(1)).alias("readings"),
        F.max(F.date_format("_then", "HH:mm")).alias("last_then"),
        F.max(F.date_format("_now", "HH:mm")).alias("last_now"),
    )
)
print("Park 1's newest readings, at version 0 and now")
moved.orderBy("polls_then").show()

print("silver/_release.json:", json.dumps(json.loads(lakehouse.silver_release.read_text())))
bronze = json.loads(lakehouse.silver_state.read_text())["bronze"]
print("State, bronze read:", {name: read and read["version"] for name, read in bronze.items()})
```

```bash
$PY $LAB/lab_f3_history.py
```

```text
wait_polls
  version 0: WRITE, 0 files removed, 58 added
  version 1: MERGE, 0 files removed, 1 added
    predicate: ["(((_op = delete) AND (cycle_id <=> cycle_id)) AND ((park_id <=> park_id) AND (observed_date_utc = 2026-10-23)))"]
  version 2: OPTIMIZE, 3 files removed, 1 added
    predicate: ["'observed_date_utc IN (2026-10-23)"]
wait_readings
  version 0: WRITE, 0 files removed, 58 added
  version 1: MERGE, 2 files removed, 1 added
    predicate: ["((((_op = delete) AND (ride_id <=> ride_id)) AND (source_timestamp_missing <=> source_timestamp_missing)) AND ((source_identity_at <=> source_identity_at) AND ((first_receipt_date_utc = 2026-10-23) OR isnull(first_receipt_date_utc))))"]
Park 1's newest readings, at version 0 and now
+----------+---------+--------+---------+--------+
|polls_then|polls_now|readings|last_then|last_now|
+----------+---------+--------+---------+--------+
|         1|        2|      48|    14:00|   14:05|
+----------+---------+--------+---------+--------+

silver/_release.json: {"released_at": "2026-10-23T18:59:02.695358+00:00", "tables": {"parks": 1, "poll_log": 2, "wait_polls": 2, "complete_polls": 1, "ride_versions": 1, "wait_readings": 1}}
State, bronze read: {'wait_times': 29, 'collection_log': 29, 'parks': 0, 'park_registry': None}
SUCCESS: The process with PID 29412 (child process of PID 61140) has been terminated.
SUCCESS: The process with PID 61140 (child process of PID 51400) has been terminated.
SUCCESS: The process with PID 51400 (child process of PID 68812) has been terminated.
```

The `MERGE` predicates carry the literal days (Spark wrote the one-day `IN` as
`=`), and `wait_readings`' also takes in the NULL day. Version 0 of each table is
the full refresh, which wrote each day as two files. Last, compare silver with a
scratch full refresh:

```bash
$PY -m ridequeues.cli --data-dir data/demo-f3 lakehouse check --against-full; echo "exit code $?"
```

```text
2026-10-23 12:01:33,163 INFO Silver parks: 8 rows in 4.8 s (version 0)
2026-10-23 12:01:36,510 INFO Silver poll_log: 44865 rows in 3.3 s (version 0)
2026-10-23 12:02:25,983 INFO Silver wait_polls: 1742540 rows in 49.1 s (version 0)
2026-10-23 12:02:29,475 INFO Silver complete_polls: 44823 rows in 3.3 s (version 0)
2026-10-23 12:02:37,934 INFO Silver ride_versions: 319 rows in 8.0 s (version 0)
2026-10-23 12:03:16,249 INFO Silver wait_readings: 871380 rows in 38.0 s (version 0)
Lakehouse check of silver against a full refresh of bronze at the state's versions
  parks: 8 partitions, none differs
  poll_log: 29 partitions, none differs
  wait_polls: 29 partitions, none differs
  complete_polls: 29 partitions, none differs
  ride_versions: 4 partitions, none differs
  wait_readings: 29 partitions, none differs
Silver matches a full refresh.
{
  "run_id": "20261023T190113Z-d6a02209",
  "command": "check",
  …
  "status": "succeeded",
  …
  "duration_seconds": 154.032,
  …
  "counts": {
    "check": {
      "ok": true,
      …
    }
  },
  …
}
exit code 0
```

Questions: why does the release name version 2 for `wait_polls` but version 1
for `wait_readings`? Why does the plan step take about 10 seconds even when
there is nothing to do (`needs_full_refresh`, F3.9)? What would the refresh
have done had you landed the poll in a day bronze has sealed (D5)?

**d) A time-zone correction, and a stop part way.** Give park 6 another time
zone in the catalogue (a made-up correction: Magic Kingdom is really in New
York), as the collector lands each catalogue it fetches. Save as
`lab_f3_zone.py`:

```python
"""Part F3, exercise d: the park catalogue gives a park another time zone (a made-up correction)."""

from datetime import UTC, datetime
from pathlib import Path

import duckdb

from ridequeues.config import Settings
from ridequeues.ingestion.storage import write_parks

PARK, ZONE = 6, "America/Chicago"  # Magic Kingdom is really in America/New_York
settings = Settings(data_dir=Path("data/demo-f3"))
catalogue = (settings.raw_dir / "parks").as_posix()

db = duckdb.connect()
db.execute("SET TimeZone = 'UTC'")
result = db.execute(
    f"SELECT * FROM read_parquet('{catalogue}/*/*.parquet', hive_partitioning=false) "
    "WHERE park_id = ? ORDER BY observed_at DESC LIMIT 1",
    [PARK],
)
names = [column[0] for column in result.description]
row = dict(zip(names, result.fetchone(), strict=True))
seen = f"{row['observed_at']:%Y-%m-%d}"
print(f"Park {PARK}, {row['name']}: {row['timezone']} in the catalogue of {seen}")

# The collector writes each catalogue it fetches as a file of its own; stg_parks (and
# silver's parks) keeps each park's newest row.
now = datetime.now(UTC).replace(microsecond=0)
path = write_parks([{**row, "timezone": ZONE, "observed_at": now}], settings, now, "f3-zone")
print(f"Landed {path.relative_to(settings.data_dir).as_posix()}: {ZONE} from {now:%H:%M} UTC")
```

```bash
$PY $LAB/lab_f3_zone.py
$PY -m ridequeues.cli --data-dir data/demo-f3 lakehouse bronze --dataset parks
```

```text
Park 6, Disney Magic Kingdom: America/New_York in the catalogue of 2026-09-25
Landed raw/parks/dt=2026-10-23/190514000000_f3-zone_166707d0fffb4e0cabae92e9077ed4af.parquet: America/Chicago from 19:05 UTC
2026-10-23 12:05:38,947 INFO Bronze parks, every day: 1 new rows in 7.5 s
{
  …
  "status": "succeeded",
  …
}
```

Now store a refresh's plan, then stop it after its first step, as a guard
would, and look at the time zones again. Save as `lab_f3_stop.py`:

```python
"""Part F3, exercise d: a refresh stopped after its first step, and what its plan keeps."""

from pathlib import Path

from ridequeues.config import Settings
from ridequeues.lakehouse import refresh
from ridequeues.lakehouse.layout import Lakehouse, writer_lock
from ridequeues.lakehouse.silver import build_parks, read_bronze
from ridequeues.lakehouse.spark import get_spark

settings = Settings(data_dir=Path("data/demo-f3"))
spark = get_spark(settings)
lakehouse = Lakehouse(settings)
parks = str(lakehouse.silver("parks").absolute())

with writer_lock(lakehouse, "lab_f3_stop"):  # like every lakehouse writer (H2)
    plan = refresh.plan_refresh(settings, spark, run_id="lab-f3-stop").plan
    print(
        f"Plan stored: {len(plan.polls)} dirty polls, time-zone parks {list(plan.timezone_parks)}"
    )
    print(f"  bronze read at {plan.versions}")
    print(f"  silver's old sides at {plan.silver}")

    # Stop after the first step, as a guard stops a child between two units (J7).
    report = refresh.apply_plan(settings, spark, plan, between_units=lambda step: True)
    print("Steps done:", [step.step for step in report.steps])
    print("Plan still stored:", lakehouse.silver_plan.exists())

    # The parks bronze would build now, against silver's parks: as the table is now
    # (its first step has rewritten it), and as the plan recorded it (time travel).
    new = build_parks(read_bronze(spark, settings, versions=plan.versions))
    now = spark.read.format("delta").load(parks)
    then = spark.read.format("delta").option("versionAsOf", plan.silver["parks"]).load(parks)
    print("Time-zone parks, looking again:", refresh.timezone_parks(new, now))
    print("Time-zone parks, at the plan's version:", refresh.timezone_parks(new, then))
```

```bash
$PY $LAB/lab_f3_stop.py
```

```text
Plan stored: 5545 dirty polls, time-zone parks [6]
  bronze read at {'wait_times': 29, 'collection_log': 29, 'parks': 1}
  silver's old sides at {'parks': 1, 'poll_log': 2, 'wait_polls': 2, 'complete_polls': 1, 'ride_versions': 1, 'wait_readings': 1}
Steps done: ['parks']
Plan still stored: True
Time-zone parks, looking again: ()
Time-zone parks, at the plan's version: (6,)
SUCCESS: The process with PID 15280 (child process of PID 6592) has been terminated.
SUCCESS: The process with PID 6592 (child process of PID 47976) has been terminated.
SUCCESS: The process with PID 47976 (child process of PID 68744) has been terminated.
```

This is finding 2 in miniature. The first step rebuilt `parks`, so a fresh look
at the time zones finds nothing to do, and a refresh that looked again would
leave every local time of park 6's 5,545 polls in New York time for good. The
plan, which reads the old side by time travel, still names park 6. Now let an
isolated refresh carry on (it needs 6.5 GB of available RAM to start a child,
J7):

```bash
$PY -m ridequeues.cli --data-dir data/demo-f3 lakehouse refresh --isolated; echo "exit code $?"
```

```text
Isolated lakehouse refresh: 14 units, memory cap 4500m, RAM reserve 2g, CPU priority idle
  bronze.wait_times: 2 days (2026-10-22 to 2026-10-23), files not known
  bronze.collection_log: 2 days (2026-10-22 to 2026-10-23), files not known
  bronze.parks: every day, files not known
  silver, refreshed: plan, parks, poll_log, wait_polls, complete_polls, ride_versions, wait_readings, optimize, release (a full refresh instead, when silver's state cannot be trusted)
2026-10-23 18:54:00,303 INFO Isolated child started (its gate is process 20268)
2026-10-23 18:54:21,500 INFO Silver refresh 20261024T015400Z-ae1e47d5: taking up the plan of run lab-f3-stop (5545 dirty polls, 1 time-zone parks)
2026-10-23 18:54:33,397 INFO Silver refresh lab-f3-stop, poll_log: merge in 11.8 s (5545 rows written, 5545 deleted)
2026-10-23 18:54:53,189 INFO Silver refresh lab-f3-stop, wait_polls: merge in 19.8 s (243980 rows written, 243980 deleted)
2026-10-23 18:54:58,077 INFO Silver refresh lab-f3-stop, complete_polls: replace in 4.8 s (44823 rows written, all deleted)
2026-10-23 18:55:10,383 INFO Silver refresh lab-f3-stop, ride_versions: replace in 12.2 s (319 rows written, all deleted)
2026-10-23 18:55:33,773 INFO Silver refresh lab-f3-stop, wait_readings: merge in 23.3 s (121996 rows written, 121996 deleted)
2026-10-23 18:55:35,652 INFO Silver refresh lab-f3-stop, optimize: optimize in 1.8 s (0 rows written, 0 deleted)
2026-10-23 18:55:36,442 INFO Silver refresh lab-f3-stop, release: release in 0.8 s (0 rows written, 0 deleted)
2026-10-23 18:55:38,466 INFO Silver refresh 20261024T015400Z-ae1e47d5: bronze has no commit since the last refresh
2026-10-23 18:55:38,826 INFO Isolated child ended: exit code 0, succeeded
{
  "run_id": "20261024T015400Z-ae1e47d5",
  "command": "refresh",
  …
  "status": "succeeded",
  …
  "duration_seconds": 98.828,
  …
  "counts": {
    …
    "refresh": {
      "decisions": [
        {
          "mode": "incremental",
          "reason": null,
          "resumed": true,
          "plan": {
            "run_id": "lab-f3-stop",
            "planned_at": "2026-10-24T01:53:18.788303+00:00",
            "polls": 5545,
            "timezone_parks": [
              6
            ],
            "done": [
              "parks"
            ]
          }
        },
        {
          "mode": "none",
          "reason": null,
          "resumed": false,
          "plan": null
        }
      ],
      "earlier": {
        "run_id": "lab-f3-stop",
        "steps": {
          …
          "wait_polls": {
            "step": "wait_polls",
            "mode": "merge",
            "seconds": 19.75,
            "version": 3,
            "rows_written": 243980,
            "rows_deleted": 243980,
            "rows_copied": 1497744,
            "files_added": 28,
            "files_removed": 55
          },
          …
        },
        …
      },
      "released": true
    }
  },
  …
  "isolation": {
    …
    "children": [
      {
        …
        "seconds": 98.531,
        "exit_code": 0,
        "peak_job_memory_bytes": 3558027264,
        "peak_working_set_bytes": 2894016512,
        "outcome": "succeeded",
        "units": 14,
        …
      }
    ],
    …
  }
}
exit code 0
```

"Files not known": the copy has no compaction manifest (J8). The child took up
the stored plan (`"resumed": true`), another run's, so it finished it inside its
own `plan` unit (F3.6): from `poll_log` on, because the plan records `parks` as
done, and with the guards asked between its steps. Its steps are under
`earlier`. Then it decided again, and bronze had nothing new for it (`"mode":
"none"`). A time-zone park's polls are on every day, and each day's file holds
every park, so the merges rewrote nearly every file: a correction costs about a
full refresh's I/O. Each day ended in one file, so `optimize` had nothing to
compact. (Before the 3c-A review the child redid `parks` too, which gave the
same table one version later.) Read silver as module 4 will, at the
versions the release names, with DuckDB's time travel. Save as
`lab_f3_release.py`:

```python
"""Part F3, exercise d: silver read as module 4 will read it, at the versions its release names."""

import json
from pathlib import Path

import duckdb

from ridequeues.lakehouse import duckdb_delta

silver = Path("data/demo-f3/lakehouse/silver").absolute()
release = json.loads((silver / "_release.json").read_text(encoding="utf-8"))
print("Release of", release["released_at"], release["tables"])

db = duckdb.connect()
db.execute("SET TimeZone = 'UTC'")
duckdb_delta.load(db)  # installed by `lakehouse setup`; never downloaded here


def pinned(table: str, version: int | None = None) -> str:
    """A silver table at one version (DuckDB's time travel), by default the release's."""
    version = release["tables"][table] if version is None else version
    return f"delta_scan('{(silver / table).as_posix()}', version => {version})"


# Park 6's first poll in every version of wait_polls so far: its time in UTC and locally.
FIRST = "SELECT min(observed_at), arg_min(observed_at_local, observed_at) FROM {} WHERE park_id = 6"
for version in range(release["tables"]["wait_polls"] + 1):
    utc, local = db.execute(FIRST.format(pinned("wait_polls", version))).fetchone()
    print(f"wait_polls version {version}: {utc:%Y-%m-%d %H:%M} UTC is {local} local")

# The six tables at the release's versions: one refresh's tables, never a mix.
for table, version in release["tables"].items():
    rows = db.execute(f"SELECT count(*) FROM {pinned(table)}").fetchone()[0]
    print(f"{table:15} version {version}: {rows:>9,} rows")
```

```bash
$PY $LAB/lab_f3_release.py
```

```text
Release of 2026-10-24T01:55:35.667087+00:00 {'parks': 2, 'poll_log': 3, 'wait_polls': 3, 'complete_polls': 2, 'ride_versions': 2, 'wait_readings': 2}
wait_polls version 0: 2026-09-26 11:00 UTC is 2026-09-26T07:00:00.000000-04:00 local
wait_polls version 1: 2026-09-26 11:00 UTC is 2026-09-26T07:00:00.000000-04:00 local
wait_polls version 2: 2026-09-26 11:00 UTC is 2026-09-26T07:00:00.000000-04:00 local
wait_polls version 3: 2026-09-26 11:00 UTC is 2026-09-26T06:00:00.000000-05:00 local
parks           version 2:         8 rows
poll_log        version 3:    44,865 rows
wait_polls      version 3: 1,742,540 rows
complete_polls  version 2:    44,823 rows
ride_versions   version 2:       319 rows
wait_readings   version 2:   871,380 rows
```

Version 3 is the refresh's merge: the same instant, an hour earlier on the
Chicago clock. Then check against a full refresh, isolated this time:

```bash
$PY -m ridequeues.cli --data-dir data/demo-f3 lakehouse check --against-full --isolated; echo "exit code $?"
```

```text
Isolated lakehouse check against a full refresh: memory cap 4500m, RAM reserve 2g, CPU priority idle
  A Spark child: silver built anew from bronze at the versions silver's state records (wait_times 29, collection_log 29, parks 1, park_registry (none)), into data\demo-f3\lakehouse-full\silver
  Then a DuckDB child: each table compared with silver's own, partition by partition, every park and day
2026-10-23 12:08:56,211 INFO Isolated child started (its gate is process 57044)
2026-10-23 12:09:18,386 INFO Silver parks: 8 rows in 3.9 s (version 0)
2026-10-23 12:09:20,764 INFO Silver poll_log: 44865 rows in 2.3 s (version 0)
2026-10-23 12:09:36,164 INFO Silver wait_polls: 1742540 rows in 15.0 s (version 0)
2026-10-23 12:09:39,540 INFO Silver complete_polls: 44823 rows in 3.2 s (version 0)
2026-10-23 12:09:50,611 INFO Silver ride_versions: 319 rows in 10.6 s (version 0)
2026-10-23 12:10:04,146 INFO Silver wait_readings: 871380 rows in 13.2 s (version 0)
2026-10-23 12:10:04,671 INFO Isolated child ended: exit code 0, handed over
2026-10-23 12:10:04,776 INFO Isolated run waiting 30 s: memory
2026-10-23 12:10:34,838 INFO Isolated run waiting 30 s: memory
…
2026-10-23 12:18:05,766 INFO Isolated run waiting 30 s: memory
2026-10-23 12:18:35,837 INFO Isolated child started (its gate is process 35208)
2026-10-23 12:18:42,060 INFO Isolated child ended: exit code 0, succeeded
Lakehouse check of silver against a full refresh of bronze at the state's versions
  parks: 8 partitions, none differs
  poll_log: 29 partitions, none differs
  wait_polls: 29 partitions, none differs
  complete_polls: 29 partitions, none differs
  ride_versions: 4 partitions, none differs
  wait_readings: 29 partitions, none differs
Silver matches a full refresh.
{
  "run_id": "20261023T190855Z-28f3a2e6",
  "command": "check",
  …
  "status": "succeeded",
  …
  "duration_seconds": 586.421,
  …
  "isolation": {
    …
    "paused_seconds": 510.016,
    …
  }
}
exit code 0
```

While the parent waited, available RAM stayed under the cap plus the reserve:
the PC was busy with the live service and other programs (J7). Questions: the
plan lists every poll of park 6, failed ones included; why must a failed poll be
recomputed too? What would `refresh` have done had you deleted
`_state/silver_plan.json` after the stop? (The state still names `parks` version
1, and the stop left the table at 2.)

**e) Break the proof, and watch the gate.** Run the review's example and one
seed of the property test:

```bash
RQ_REFRESH_SEEDS=1 $PY -m pytest tests/test_lakehouse_refresh.py -q -p no:cacheprovider \
  -k "one_version_then_two or every_incremental"
```

```text
..                                                                       [100%]
2 passed, 14 deselected in 335.73s (0:05:35)
```

(Recorded again after the 3c-A review, whose generator draws other changes for
seed 0; the first run took ten and a half minutes, beside programs that left
little RAM free.) Now drop B from the
dirty readings. In `_Work._reading_keys` in
[refresh.py](../src/ridequeues/lakehouse/refresh.py), comment out the line that
adds the marked readings:

```python
                # keys = keys.unionByName(moved.select(*READING))
```

Run the same two tests again (`-rN` leaves out pytest's short summary):

```bash
RQ_REFRESH_SEEDS=1 $PY -m pytest tests/test_lakehouse_refresh.py -q -rN -p no:cacheprovider \
  -k "one_version_then_two or every_incremental"
```

```text
FF                                                                       [100%]
================================== FAILURES ===================================
___________ test_every_incremental_refresh_equals_a_full_refresh[0] ___________
…
>           assert differences(spark, settings, tmp_path / "full") == {}, (seed, changes)
E           AssertionError: (0, [['empty_poll'], ['late_ride'], ['flip', 'disappear', 'null_name'], ['replay', 'stuck_late_poll']])
E           assert {'wait_readin...4', 1, ...)]}} == {}
E
E             Left contains 1 more item:
E             {'wait_readings': {'only_full': [('29c3b723deb8dd4eadd645c6fcb032f7',
E                                               'c9745a699d309f175bd61bdb94614355',
E                                               2,
E                                               5,
E                                               'Ride 5',...
E
E             ...Full output truncated (287 lines hidden), use '-vv' to show

tests\test_lakehouse_refresh.py:1079: AssertionError
…
____________ test_a_reading_held_by_one_version_then_two_then_one _____________
…
>           assert differences(spark, settings, tmp_path / "full") == {}
E           AssertionError: assert {'wait_readin...ne, 1, ...)]}} == {}
E
E             Left contains 1 more item:
E             {'wait_readings': {'only_full': [('01b1cebb29b9ae45106fc673fdf4b887',
E                                               '6163ebd6037d8fa7e24c7a6b93487985',
E                                               1,
E                                               7,
E                                               None,...
E
E             ...Full output truncated (27 lines hidden), use '-vv' to show

tests\test_lakehouse_refresh.py:1217: AssertionError
…
2 failed, 14 deselected in 307.35s (0:05:07)
```

Both fail on `wait_readings`, with rows only the full refresh has: readings
whose rows changed though no dirty poll carries them, which only B finds. The
property test names its seed and the changes so far: seed 0 failed after its
fourth bronze change (a replayed file, and a poll from days before the park's
first on readings stuck since), the first whose effect only B could find; the
change before it had failed or completed a poll again (a completeness flip),
stopped listing a ride and listed one without a name. (The first run, with the
generator before the review, failed at its fourth change too: then a poll
missing a ride, a ride listed twice and a replay.) Undo
the edit (`git checkout -- src/ridequeues/lakehouse/refresh.py`) and check that
`git status` is clean. Then remove the exercises' data:

```bash
rm -rf data/demo-f3 data/f3-toy
```

Questions: which of the property test's kinds of change need B, and which only
A? Would dropping the refinement instead (marking each changed version whole)
fail the gate?

<details>
<summary>Dropping the refinement</summary>

The comparisons with a full refresh would still pass. Marking each changed
version whole marks a superset of the readings that can change, and
recomputing a reading that did not change gives back the row it had: the
refinement saves work, not correctness. The cost shows in the run record
instead, as more rows deleted and inserted in `wait_readings` and more days in
its `MERGE` predicate.

</details>

---

## Part G: Equivalence testing and chispa

### G1. The edge-case dataset is the gate

The demo is a smoke test, not proof: it has no `NULL`s, no sub-second times, no
duplicate listings, no future sources, no collisions or conflicts, no registry
rows and one UTC offset per park (Part F's exercise c shows the consequence).
So the gate is a hand-built raw dataset,
[tests/lakehouse_fixtures.py](../tests/lakehouse_fixtures.py), written with the
collector's own writers into a temporary folder. It holds every case where a
translation goes wrong (spec Section 6): `NULL` tie-breaks, a ride listed twice
with different lands, times ending `.120000` and `.000001`, sources 4:59 and
5:01 ahead, ages of 1,200 and 1,201 seconds, a missing source time seen in
several polls, one ride id in two parks, conflicting waits, New York's repeated
01:30 on 2026-11-01, a `+05:30` zone, a registry row changing a zone, two
complete polls at the same time, a replayed file, and incomplete and failed
polls. The real dbt pipeline (`build_warehouse`) builds it; bronze and silver
run on the same files; every silver table must then equal its dbt relation.

### G2. How the comparison works

[equivalence.py](../src/ridequeues/lakehouse/equivalence.py) compares one silver
table with its dbt relation the way a careful reviewer would by hand, in DuckDB:

1. Open DuckDB with `TimeZone` UTC, two threads and a memory limit (the live PC
   comes first), attach the published warehouse read-only, and read silver with
   `delta_scan`.
2. Map dbt's types to silver's (spec Section 3): `TIME` becomes
   `strftime(DATE '2000-01-01' + local_time, '%H:%M:%S.%f')` text, both sides'
   integers become `BIGINT`, the rest compares as it is. `DOUBLE`s are compared
   exactly: silver computes each one as dbt does, with no sums whose order
   could change the last digit.
3. Run `EXCEPT ALL` both ways: silver minus dbt, then dbt minus silver.
   `EXCEPT ALL` subtracts multisets, so a row silver holds twice and dbt once is
   left over once. Both results empty means the tables are equal.
4. For the two tables with dbt's open orderings (F3), first find the tied groups
   in dbt's raw tables, ranked with dbt's own `ORDER BY`, and compare those
   groups only on their keys, the tie-break columns and the columns every
   candidate shares. Only a key with two or more raw rows can tie, so only
   those keys' rows are ranked: the rows whose `hash()` of the keys at least
   two raw rows share. That gives exactly the groups that ranking every row
   gives: equal keys hash alike, NULLs included; `rank()` works key by key; and
   a collision only brings in a key of one row, which never ties. On the live
   warehouse, ranking every row meant sorting about 45 million raw wait rows
   (K8, decision B18).

`compare()` returns the counts, up to 20 sample rows per side and the number of
tied groups; `Difference.report()` turns them into text, per key and column, and
`assert_equivalent()` raises that text as an `AssertionError`. Module 3b's live
check will reuse it on tables of millions of rows.

### G3. chispa

[chispa](https://github.com/MrPowers/chispa) is a small library for testing
PySpark code: it compares DataFrames or columns and, when they differ, prints
the rows side by side with the differing values marked. The rules tests build
inputs with SQL `VALUES` (so no Python worker starts), add the helper's result
and an `expected_` column, and call `assert_column_equality` (through
`_assert_columns` in [test_lakehouse_rules.py](../tests/test_lakehouse_rules.py)).
`assert_df_equality` compares whole DataFrames, optionally ignoring row order.
On a mismatch chispa raises its own `ColumnsNotEqualError` or
`DataFramesNotEqualError`; they are not `AssertionError`s, but pytest fails the
test all the same.

### G4. The test files

| File | Proves | Spark |
| --- | --- | --- |
| `test_lakehouse_jars.py` | The three pins, downloads that verify or fail cleanly, `lakehouse setup` | no |
| `test_lakehouse_spark.py` | The session factory; Delta write, `MERGE`, `OPTIMIZE`, `VACUUM`; DuckDB reads; streaming exactly-once; 25 commits write a Delta checkpoint and 25 micro-batches compact the source log (the Windows durability tests) | yes |
| `test_lakehouse_layout.py` | Paths under 240 characters, the lock, run records, source registry and globs | partly |
| `test_lakehouse_bronze.py` | Exactly-once, new files, metadata columns, sealing, reopening, a failing day, bounded backfills, an interrupted run, files per day | yes |
| `test_lakehouse_equivalence.py` | The edge-case dataset covers every case; the harness accepts dbt against itself and reports a changed row; the time-zone databases agree | yes |
| `test_lakehouse_rules.py` | Each rule of F3 on hand-made rows | yes |
| `test_lakehouse_silver.py` | Every silver table equals dbt on the edge cases and on a small demo; unique keys; one commit per table | yes |
| `test_lakehouse_cli.py` | Every command, exit codes, reset's moves, the memory sampler | partly |

Spark tests carry the `spark` marker and share one session for the whole pytest
run (`tests/conftest.py`), because a JVM takes seconds to start and keeps its
settings for the life of the process. Tests that build a dbt warehouse also
carry `integration`. In CI, the Linux `spark` job and the Windows
`spark-windows` job run `pytest -m spark` with `RQ_REQUIRE=spark`, so a missing
PySpark fails the job instead of skipping its tests. The Linux job runs on every
change; the Windows one, in its own workflow (`spark-windows.yml`, 50 to 75
minutes at twice the cost), only when the lakehouse code, its tests or the
dependencies change, or by hand.

### G5. Exercises

**a) Compare the demo's silver with dbt, then break one row.** Save as
`lab_g_compare.py`:

```python
"""Part G, exercise a: compare each demo silver table with dbt, then break one row on purpose."""

import tempfile
from pathlib import Path

from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.equivalence import TABLES, compare
from ridequeues.lakehouse.silver import write_table
from ridequeues.lakehouse.spark import get_spark
from ridequeues.warehouse import published_database

settings = Settings(data_dir=Path("data/demo"))
warehouse = published_database(settings)  # the dbt build the dashboard reads
silver = settings.lakehouse_dir / "silver"
print("dbt warehouse:", warehouse.name)
for table in TABLES:
    difference = compare(silver, warehouse, table)
    print(
        f"{table} vs {difference.relation}: {difference.only_in_silver.count} only in silver, "
        f"{difference.only_in_dbt.count} only in dbt, {difference.tied_groups} tied groups"
    )

spark = get_spark(settings)
with tempfile.TemporaryDirectory(prefix="rq-wrong-", ignore_cleanup_errors=True) as scratch:
    parks = spark.read.format("delta").load((silver / "parks").absolute().as_posix())
    one_wrong = F.when(F.col("park_id") == 160, F.lit("Asia/Tokyo")).otherwise(F.col("timezone"))
    write_table(parks.withColumn("timezone", one_wrong), Path(scratch) / "parks")
    print(compare(Path(scratch), warehouse, "parks").report())
```

```bash
$PY $LAB/lab_g_compare.py
```

```text
dbt warehouse: 20261022T074242_14ff5a18.duckdb
parks vs stg_parks: 0 only in silver, 0 only in dbt, 0 tied groups
poll_log vs stg_collection_log: 0 only in silver, 0 only in dbt, 0 tied groups
wait_polls vs stg_wait_times: 0 only in silver, 0 only in dbt, 0 tied groups
complete_polls vs int_complete_polls: 0 only in silver, 0 only in dbt, 0 tied groups
wait_readings vs fact_wait_observation: 0 only in silver, 0 only in dbt, 0 tied groups
silver parks differs from dbt stg_parks: 1 row only in silver, 1 row only in dbt
  park_id=160
    timezone: silver 'Asia/Tokyo', dbt 'Europe/Berlin'
```

Questions: one wrong value made a row on each side; why both? Silver
`wait_polls` was Z-ordered in part C; why did that change nothing here? The
warehouse was built at 07:42 and silver after 23:00; what makes the comparison
fair anyway, and what would break it?

**b) Read a chispa failure.** Save as `lab_g_chispa.py`:

```python
"""Part G, exercise b: what a chispa failure looks like."""

import re
from pathlib import Path

from chispa import assert_df_equality
from chispa.dataframe_comparer import DataFramesNotEqualError
from pyspark.sql import Window
from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.rules import order_nulls_last
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo")))
# Ride 721 of the edge-case dataset: listed twice in one poll, once without a name.
rows = spark.sql(
    "SELECT * FROM VALUES (721, 'Named', 5), (721, NULL, 6), (722, 'Gamma', 7) "
    "AS t(ride_id, ride_name, wait_minutes)"
)


def keep_first(*order):
    """Each ride's first row in ``order``, as a dbt row_number() = 1."""
    window = Window.partitionBy("ride_id").orderBy(*order)
    return rows.withColumn("_n", F.row_number().over(window)).where("_n = 1").drop("_n")


expected = keep_first(*order_nulls_last("ride_name"))  # dbt's choice: NULLs last
actual = keep_first("ride_name")  # Spark's default: NULLs first when ascending
try:
    assert_df_equality(actual, expected, ignore_row_order=True)
    print("equal")
except DataFramesNotEqualError as error:  # chispa's own error, not an AssertionError
    print(re.sub(r"\x1b\[[0-9;]*m", "", str(error)))  # chispa colours the rows; drop that
```

```bash
$PY $LAB/lab_g_chispa.py
```

```text

+----------------------------------------------+----------------------------------------------+
|                     df1                      |                     df2                      |
+----------------------------------------------+----------------------------------------------+
| ride_id=721, ride_name=None, wait_minutes=6  | ride_id=721, ride_name=Named, wait_minutes=5 |
| ride_id=722, ride_name=Gamma, wait_minutes=7 | ride_id=722, ride_name=Gamma, wait_minutes=7 |
+----------------------------------------------+----------------------------------------------+
```

In a terminal chispa colours the differing values red. Questions: which of
part F's exercise c lines is this same mistake? Why does the second row match?

**c) Run the rules and silver tests.** One Spark session serves the whole run:

```bash
$PY -m pytest tests/test_lakehouse_rules.py tests/test_lakehouse_silver.py -q
```

```text
.......................                                                  [100%]
23 passed in 76.21s (0:01:16)
```

Then break rule 1 on purpose: in `src/ridequeues/lakehouse/rules.py`, change
`column.asc_nulls_last()` in `order_nulls_last` to `column.asc()` (Spark's
default, NULLs first) and run the same command:

```text
…
E           AssertionError: silver parks differs from dbt stg_parks: 2 rows only in silver, 2 rows only in dbt
E             park_id=603
E               park_name: silver NULL, dbt 'Kolkata park'
…
E             park_id=604
E               park_name: silver 'Source park', dbt 'Reviewed park'
…
E           AssertionError: silver wait_polls differs from dbt stg_wait_times: 1 row only in silver, 1 row only in dbt
…
E             cycle_id='c060', park_id=601, ride_id=721
E               ride_name: silver NULL, dbt 'Named'
E               wait_minutes: silver 6, dbt 5
…
E           AssertionError: silver complete_polls differs from dbt int_complete_polls: 2 rows only in silver, 2 rows only in dbt
E             cycle_id='c005', park_id=605
E               poll_sequence: silver 2, dbt 1
E             cycle_id='c010', park_id=605
E               poll_sequence: silver 1, dbt 2
…
FAILED tests/test_lakehouse_rules.py::test_order_nulls_last_sorts_nulls_last_both_ways
FAILED tests/test_lakehouse_silver.py::test_silver_matches_dbt[parks-0] - Ass...
FAILED tests/test_lakehouse_silver.py::test_silver_matches_dbt[wait_polls-1]
FAILED tests/test_lakehouse_silver.py::test_silver_matches_dbt[complete_polls-0]
FAILED tests/test_lakehouse_silver.py::test_silver_matches_dbt[wait_readings-0]
5 failed, 18 passed in 109.21s (0:01:49)
```

Undo it with `git restore src/ridequeues/lakehouse/rules.py` (`git diff` then
shows nothing). Questions: the `parks` failure shows park 604 named
"Source park", the catalogue's name, instead of the registry's "Reviewed park";
what did the NULLs-first sort pick in the registry for that to happen? Park
605's two complete polls swapped their `poll_sequence`; which of them has a
`NULL` in a sort key? `test_demo_silver_matches_dbt` still passed: why?

---

## Part H: Operating it

### H1. The commands

| Command | Does | Writes |
| --- | --- | --- |
| `ridequeues lakehouse setup` | Download and verify the three jars and install DuckDB's `delta` extension (C5); print the versions | the jar and DuckDB extension folders |
| `ridequeues lakehouse bronze [--dataset X] [--since D] [--until D] [--max-days N] [--reopen D]` | Bronze ingestion of the nine datasets (part D); the JSON evidence (part E) only when named, `--dataset evidence` or `--dataset enrichment_evidence` | yes |
| `ridequeues lakehouse silver` | Full refresh of the silver tables: five in 3a (part F), six in 3b (part F2); since 3c-A it also records silver's state and release (F3.9) | yes |
| `ridequeues lakehouse run` | Bronze for the nine datasets (no evidence), then silver, even when a bronze day failed (spec D18) | yes |
| `ridequeues lakehouse refresh [--full]` (3c-A) | Bronze for the nine datasets (no evidence), then silver brought up to date incrementally, or rebuilt when its state cannot be trusted or with `--full` (part F3) | yes |
| `ridequeues lakehouse status` | Per table: version, rows, files, bytes, bytes `VACUUM` would delete, bytes on disk; sealed days; the lock's holder; the last run | no |
| `ridequeues lakehouse check` | The problems in H4, and the evidence's in E6 | no |
| `ridequeues lakehouse maintain` | `OPTIMIZE` each newly sealed day once, then `VACUUM` with the 7-day retention | yes |
| `ridequeues lakehouse reset --layer bronze\|silver [--dataset X] [--dry-run]` | Remove tables with their checkpoints and seals (D6); since 3c-A either layer also removes silver's state, a stored plan and `_ckpt/s`, and a silver reset the release (F3.9) | yes, unless `--dry-run` |
| `ridequeues lakehouse pilot [--day D]` (3b) | Time one sealed day per busy dataset, the small ones and silver in a scratch lakehouse (J9) | its own `lakehouse-pilot/` |
| `ridequeues lakehouse check --against-warehouse [--parks ID ...] [--since D]` (3b) | Silver against the published warehouse, on exactly its inputs (part K) | its own `lakehouse-check/` |
| `ridequeues lakehouse check --against-full [--parks ID ...] [--since D]` (3c-A) | Silver against a scratch full refresh of bronze at the versions silver's state records (F3.10) | its own `lakehouse-full/` |

In 3b, `bronze`, `silver`, `run`, `pilot` and `check --against-warehouse` also
take `--isolated`, `--live` and `--max-minutes N` (part J), and so do 3c-A's
`refresh` and `check --against-full`. Every command prints
one JSON document on standard output. The exit code is 0 for success, 1 when the
run recorded an error or `check` found a problem, 2 when another command holds
the writer lock, and (3b) 3 when an isolated run stopped before its plan was
done (J7). Every command but `setup` refuses a
dataset without `demo.json` with exit 1 and no JSON, before it starts anything
(H7 says why). Two notes on Windows: PySpark ends
the JVM at exit with `taskkill`, which would print "SUCCESS: The process with
PID ..." after the JSON, so the commands point standard output at the null
device just before; and when `maintain`'s `VACUUM` deletes files, Delta prints
"Deleted N files and directories ..." from the JVM before the JSON.

### H2. One writer at a time

A command that writes takes the lakehouse's writer lock, `writer.lock`, and
writes `writer.owner.json` (process id, command, start time) beside it. The lock
never waits: a second writer prints who holds it and exits with code 2 at once,
before starting Spark. One writer, because on Windows `LocalLogStore` makes a
Delta commit atomic only inside one JVM, and two queries sharing a checkpoint
would corrupt it. `status`, `check` and `reset --dry-run` only read, so they take
no lock and can run beside a writer (spec D19). Scripts that write, like part C's
Z-order exercise, should take the lock the same way (`layout.writer_lock`).

### H3. Run records

Every writing command saves `_runs/<run_id>.json`: when it started (with status
`running`) and again when it ends (`succeeded`, `failed` or `interrupted`). The
run id is the UTC start time plus 8 random hex digits, so the records sort in
time order. A record holds the arguments, timings per step, counts (rows per
table and day, days sealed and reopened, silver versions, files compacted and
vacuumed), errors (a failing bronze day is recorded and skipped, and the run
goes on) and `peak_rss_bytes`: the most memory the JVM and its child processes
held, sampled every 2 seconds with `psutil`. `status` shows the newest record.
A command killed hard (its window closed, `taskkill /f`) never gets to remove
`writer.owner.json` or finish its record, though the operating system releases
the lock; `status` then marks `writer` and the `running` record
`"stale": true`, because no live process with that id took the lock.

### H4. What `check` looks for

| Problem | Meaning | What to do |
| --- | --- | --- |
| `not_in_bronze` | An open day has a raw file with rows that bronze lacks | `lakehouse bronze` |
| `missing_from_raw` | An open day's bronze rows name a file no longer in raw | Find out why; reset to drop the rows |
| `unreadable_raw_file` | A raw file is not readable Parquet | Repair or move the file |
| `raw_changed_since_seal` | A sealed day's raw file count differs from its seal | A file arrived: `--reopen`. A file left: see below |
| `seal_mismatch` | A seal's rows or files differ from the table | Reset the table |
| `checkpoint_missing` | Bronze has a day's rows but not its checkpoint | Reset the table (a new query would ingest the day again, so bronze refuses the day) |
| `duplicate_rows` | A raw file's rows landed more than once on a day, sealed or not (a repeated `_source_row`) | Reset the table |
| `orphaned_state` | Checkpoints or seals remain without their table | Reset the table |
| `raw_root_changed` | The table's checkpoints remember raw under another folder (the dataset moved), so bronze refuses to run (D3) | Put raw back, or reset the table |
| `duplicate_keys` | A silver key has more than one row | A silver bug: compare with dbt |
| `duckdb_unreadable`, `duckdb_mismatch` | DuckDB cannot read a table, or counts other rows than Spark | Look at the table's protocol and log |
| `duckdb_unavailable` | DuckDB cannot load its `delta` extension (C5) | Run `lakehouse setup`, which installs it |

The empty raw files the collector writes for a poll with no rides land no rows,
so `check` allows them to be absent from bronze. The JSON evidence has five
problems of its own, `evidence_checksum_mismatch` to `missing_evidence` (E6).

**A gap found while writing this walkthrough** (D7 exercise d): when a raw file
*leaves* a sealed day, `raw_changed_since_seal` still suggests `--reopen`. A
reopen cannot remove the file's rows, reseals the day with the new file count,
and `check` then passes although bronze holds rows no raw file has (the seal
then records more `distinct_source_files` than `files`). Whether bronze should
keep such rows depends on why the file left: by mistake, as in the exercise, or
by a future raw retention, when bronze may be the only copy (spec Section 8).
Until that is decided, reset after any file leaves. Proposed for the owner's
review: have `check` flag a seal whose distinct source files exceed its files,
and word the hint by direction.

### H5. Maintenance

`lakehouse maintain` compacts each bronze day once, after it is sealed:
`OPTIMIZE ... WHERE _source_day = '<day>'`, so the cost per run stays one day's
worth however long the history grows. `_state/optimized.json` remembers each
day's seal time, so a reopened and resealed day is compacted again. Small
datasets are never sealed, so never optimized. Then it runs `VACUUM` with the
default 7-day retention on every table whose dry run lists files, which skips
needless commits (on Windows a `VACUUM` with nothing to delete still writes
`VACUUM START` and `VACUUM END`). Nothing in 3a runs it on a schedule.

### H6. Disk and memory

Measured on the 28-day demo (exercise c below), after part C's two silver builds
and its Z-order:

| Folder | Size |
| --- | --- |
| `raw/` (input) | 4.4 MB |
| `lakehouse/bronze/` | 8.4 MB |
| `lakehouse/silver/` | 101 MB (three versions of `wait_polls`, two of the others) |
| `lakehouse/_ckpt/` | 825 KB |
| `lakehouse/_state/`, `_runs/` | 64 KB, 48 KB |

Silver's current versions alone are about 51 MB against bronze's 6.3 MB: the
demo's raw files compress very well, and `wait_readings` holds an
`observation_key`, an MD5 text of 32 hex characters per reading that does not
compress. In the current `wait_readings` files that one column is 27.1 MiB of
36.2 MiB. The spec's live estimate ("silver similar" to bronze's 1.3 GB) should
be re-measured in the 3b pilot.

Peak memory of the Spark process tree with the default `2g` heap: 2.61 GiB for
the first `run`, 2.24 GiB for a `silver` run, 1.22 GiB for `maintain` and 0.39
GiB for a bronze run with nothing new. The JVM uses memory beyond its heap.
These settings limit Spark but do not cap it; part J adds the hard cap (a
Windows job object) and the low process priorities a live run needs.

### H7. What not to do yet

3a has no live rollout. Never run a lakehouse command on the live dataset, and
remember that leaving out `--data-dir` in the main checkout targets it: the
default is `RQ_DATA_DIR` or `data/live`. So every command but `setup` refuses a
dataset without `demo.json` (exit 1, before it starts anything), and every hint
`check` prints names its dataset with `--data-dir`. A first live run would list
over a million files, compete with the collector and the daily dbt build for
memory, and has no hard memory cap; part 3b adds the cap and `--live`, the one
way past the refusal (J8), which refuses unless PR #6 is in the checkout it
runs from (PR #6 is in the main checkout, and live, since 2026-10-24). After
the owner's review and merge, the only live steps of 3a were syncing the
environment and `lakehouse setup`, with the service quiesced (spec Section
11), done on 2026-10-24. The pilot, the backfill and the live check are 3b's,
each with the owner's go-ahead (3b spec Section 10); nothing schedules them.

### H8. Exercises

**a) Status and check.**

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse status
$PY -m ridequeues.cli --data-dir data/demo lakehouse check; echo "exit code $?"
```

```text
{
  "lakehouse": "data\\demo\\lakehouse",
  "writer": null,
  "bronze": {
    "wait_times": {
      "exists": true,
      "version": 28,
      "rows": 1742492,
      "files": 29,
      "bytes": 5764157,
      "vacuum_files": 0,
      "vacuum_bytes": 0,
      "disk_bytes": 6762365,
      "sealed_days": {
        "count": 26,
        "ranges": [
          "2026-09-24 to 2026-10-19"
        ]
      }
    },
    …
    "park_registry": {
      "exists": false
    }
  },
  "silver": {
    …
    "wait_polls": {
      "exists": true,
      "version": 2,
      "rows": 1742492,
      "files": 7,
      "bytes": 12244558,
      "vacuum_files": 0,
      "vacuum_bytes": 0,
      "disk_bytes": 27310257
    },
    …
  },
  "last_run": {
    "run_id": "20261022T235918Z-c7a40db9",
    "command": "bronze",
    …
  }
}
{
  "ok": true,
  "problems": [],
  "tables": {
    "bronze.wait_times": {
      "rows": 1742492,
      "duckdb_rows": 1742492
    },
    …
    "silver.wait_readings": {
      "rows": 871380,
      "duckdb_rows": 871380
    }
  }
}
exit code 0
```

`status` took 24 s and `check` 19 s here, mostly starting Spark and reading every
table. Questions: why is `last_run` the bronze re-ingest of part D and not this
`status` or the previous `check`? `wait_polls` holds 12.2 MB in its current
version but 27.3 MB on disk; what are the other 15 MB, and when may `VACUUM`
delete them?

**b) Try to write while another command holds the lock.** Save as
`lab_h_hold.py`:

```python
"""Part H, exercise b: hold the lakehouse's writer lock for a while, as a long command would."""

import sys
import time
from pathlib import Path

from ridequeues.config import Settings
from ridequeues.lakehouse.layout import Lakehouse, writer_lock

seconds = int(sys.argv[1]) if len(sys.argv) > 1 else 60
with writer_lock(Lakehouse(Settings(data_dir=Path("data/demo"))), "walkthrough: holding the lock"):
    print(f"holding the writer lock for {seconds} s", flush=True)
    time.sleep(seconds)
print("released", flush=True)
```

```bash
$PY $LAB/lab_h_hold.py 30 &
sleep 5   # time for it to take the lock
ls data/demo/lakehouse
$PY -m ridequeues.cli --data-dir data/demo lakehouse silver; echo "exit code $?"
wait      # until the holder lets go
ls data/demo/lakehouse
```

```text
holding the writer lock for 30 s
_ckpt
_runs
_spark
_state
bronze
silver
writer.lock
writer.owner.json
Another lakehouse command is writing to data\demo\lakehouse (owner: {"pid": 33144, "command": "walkthrough: holding the lock", "started_at": "2026-10-23T00:16:30.413373+00:00"}); run this command again when it has finished
exit code 2
released
_ckpt
_runs
_spark
_state
bronze
silver
```

The refusal came after about a second, with no JVM started. Questions: why
does the lock not wait for the holder instead? Does the refused `silver` leave
a run record? Would `lakehouse status` have run while the lock was held?

**c) Run records and disk.** Save as `lab_h_runs.py`:

```python
"""Part H, exercise c: one line per run record, oldest first."""

import json
from pathlib import Path

for path in sorted(Path("data/demo/lakehouse/_runs").glob("*.json")):
    run = json.loads(path.read_text(encoding="utf-8"))
    peak = run["peak_rss_bytes"]
    memory = "no JVM" if peak is None else f"{peak / 2**30:.2f} GiB"
    print(
        f"{run['run_id']}  {run['command']:8} {run['status']:9} "
        f"{run['duration_seconds']:6.1f} s  {memory:9}  {len(run['errors'])} errors"
    )
```

```bash
$PY $LAB/lab_h_runs.py
du -sh data/demo/lakehouse/*
du -sh data/demo/lakehouse data/demo/raw data/demo/compacted data/demo/warehouse
```

```text
20261022T234933Z-40984312  run      succeeded   99.6 s  2.61 GiB   0 errors
20261022T235155Z-c866a490  silver   succeeded   35.9 s  2.24 GiB   0 errors
20261022T235412Z-4c44bcd7  bronze   succeeded    8.1 s  0.39 GiB   0 errors
20261022T235503Z-631fb3eb  bronze   succeeded    7.7 s  0.48 GiB   0 errors
20261022T235545Z-c7c0b468  bronze   succeeded   13.7 s  1.17 GiB   0 errors
20261022T235640Z-02a9303f  maintain succeeded   26.9 s  1.22 GiB   0 errors
20261022T235805Z-295c868c  bronze   succeeded   15.6 s  0.66 GiB   0 errors
20261022T235917Z-fc608e99  reset    succeeded    0.1 s  no JVM     0 errors
20261022T235918Z-c7a40db9  bronze   succeeded   97.1 s  1.10 GiB   0 errors
825K	data/demo/lakehouse/_ckpt
48K	data/demo/lakehouse/_runs
0	data/demo/lakehouse/_spark
64K	data/demo/lakehouse/_state
8.4M	data/demo/lakehouse/bronze
101M	data/demo/lakehouse/silver
110M	data/demo/lakehouse
4.4M	data/demo/raw
1.8M	data/demo/compacted
429M	data/demo/warehouse
```

Questions: match each record to the exercise that made it; which two read the
late copy? Why does the refused `silver` of exercise b have no record? The dbt
warehouse folder is four times the size of the lakehouse; what does it keep
that the lakehouse does not?

---

## Part J: Running beside the live service

Part 3b's main job is to make a lakehouse run safe on the PC that runs the live
service. Parts A to H ran Spark as an ordinary process; this part caps its
memory, lowers its priorities, and makes it stop and resume instead of
crowding the service. The code is in
[isolation.py](../src/ridequeues/lakehouse/isolation.py),
[guards.py](../src/ridequeues/lakehouse/guards.py),
[supervisor.py](../src/ridequeues/lakehouse/supervisor.py) and
[pilot.py](../src/ridequeues/lakehouse/pilot.py).

### J1. What can go wrong

The PC has 32 GB of RAM. The live service polls the parks every five minutes,
serves the dashboard and the API, and builds the warehouse with dbt; its daily
**tested build** (dbt's models plus their tests) alone commits about 27 GB. A
Spark run commits about 3.5 GB. Two words matter from here on. A process's
**committed** memory is what Windows has promised to back, with RAM or with the
page file; its **working set** (or resident memory) is what it holds in RAM at
this moment. When the promises outgrow RAM, Windows moves pages nobody used
lately to the page file on disk, and a process that touches them waits for the
disk. The collector can then miss a poll, and a missed poll cannot be
recovered.

Two measurements from 2026-10-23 shaped the design. The service's processes
run at the defaults of the scheduled task that starts them: CPU priority class
below normal, I/O priority low, memory priority 2. A process started from a
terminal gets normal, normal and 5, so an interactive Spark run wins every
contest against the service, and when RAM runs short Windows takes the
service's pages first. And a JVM gives back little of the memory it has grown
(J5).

So an isolated run must never commit more than a cap, lose every contest for
CPU, disk and RAM, never outlive whoever started it, and stop, rather than
wait, when memory runs short or the tested build starts.

### J2. Job objects

A **job object** is a Windows kernel object that groups processes and applies
limits to the whole group. Two of its limits do the work:

- `JOB_OBJECT_LIMIT_JOB_MEMORY` caps the memory all its processes commit
  together (`RQ_LAKEHOUSE_MEMORY_LIMIT`, default `4500m`). An allocation past
  the cap fails inside the process that asked for it: Python raises
  `MemoryError`, and the JVM aborts. Nothing outside the job is pushed to the
  page file. The job's `PeakJobMemoryUsed` reports the most the group ever
  committed.
- `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` ends every process in the job when the
  last handle to the job closes. Only the parent holds one (it is not
  inheritable), and the kernel closes it when the parent exits, however it
  exits, so the tree cannot outlive its parent.

A process stays in its job for life, and every process it starts is born in it;
no breakaway flag is set, so none can leave. Linux has no job objects: there the
child only gets a higher `nice` value (a lower CPU priority) and no cap.

### J3. The gate and the launcher race

A process is put in its parent's job only when it is created: a child started
before its parent joined a job stays outside it. The venv's `python.exe` starts
such a child almost at once. It is a small **launcher** that starts the real
interpreter (the one under the base Python installation) about 12 ms after it
starts itself. Assign the launcher any later than that, and the real
interpreter, the JVM it starts and Spark's Python workers all escape the cap (the review's probe: 5
escapes in 5 tries at 20 ms; exercise c repeats it).

The fix is a **gate**, the same one the live service's supervisor uses for its
workers (`service._WindowsJobProcess`; [isolation.py](../src/ridequeues/lakehouse/isolation.py)
copies it, so the service's code stays untouched):

1. The parent starts the **base** interpreter (`Path(sys.base_prefix) /
   "python.exe"`, not a launcher) with `-I -S` (ignore `PYTHON*` variables and
   skip the `site` module, so nothing else runs first) on a few lines that wait
   to read one byte:

   ```python
   _GATE = (
       "import sys; "
       "token=sys.stdin.buffer.read(1); "
       'sys.exit(125) if token != b"R" else None; '
       "import subprocess; "
       "sys.exit(subprocess.call(sys.argv[1:]))"
   )
   ```

2. While the gate waits, the parent lowers its priorities (J4) and assigns it
   to the job.
3. The parent writes the byte. The gate starts the real command,
   `.venv\Scripts\python.exe -m ridequeues.cli --data-dir <dataset> lakehouse
   <command> --isolated --as-child <run id>` (`--live` in place of
   `--isolated` for a live run), which is born in the job with the low
   priorities, as is everything it starts. The child reads everything else, its
   units included, from the run's journal (J5).

The order inside step 2 matters too. The gate starts with `CREATE_NO_WINDOW`,
which gives it a hidden console, and the console's host process, `conhost.exe`,
starts while the gate starts up and takes the gate's job and priorities as they
are at that moment. With the priorities set first, nothing can join the job at
the default priorities (plan T1).

### J4. Priority classes and memory priority

Windows has three separate priorities, and a process inherits each from its
parent when it is created:

| Priority | Decides | Values | Live service | Isolated child |
| --- | --- | --- | --- | --- |
| CPU priority class | Who runs when the cores are busy | idle, below normal, normal, above normal, high | below normal | **idle** (`RQ_LAKEHOUSE_CPU`) |
| I/O priority | Whose disk reads and writes go first | very low, low, normal, high | low | **very low** |
| Memory priority | Whose pages Windows trims first when RAM runs short | 1 (very low) to 5 (normal) | 2 | **1** |

Each of the child's is strictly below the service's (decision E2): a tie would
let Spark compete as an equal. Memory priority matters most here: "pages with
lower memory priority are trimmed before pages with higher memory priority"
(Microsoft's documentation of `MEMORY_PRIORITY_INFORMATION`). psutil sets the
first two; the third needs kernel32's `SetProcessInformation` with
`ProcessMemoryPriority`, called through `ctypes`. An idle-class child gets only
the CPU time nobody else wants. If the pilot shows that idle starves Spark,
`RQ_LAKEHOUSE_CPU=below_normal` raises it one class, to a tie with the service
on CPU only.

### J5. Why a paused JVM keeps its memory

The first design paused a run in place when memory ran short. The JVM's default
garbage collector, **G1**, grows the heap as a job needs it and gives little of
it back afterwards, so a paused JVM keeps every gigabyte it grew (the review's
probe: 2,199 MB committed through 40 s of idling, 79 MB after `System.gc()`;
exercise e). A waiting child would hold its memory while it waits.

So the guards **stop and restart** (decision E4): the child finishes the unit
it is on and exits, the parent (which never starts a JVM) waits, and a new
child carries on. A **unit** is one bronze day of a busy source, one small
source, or one silver table. The run's plan is fixed when the run starts and
written to `_runs/<run_id>.journal`, one JSON object per line; each child
appends every unit it finishes, and the next child runs only what is left, in
the plan's order. Bronze alone could resume from its checkpoints and seals, but
silver is a full refresh with neither: without the journal each new child would
rebuild every silver table and, under steady pressure, might never finish. A
later child builds the remaining silver tables on the ones an earlier child
wrote. That stays consistent because bronze comes first in the plan: once silver
has begun, no bronze unit is left to change bronze (plan T3). Part 3c adds that
the code must not change between them either: each silver commit records the
fingerprint it ran under, and a child that would finish silver on tables of
another fingerprint records no state (F3.9).

### J6. `-Xms`: fail at the start, not mid-run

At the cap the JVM does not throw an `OutOfMemoryError` a program could catch:
it aborts with a fatal error that blames the page file and writes a crash
report, `hs_err_pid<pid>.log`. To make a cap that is too small fail at once
rather than an hour into a backfill, a child's JVM gets these options
(`get_spark(child=True)` in [spark.py](../src/ridequeues/lakehouse/spark.py)):

| Option | Effect |
| --- | --- |
| `-Xms2g`, equal to the heap's maximum (`RQ_SPARK_DRIVER_MEMORY`) | The whole heap is committed at the start, so a cap too small for it fails within seconds |
| `-XX:MaxMetaspaceSize=256m` | Bounds the class metadata |
| `-XX:ReservedCodeCacheSize=128m` | Bounds the compiled code |
| `-XX:MaxDirectMemorySize=256m` | Bounds the buffers outside the heap |
| `-XX:ErrorFile=<lakehouse>/_runs/hs_err_pid%p.log` and `-XX:ReplayDataFile=...` | Crash files go to `_runs/`, not the working folder |

With a 2 GB heap the whole tree peaked at about 3.5 GB committed (the JVM about
2.8 GB, the Python driver about 690 MB, each Python worker about 85 MB), hence
the default cap of 4,500 MB. Metaspace has the least headroom (191 of 256 MB in
plan T2's run): past its bound a run fails midway with `OutOfMemoryError:
Metaspace`, which is why the pilot reports it. The parent records each child's
`PeakJobMemoryUsed`, and a child whose peak met the cap is classified
**"memory cap reached"** (`spark.classify`), because the JVM's own message then
says nothing useful.

### J7. The guards

| Guard | Checked | What happens | In the run record |
| --- | --- | --- | --- |
| Room to start | Before each child, and before an isolated check's parent pins its version (K8) | A child starts only while available RAM is at least the cap plus `RQ_LAKEHOUSE_RAM_RESERVE` (4.5 + 2 GB by default); otherwise the parent waits in 30-second steps | `paused_seconds` |
| Memory pressure | In the child, at each unit boundary | Available RAM below the reserve: the child finishes its unit and exits with code 75; the parent waits for room and starts the next child | a stop `memory_pressure`; the child's outcome "stopped: memory pressure" |
| Tested build | In the parent, before each child (and before a check's pin) and every 5 seconds while one runs | A tested build of this dataset's warehouse, or of any dataset that is not a demo (the live service's), ends the job at once (`TerminateJobObject`); the parent waits for the build to end, and the next child redoes the unit that was cut short | a stop `tested_build`; outcome "stopped: tested dbt build" |
| Pause limit | While the parent waits | No child could start within `RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES` (30) in all: the run stops | a stop `pause_limit`, with the reading |
| `--max-minutes N` | Before each child, and in the child at each unit boundary | No unit starts after N minutes | a stop `max_minutes` |

*Available* RAM is what processes can still get without pushing other
processes' pages out (psutil's `virtual_memory().available`). The tested-build
guard reads only the process list: a process whose command line is the
warehouse's dbt runner (`from dbt.cli.main import dbtRunner ...`) with the
`build` command, and either a `--target-path` under this dataset's warehouse
folder or dbt variables (`--vars`, JSON) whose `is_demo` is not true. The second
rule is what makes a run on the demo yield to the live service's build: the
service builds a dataset without `demo.json`, so its variables say `is_demo`
false, and nothing else on the command line tells a demo run where the live
warehouse is (decision B11). Another demo's build, in another worktree say,
does not count; a test's dataset that is not a demo does, and a false alarm
only makes the run wait. The guard
never opens the service's state files (decision E3): until the module 2
follow-ups run live, a reader holding one of them can make the service's next
write of it fail. The `seed` and `run` builds do not match, not even the hourly
`run` that committed about 20 GB on 2026-10-23 (exercise K9 c); the memory guard
covers them. The page file's use is recorded at the
start and the end, never used as a rule: here it is managed by Windows and moves
by gigabytes for reasons unrelated to Spark.

A run that ends before its plan is done, because `--max-minutes` passed or the
pause limit was spent, has the status `stopped` and exits with code **3**. Run
the same command again to go on: bronze carries on from its checkpoints and
seals.

### J8. `--live`

D21 stays the default: without `--live`, every lakehouse command refuses a
dataset without `demo.json`. `--live`, on `bronze`, `silver`, `run`, `pilot` and
`check --against-warehouse` (and 3c-A's `refresh` and `check --against-full`),
is the only way past that (decision E11). It always
isolates (it implies `--isolated`) and applies every guard, prints its plan
before it starts a child, and first requires the module 2 follow-ups (PR #6).
The live check reads the warehouse's `current.json`, and with those follow-ups
the publisher retries when a reader holds that file instead of failing its
publish. What `--live` can check is only that they are merged into the checkout
it runs from, by their module `ridequeues.atomic_files`; it cannot tell whether
the running service was restarted with them, which the spec's "deployed" also
needs, so restarting the service after the merge is the operator's step
(`operations.md`'s checklist; decision B16). This branch lacks that module, so
every `--live` run refuses (exercise h).
`--isolated` alone runs a demo dataset exactly as `--live` would run the live
one; that is how the exercises try it.

The plan printed on standard error names the sources, days and estimated files.
The spec asked for counts from the day folders' listings; they come from the
compaction manifest's counts instead (one short read-only query), because
listing would scan the live raw tree of about seven million files (plan T3). The
manifest has not seen the newest files, so the counts lag a little.

### J9. The pilot

`ridequeues lakehouse pilot --live` measures a sample of the work before the
backfill: one sealed day of each busy source (by default each one's newest day
folder older than the seal window; `--day` picks another), each small source
whole, then silver, in the same isolated, capped and guarded children a
backfill uses. It writes into a scratch lakehouse, `<data_dir>/lakehouse-pilot/`,
which it empties first; the dataset's own lakehouse never changes. Its report
(`counts.pilot` in the run record, and a summary on standard error) gives per
source the files, rows, seconds and both rates; the job's peak committed and
resident memory; the JVM's metaspace and code cache peaks against their bounds;
the guards' stops and the page file at the start and the end; silver's rows and
seconds per table; and an **extrapolation**: each source's files in the
compaction manifest times the seconds per file measured. Silver is not
extrapolated, because a full refresh reads all of bronze at once; part 3c-A
adds three timed units after it, one full `ride_versions` build and an
incremental refresh after 5 and after 60 minutes of synthetic polls (F3.10),
reported in `counts.pilot.refresh`. Two cautions: the first query in a fresh JVM pays for the JVM's
warm-up, which a demo's handful of files does not dilute and a live day's tens
of thousands do; and the manifest has not seen the newest files.

A finding while building it: pyarrow loads numpy, whose maths library
(OpenBLAS) commits a buffer for each CPU as it loads, 635 MB on this 20-CPU PC
and 24 MB with `OPENBLAS_NUM_THREADS=1`. That is most of a child's 690 MB Python
driver. Setting it for the children would free about 600 MB of the cap, and
nothing in the lakehouse uses numpy's linear algebra; it is left to the owner
(decision B8 below). Until B8 is decided, the live check's DuckDB child budgets
for these buffers: its `memory_limit` leaves 768 MiB of the cap for the process
(K8).

### J10. Exercises

Run these in the 3b worktree. Each isolated run needs available RAM of at least
6.5 GB (the cap plus the reserve) to start a child.

**a) An isolated run, in two sessions.** Start from a demo with no lakehouse
(`rm -rf data/demo/lakehouse`), and bound the first session to one minute:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse run --isolated --max-minutes 1; echo "exit code $?"
```

The plan and the log go to standard error, shown first below without Spark's
warnings and progress bars; standard output carries only the run record, shown
shortened. The log's clock is this PC's (Pacific time, UTC-7); the record's
times are UTC.

```text
Isolated lakehouse run: 65 units, memory cap 4500m, RAM reserve 2g, CPU priority idle
  bronze.wait_times: 29 days (2026-09-25 to 2026-10-23), about 306 files
  bronze.collection_log: 29 days (2026-09-25 to 2026-10-23), about 306 files
  bronze.parks: every day, about 1 file
  silver: parks, poll_log, wait_polls, complete_polls, ride_versions, wait_readings
  File counts are the compaction manifest's: it has not seen the newest files.
  No unit starts after 2026-10-23T09:17:35.751416+00:00 (--max-minutes).
2026-10-23 02:16:36,251 INFO Isolated child started (its gate is process 61036)
2026-10-23 02:17:02,486 INFO Bronze wait_times, 2026-09-25: 816 new rows in 14.1 s
2026-10-23 02:17:06,261 INFO Bronze wait_times, 2026-09-26: 59988 new rows in 3.7 s
2026-10-23 02:17:08,452 INFO Bronze wait_times, 2026-09-27: 63444 new rows in 2.2 s
2026-10-23 02:17:08,501 INFO Closing down clientserver connection
2026-10-23 02:17:08,861 INFO Isolated child ended: exit code 75, stopped: memory pressure
2026-10-23 02:17:08,862 WARNING Isolated run: a child stopped between units: available RAM fell below the reserve
2026-10-23 02:17:08,914 INFO Isolated run waiting 30 s: memory
2026-10-23 02:17:38,915 WARNING Isolated run: --max-minutes passed, so no new unit started
{
  "run_id": "20261023T091635Z-5d666330",
  "command": "run",
  …
  "status": "stopped",
  …
  "isolation": {
    …
    "children": [
      {
        "started_at": "2026-10-23T09:16:36.237542+00:00",
        "available_bytes": 10156589056,
        "seconds": 32.625,
        "exit_code": 75,
        "peak_job_memory_bytes": 3480047616,
        "peak_working_set_bytes": 2330886144,
        "outcome": "stopped: memory pressure",
        "units": 3,
        "reported": true
      }
    ],
    "stops": [
      {
        "at": "2026-10-23T09:17:08.861045+00:00",
        "reason": "memory_pressure",
        "detail": "a child stopped between units: available RAM fell below the reserve"
      },
      {
        "at": "2026-10-23T09:17:38.915855+00:00",
        "reason": "max_minutes",
        "detail": "--max-minutes passed, so no new unit started"
      }
    ],
    "paused_seconds": 30.0,
    "page_file_start_bytes": 13913337856,
    "page_file_end_bytes": 10638671872
  }
}
exit code 3
```

This session met more than its deadline. At 09:12 UTC the live service had
started its daily tested build, which committed about 27 GB. The child started
with 9,686 MB available, but while it worked the build kept growing, and after
its third day available RAM was below the 2 GB reserve. The child finished that
day and exited with code 75; the parent, holding no JVM, waited 30 seconds, and
by then `--max-minutes` had passed, so it started no other child: status
`stopped`, exit code 3. The tested-build guard stayed quiet: that build wrote
its report under `data/live/warehouse`, not under this dataset's warehouse, so
only the memory guard saw it. That was a gap, which the build's review found:
the spec has every isolated run yield to the live tested build, whatever
dataset it is on. The guard now also counts the tested build of any dataset
that is not a demo (J7, decision B11), so today the parent would have waited
for the build instead of starting this child, and with `--max-minutes 1` the
session would have stopped without one. The output above is kept as it
happened. Note also the page file: down by about 3 GB in one minute, for
reasons that had nothing to do with this run (J7).

Sixteen minutes later, with the build finished, run the same command without
the bound:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse run --isolated; echo "exit code $?"
```

```text
Isolated lakehouse run: 62 units, memory cap 4500m, RAM reserve 2g, CPU priority idle
  bronze.wait_times: 26 days (2026-09-28 to 2026-10-23), about 285 files
  bronze.collection_log: 29 days (2026-09-25 to 2026-10-23), about 306 files
  bronze.parks: every day, about 1 file
  silver: parks, poll_log, wait_polls, complete_polls, ride_versions, wait_readings
  File counts are the compaction manifest's: it has not seen the newest files.
2026-10-23 02:33:55,952 INFO Isolated child started (its gate is process 53572)
2026-10-23 02:35:01,716 INFO Bronze wait_times, 2026-09-28: 63444 new rows in 13.6 s
2026-10-23 02:35:04,000 INFO Bronze wait_times, 2026-09-29: 63444 new rows in 2.3 s
…
2026-10-23 02:36:10,359 INFO Bronze collection_log, 2026-10-23: 872 new rows in 0.7 s
2026-10-23 02:36:11,001 INFO Bronze parks, every day: 8 new rows in 0.6 s
2026-10-23 02:36:14,313 INFO Silver parks: 8 rows in 2.9 s (version 0)
2026-10-23 02:36:15,403 INFO Silver poll_log: 44864 rows in 1.0 s (version 0)
2026-10-23 02:36:23,690 INFO Silver wait_polls: 1742492 rows in 8.0 s (version 0)
2026-10-23 02:36:25,268 INFO Silver complete_polls: 44822 rows in 1.5 s (version 0)
2026-10-23 02:36:32,529 INFO Silver ride_versions: 319 rows in 7.0 s (version 0)
2026-10-23 02:36:43,413 INFO Silver wait_readings: 871380 rows in 10.7 s (version 0)
2026-10-23 02:36:43,484 INFO Closing down clientserver connection
2026-10-23 02:36:43,816 INFO Isolated child ended: exit code 0, succeeded
{
  "run_id": "20261023T093355Z-6990221b",
  "command": "run",
  …
  "status": "succeeded",
  …
    "children": [
      {
        "started_at": "2026-10-23T09:33:55.914290+00:00",
        "available_bytes": 14344519680,
        "seconds": 167.906,
        "exit_code": 0,
        "peak_job_memory_bytes": 3655405568,
        "peak_working_set_bytes": 2964602880,
        "outcome": "succeeded",
        "units": 62,
        "reported": true
      }
    ],
    "stops": [],
    "paused_seconds": 0.0,
    "page_file_start_bytes": 4355166208,
    "page_file_end_bytes": 4121731072
  }
}
exit code 0
```

The two sessions' rows add up to 3a's: 124,248 and 1,618,244 wait rows make the
demo's 1,742,492. The journal holds the plan, one line per finished unit and the
child's result:

```bash
head -c 120 data/demo/lakehouse/_runs/20261023T093355Z-6990221b.journal; echo
sed -n '2,3p' data/demo/lakehouse/_runs/20261023T093355Z-6990221b.journal
wc -l < data/demo/lakehouse/_runs/20261023T093355Z-6990221b.journal
```

```text
{"plan": [["bronze", "wait_times", "2026-09-28"], ["bronze", "wait_times", "2026-09-29"], ["bronze", "wait_times", "2026
{"unit": ["bronze", "wait_times", "2026-09-28"]}
{"unit": ["bronze", "wait_times", "2026-09-29"]}
64
```

Questions: why does the second plan start `wait_times` on 2026-09-28 but
`collection_log` on 2026-09-25? Which unit of each session paid for the JVM's
warm-up? The child's job peaked at 3,486 MB committed but a 2,827 MB working set; which does the cap
limit, and what is in the difference? Where are the first session's 124,248 rows
counted?

**b) The tree and its priorities.** Save as `lab_j_tree.py`:

```python
"""Part J, exercise b: an isolated child's processes and priorities, beside a plain child's."""

import subprocess
import time
from pathlib import Path

import psutil

from ridequeues.lakehouse.isolation import IsolatedChild, Limits, memory_priority

PYTHON = str(Path(".venv/Scripts/python.exe").resolve())
# The venv's python runs ping through cmd.exe, which takes about two seconds.
COMMAND = [
    PYTHON,
    "-c",
    "import subprocess; subprocess.run('ping -n 3 127.0.0.1 >nul', shell=True)",
]
CPU = {
    psutil.IDLE_PRIORITY_CLASS: "idle",
    psutil.BELOW_NORMAL_PRIORITY_CLASS: "below normal",
    psutil.NORMAL_PRIORITY_CLASS: "normal",
}
IO = {psutil.IOPRIO_VERYLOW: "very low", psutil.IOPRIO_LOW: "low", psutil.IOPRIO_NORMAL: "normal"}


def show(pids: list[int]) -> None:
    for pid in pids:
        try:
            process = psutil.Process(pid)
            print(
                f"  {process.name():<12} {pid:>6}, parent {process.ppid():>6}   "
                f"CPU {CPU[process.nice()]:<12} I/O {IO[process.ionice()]:<9} "
                f"memory priority {memory_priority(pid)}"
            )
        except psutil.NoSuchProcess:
            pass  # it ended between the listing and the reading


print("An isolated child, in a job capped at 300 MB:")
with IsolatedChild.start(COMMAND, Limits(memory_bytes=300 * 2**20)) as child:
    time.sleep(1)  # time for the tree to start
    members = child.pids()
    show(members)
    print("  every one in the job:", all(child.contains(pid) for pid in members))
    code = child.wait()
print(f"  exit code {code}; the job's peak commit {child.peak_job_memory() / 2**20:.0f} MB")

print("A plain child of this script:")
plain = subprocess.Popen(COMMAND)
time.sleep(1)
show([plain.pid, *(process.pid for process in psutil.Process(plain.pid).children(recursive=True))])
plain.wait()
```

```bash
$PY $LAB/lab_j_tree.py
```

```text
An isolated child, in a job capped at 300 MB:
  python.exe     3392, parent  14592   CPU idle         I/O very low  memory priority 1
  conhost.exe   48828, parent   3392   CPU idle         I/O very low  memory priority 1
  python.exe    68464, parent   3392   CPU idle         I/O very low  memory priority 1
  cmd.exe       20876, parent  57744   CPU idle         I/O very low  memory priority 1
  PING.EXE      68624, parent  20876   CPU idle         I/O very low  memory priority 1
  python.exe    57744, parent  68464   CPU idle         I/O very low  memory priority 1
  every one in the job: True
  exit code 0; the job's peak commit 34 MB
A plain child of this script:
  python.exe    57944, parent  14592   CPU normal       I/O normal    memory priority 5
  python.exe    53440, parent  57944   CPU normal       I/O normal    memory priority 5
  cmd.exe       53476, parent  53440   CPU normal       I/O normal    memory priority 5
  PING.EXE       3900, parent  53476   CPU normal       I/O normal    memory priority 5
```

The isolated tree has six processes, all in the job and all at idle, very low
and 1: the gate (its parent is the script), the gate's hidden console host
`conhost.exe`, the venv's launcher, the real interpreter the launcher started,
`cmd.exe` and `PING.EXE`. The plain child runs the same programs without the gate
and the console host, at normal, normal and 5, as anything started from a
terminal does. Questions: which line is the launcher and which the real
interpreter? Why does `conhost.exe` have the gate's priorities, although the
gate's code never started it? What does memory priority 5 against the service's
2 mean when RAM runs short?

**c) The launcher race.** Save as `lab_j_race.py`:

```python
"""Part J, exercise c: the launcher race. Put the venv's python in a job just after it starts."""

import subprocess
import time
from pathlib import Path

import psutil

# The bare job object, without the gate. It is private to isolation.py: fine for an
# experiment, never for real work.
from ridequeues.lakehouse.isolation import _WindowsJob

PYTHON = str(Path(".venv/Scripts/python.exe").resolve())
for delay_ms in (0, 5, 20, 50, 200):
    job = _WindowsJob(300 * 2**20)
    launcher = subprocess.Popen([PYTHON, "-c", "import time; time.sleep(1)"])
    time.sleep(delay_ms / 1000)
    job.assign(launcher.pid)
    time.sleep(0.3)  # the real interpreter has started by now
    interpreters = psutil.Process(launcher.pid).children()
    caught = all(job.contains(process.pid) for process in interpreters)
    print(
        f"assigned {delay_ms:>3} ms after the start: launcher in the job "
        f"{job.contains(launcher.pid)}, real interpreter in the job {caught}"
    )
    launcher.wait()  # the launcher ends when its interpreter does
    job.close()
```

```bash
$PY $LAB/lab_j_race.py
```

```text
assigned   0 ms after the start: launcher in the job True, real interpreter in the job True
assigned   5 ms after the start: launcher in the job True, real interpreter in the job True
assigned  20 ms after the start: launcher in the job True, real interpreter in the job False
assigned  50 ms after the start: launcher in the job True, real interpreter in the job False
assigned 200 ms after the start: launcher in the job True, real interpreter in the job False
```

Assigned at once or after 5 ms, the job catches the real interpreter, which has
not started yet. From 20 ms on, the interpreter is already running outside the
job, and so would be everything it starts: a Spark run would have its JVM and
workers uncapped and at full priority. The gate leaves no race: it cannot start
anything before the parent writes its byte.

**d) The cap.** Save as `lab_j_cap.py`:

```python
"""Part J, exercise d: the job's cap refuses an allocation, however deep in the tree it is."""

from pathlib import Path

from ridequeues.lakehouse.isolation import IsolatedChild, Limits
from ridequeues.lakehouse.spark import classify

PYTHON = str(Path(".venv/Scripts/python.exe").resolve())
CAP = 400 * 2**20
# The child starts a grandchild, which asks for 700 MB at once.
GRANDCHILD = "block = bytearray(700 * 2**20); print('the grandchild got its 700 MB')"
CHILD = (
    "import subprocess, sys; "
    f"code = subprocess.call([sys.executable, '-c', {GRANDCHILD!r}]); "
    "print('the grandchild exited with', code); sys.exit(code)"
)
with IsolatedChild.start([PYTHON, "-c", CHILD], Limits(memory_bytes=CAP)) as child:
    code = child.wait()
peak = child.peak_job_memory()
print(f"exit code {code}; peak commit {peak / 2**20:,.0f} MB under a {CAP / 2**20:,.0f} MB cap")
print("classified as:", classify(peak, CAP, code))
```

```bash
$PY $LAB/lab_j_cap.py
```

```text
Traceback (most recent call last):
  File "<string>", line 1, in <module>
MemoryError
the grandchild exited with 1
exit code 1; peak commit 738 MB under a 400 MB cap
classified as: memory cap reached
```

The grandchild's 700 MB `bytearray` failed with `MemoryError`, Python's error
for a refused allocation, and the child passed its exit code on. The job's peak,
738 MB, is about the 700 MB request plus the tree's own few dozen: the peak ends
at or above the cap whenever the cap refused an allocation (the review's probes
saw the same, 729 MB under a 400 MB cap), and that is what `classify` tests.
Questions: the grandchild was started through the venv's `python.exe`, a
launcher like any other; why is it inside the job anyway? What would a JVM have
done in its place (J6)?

**e) A JVM keeps what it grew.** Save as `lab_j_idle.py`:

```python
"""Part J, exercise e: a JVM that grew its heap keeps it while it waits."""

import time
from pathlib import Path

import psutil

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark

spark = get_spark(Settings(data_dir=Path("data/demo")))
java = next(p for p in psutil.Process().children(recursive=True) if p.name() == "java.exe")


def committed() -> str:
    """The JVM's committed memory: its private bytes, which a job's cap counts."""
    return f"{java.memory_info().private / 2**20:>6,.0f} MB committed"


print("after the start:      ", committed())
# Hold 30 million rows in Spark's in-memory cache: the heap grows to fit them.
frame = spark.range(30_000_000).selectExpr("id", "uuid() AS u").cache()
frame.count()
print("with the cache full:  ", committed())
frame.unpersist(blocking=True)
for waited in (10, 20, 30):
    time.sleep(10)
    print(f"cache freed, {waited} s idle:", committed())
spark._jvm.java.lang.System.gc()  # a full collection, after which G1 can shrink the heap
time.sleep(2)
print("after System.gc():    ", committed())
```

```bash
$PY $LAB/lab_j_idle.py
```

```text
after the start:          376 MB committed
with the cache full:    2,429 MB committed
cache freed, 10 s idle:  2,416 MB committed
cache freed, 20 s idle:  2,416 MB committed
cache freed, 30 s idle:  2,417 MB committed
after System.gc():        499 MB committed
```

The cache grew the JVM to 2.4 GB committed, and freeing the cache gave nothing
back: after 30 idle seconds it still held 2.4 GB. Only a full collection made G1
shrink the heap, to 499 MB. A child that waited in place for memory would hold
it all while it waits; that is why a guard stops the child at a unit boundary
instead (J5). Questions: what does a restart cost instead of a wait? Why did this
JVM start at 376 MB although Spark gave it a 2 GB heap (`-Xmx2g`), and how is a
child's JVM different (J6)?

**f) A cap smaller than the heap.**

Run `silver` isolated with a 1,500 MB cap, below the child's 2 GB heap:

```bash
RQ_LAKEHOUSE_MEMORY_LIMIT=1500m $PY -m ridequeues.cli --data-dir data/demo lakehouse silver --isolated; echo "exit code $?"
ls data/demo/lakehouse/_runs/*.log
```

Standard error:

```text
Isolated lakehouse silver: 6 units, memory cap 1500m, RAM reserve 2g, CPU priority idle
  silver: parks, poll_log, wait_polls, complete_polls, ride_versions, wait_readings
  File counts are the compaction manifest's: it has not seen the newest files.
2026-10-23 02:41:34,884 INFO Isolated child started (its gate is process 65064)
OpenJDK 64-Bit Server VM warning: INFO: os::commit_memory(0x0000000080000000, 2147483648, 0) failed; error='The paging file is too small for this operation to complete' (DOS error/errno=1455)
2026-10-23 02:41:37,085 ERROR Lakehouse silver child failed
Traceback (most recent call last):
  …
pyspark.errors.exceptions.base.PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number.
2026-10-23 02:41:37,163 INFO Isolated child ended: exit code 1, memory cap reached
```

Standard output, then `ls`:

```text
#
# There is insufficient memory for the Java Runtime Environment to continue.
# Native memory allocation (mmap) failed to map 2147483648 bytes. Error detail: G1 virtual space
# An error report file with more information is saved as:
# D:/Repos/RideQueues/.worktrees/module-3b-lakehouse/data/demo/lakehouse/_runs/hs_err_pid3644.log
{
  "run_id": "20261023T094134Z-071970ab",
  "command": "silver",
  …
  "status": "failed",
  …
  "errors": [
    {
      "step": "silver",
      "error": "PySparkRuntimeError: [JAVA_GATEWAY_EXITED] Java gateway process exited before sending its port number."
    }
  ],
  …
    "children": [
      {
        "started_at": "2026-10-23T09:41:34.873079+00:00",
        "available_bytes": 9648836608,
        "seconds": 2.281,
        "exit_code": 1,
        "peak_job_memory_bytes": 2927017984,
        "peak_working_set_bytes": 157581312,
        "outcome": "memory cap reached",
        "units": 0,
        "reported": true
      }
    ],
  …
}
exit code 1
data/demo/lakehouse/_runs/hs_err_pid3644.log
```

The JVM asked for its whole 2 GB heap at once (`-Xms2g`), the job refused it,
and the JVM died about two seconds after the child started, before Spark ran
anything. The parent classified the child from its job's peak, 2,791 MB against
a 1,500 MB cap, and recorded the run as failed. The crash report went to
`_runs/`, as `-XX:ErrorFile` asks. Note the banner at the top of standard
output: a JVM that dies at the start prints it on its own standard output, which
the child then shared with its parent, so in this one case standard output held
more than the record. A fix from the build's review now sends each child's
standard output to the parent's standard error (decision B15), so the banner
appears among the log lines instead; the output above is kept as it happened.
Without `-Xms` the heap would have started small, and
the run would have failed later, at whichever table grew the heap past the cap.
Questions: which number shows the cap was met? What would you change to make
this run work, and what must stay true between the cap and the heap?

**g) The guards.**

First, no room to start: a reserve of 64 GB can never be met, and a pause limit
of 0 stops at the first wait.

```bash
RQ_LAKEHOUSE_RAM_RESERVE=64g RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES=0 $PY -m ridequeues.cli --data-dir data/demo lakehouse silver --isolated; echo "exit code $?"
```

```text
Isolated lakehouse silver: 6 units, memory cap 4500m, RAM reserve 64g, CPU priority idle
  silver: parks, poll_log, wait_polls, complete_polls, ride_versions, wait_readings
  File counts are the compaction manifest's: it has not seen the newest files.
2026-10-23 02:42:30,790 WARNING Isolated run: no child could start within the pause limit: 12,206 MB of RAM is available and a child needs 70,036 MB (the cap plus the reserve)
{
  …
  "status": "stopped",
  …
    "children": [],
    "stops": [
      {
        "at": "2026-10-23T09:42:30.790232+00:00",
        "reason": "pause_limit",
        "detail": "no child could start within the pause limit: 12,206 MB of RAM is available and a child needs 70,036 MB (the cap plus the reserve)"
      }
    ],
    "paused_seconds": 0.0,
  …
}
exit code 3
```

Then a stand-in for the tested build, started half a minute into an isolated
`silver`. Save as `lab_j_build.py`:

```python
"""Part J, exercise g: a stand-in for the tested dbt build starts during an isolated run."""

import json
import subprocess
import time
from pathlib import Path

PYTHON = str(Path(".venv/Scripts/python.exe").resolve())
# The guard looks for the warehouse's dbt runner text, the `build` command and a
# report folder under this dataset's warehouse. The stand-in only sleeps for a
# minute: the runner text is a comment, and nothing is written to that folder.
TARGET = Path("data/demo/warehouse/reports/stand-in/target").resolve()
STAND_IN = [
    PYTHON,
    "-c",
    "import time; time.sleep(60)  # from dbt.cli.main import dbtRunner",
    "build",
    "--target-path",
    str(TARGET),
]
SILVER = [PYTHON, "-m", "ridequeues.cli", "--data-dir", "data/demo", "lakehouse", "silver"]

run = subprocess.Popen([*SILVER, "--isolated"], stdout=subprocess.PIPE)
time.sleep(30)  # by now the child has started its JVM and begun silver
print("lab: the stand-in build starts", flush=True)
build = subprocess.Popen(STAND_IN)
output, _ = run.communicate()
build.wait()
record = json.loads(output)
print("lab: exit code", run.returncode, "status", record["status"])
isolation = record["isolation"]
for child in isolation["children"]:
    print(
        f"lab: child {child['outcome']!r}, exit {child['exit_code']}, {child['units']} units "
        f"in {child['seconds']:.0f} s, peak commit {child['peak_job_memory_bytes'] / 2**20:,.0f} MB"
    )
for stop in isolation["stops"]:
    print(f"lab: stop {stop['reason']} at {stop['at'][11:19]}")
print(f"lab: paused {isolation['paused_seconds']:.0f} s")
```

```bash
$PY $LAB/lab_j_build.py
```

The run's standard error and the script's lines, in the order they appeared
(Spark's warnings and progress bars left out):

```text
Isolated lakehouse silver: 6 units, memory cap 4500m, RAM reserve 2g, CPU priority idle
  silver: parks, poll_log, wait_polls, complete_polls, ride_versions, wait_readings
  File counts are the compaction manifest's: it has not seen the newest files.
2026-10-23 02:43:01,926 INFO Isolated child started (its gate is process 8592)
2026-10-23 02:43:15,494 INFO Silver parks: 8 rows in 6.7 s (version 1)
2026-10-23 02:43:17,603 INFO Silver poll_log: 44864 rows in 2.1 s (version 1)
2026-10-23 02:43:26,842 INFO Silver wait_polls: 1742492 rows in 9.0 s (version 1)
2026-10-23 02:43:28,870 INFO Silver complete_polls: 44822 rows in 1.9 s (version 1)
lab: the stand-in build starts
2026-10-23 02:43:32,556 INFO Isolated child ended: exit code 1, stopped: tested dbt build
2026-10-23 02:43:32,594 INFO Isolated run waiting 30 s: dbt build
2026-10-23 02:44:02,627 INFO Isolated run waiting 30 s: dbt build
2026-10-23 02:44:32,683 INFO Isolated child started (its gate is process 66812)
2026-10-23 02:44:51,505 INFO Silver ride_versions: 319 rows in 11.6 s (version 1)
2026-10-23 02:45:00,050 INFO Silver wait_readings: 871380 rows in 8.4 s (version 1)
2026-10-23 02:45:00,083 INFO Closing down clientserver connection
2026-10-23 02:45:00,292 INFO Isolated child ended: exit code 0, succeeded
lab: exit code 0 status succeeded
lab: child 'stopped: tested dbt build', exit 1, 4 units in 31 s, peak commit 3,345 MB
lab: child 'succeeded', exit 0, 2 units in 28 s, peak commit 3,328 MB
lab: stop tested_build at 09:43:32
lab: paused 60 s
```

The parent saw the stand-in within a second (it looks every 5 seconds), ended
the job while the child was building `ride_versions`, and waited in 30-second
steps until the "build" had ended. The second child read the journal, skipped
the four tables the first had finished, and built the last two on them.
Questions: why does the first child show exit code 1 when nothing in it failed?
Which unit was started twice, and why is that safe? What would
`RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES=0` have changed?

**h) `--live`.**

`--live` refuses on this branch, before it takes the lock or starts anything:

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse run --live; echo "exit code $?"
```

```text
2026-10-23 05:12:55,582 ERROR --live runs need the module 2 follow-ups (PR #6) merged, and the service restarted with them, first; this checkout has no ridequeues.atomic_files, so nothing was run on D:/Repos/RideQueues/.worktrees/module-3b-lakehouse/data/demo
exit code 1
```

(Run again after the review's fixes, whose message names the restart too.)
Even a demo gets this answer: the follow-ups are checked before anything looks
at the dataset. Never try `--live` on `data/live` before the rollout's first step
is done and the owner has said go.

**i) The pilot.**

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse pilot --isolated; echo "exit code $?"
```

```text
Isolated lakehouse pilot: 9 units, memory cap 4500m, RAM reserve 2g, CPU priority idle
  bronze.wait_times: 1 day (2026-10-20), about 11 files
  bronze.collection_log: 1 day (2026-10-20), about 11 files
  bronze.parks: every day, about 1 file
  silver: parks, poll_log, wait_polls, complete_polls, ride_versions, wait_readings
  File counts are the compaction manifest's: it has not seen the newest files.
2026-10-23 02:45:25,199 INFO Isolated child started (its gate is process 61548)
2026-10-23 02:45:38,099 INFO Bronze wait_times, 2026-10-20: 63444 new rows in 7.5 s
2026-10-23 02:45:39,374 INFO Bronze collection_log, 2026-10-20: 1632 new rows in 1.3 s
2026-10-23 02:45:40,137 INFO Bronze parks, every day: 8 new rows in 0.8 s
2026-10-23 02:45:43,379 INFO Silver parks: 8 rows in 2.9 s (version 0)
2026-10-23 02:45:44,159 INFO Silver poll_log: 1632 rows in 0.8 s (version 0)
2026-10-23 02:45:46,475 INFO Silver wait_polls: 63444 rows in 2.1 s (version 0)
2026-10-23 02:45:47,562 INFO Silver complete_polls: 1632 rows in 1.0 s (version 0)
2026-10-23 02:45:49,263 INFO Silver ride_versions: 311 rows in 1.5 s (version 0)
2026-10-23 02:45:51,432 INFO Silver wait_readings: 31690 rows in 2.0 s (version 0)
2026-10-23 02:45:51,485 INFO Closing down clientserver connection
2026-10-23 02:45:51,686 INFO Isolated child ended: exit code 0, succeeded
Lakehouse pilot in D:/Repos/RideQueues/.worktrees/module-3b-lakehouse/data/demo/lakehouse-pilot (isolated, CPU priority idle):
  bronze.wait_times, 2026-10-20: 11 files and 63,444 rows in 7.5 s (1.5 files/s, 8,459.2 rows/s)
  bronze.collection_log, 2026-10-20: 11 files and 1,632 rows in 1.3 s (8.6 files/s, 1,273.0 rows/s)
  bronze.parks, every day: 1 file and 8 rows in 0.8 s (1.3 files/s, 10.7 rows/s)
  bronze.park_registry: not measured, no raw day folder
  bronze.weather: not measured, no raw day folder
  bronze.operating_hours: not measured, no raw day folder
  bronze.cycle_log: not measured, no raw day folder
  bronze.holidays: not measured, no raw day folder
  bronze.ride_overrides: not measured, no raw day folder
  silver: 6 tables in 10.3 s
  Memory: peak committed 3,365 MB of the 4,500 MB cap; peak resident 2,477 MB; metaspace peak 192 MB of 256 MB; code cache peak 63 MB of 128 MB
  Guard stops: none. Page file: 4,158 MB at the start, 4,158 MB at the end
  A full bronze backfill, extrapolated: about 4 min for 613 files (the compaction manifest's counts; it has not seen the newest files)
{
  "run_id": "20261023T094524Z-4aff3e47",
  "command": "pilot",
  …
  "counts": {
    …
    "pilot": {
      "folder": "D:/Repos/RideQueues/.worktrees/module-3b-lakehouse/data/demo/lakehouse-pilot",
      "isolated": true,
      "cpu": "idle",
      "sources": {
        "wait_times": {
          "day": "2026-10-20",
          "files": 11,
          "rows": 63444,
          "seconds": 7.5,
          "files_per_second": 1.467,
          "rows_per_second": 8459.2
        },
        …
      "memory": {
        "cap_bytes": 4718592000,
        "peak_committed_bytes": 3528597504,
        "peak_resident_bytes": 2597724160,
        "cap_reached": false,
        "metaspace": {
          "peak_bytes": 201254752,
          "max_bytes": 268435456
        },
        "code_cache": {
          "peak_bytes": 65639040,
          "max_bytes": 134217728
        }
      },
      …
      "extrapolation": {
        "files_from": "compaction manifest",
        "sources": {
          "wait_times": {
            "files": 306,
            "seconds_per_file": 0.6818181818181818,
            "seconds": 208.636
          },
          …
        },
        "seconds": 245.049
      }
    }
  },
  …
}
exit code 0
```

The pilot measured one sealed day of each busy dataset (each one's newest day
older than the two-day seal window), `parks` whole, and silver from those, in one
child, and estimated a full bronze backfill of the demo's 613 files at about four
minutes: 306 wait-time files at 0.68 s each, 306 log files at 0.12 s, and the
parks file. On the demo the first query's 7.5 s is mostly the JVM's warm-up, so
the wait-time rate is far too slow; across a live day's tens of thousands of
files it would not matter. The six datasets the demo lacks are listed as not
measured. Questions: which figure tells you whether the 4,500 MB cap fits, and
how much headroom has metaspace? Run it again without `--isolated`: which memory
figures go, and why?

---

## Part K: The live check

Part K is the gate for module 4: `ridequeues lakehouse check --against-warehouse`
compares silver with the warehouse the service published
([livecheck.py](../src/ridequeues/lakehouse/livecheck.py)). dbt may
read silver instead of raw only once this check finds no difference.

### K1. Why "the same inputs" comes first

Part G compared silver with dbt on fixtures, where both read the same files by
construction. Live, they do not: the collector lands files every few minutes,
compaction packs them into batches, and dbt publishes a new warehouse version
now and then. A difference could then mean "silver is wrong" or only "the two
sides read different files". The check rules out the second before it compares:
it fixes exactly what one published version read (K2, K3), brings bronze up to
date and holds it to those files (K3), builds silver from them alone (K4), and
only then compares (K5 to K7).

### K2. Pinning one version

Each build is published as a new DuckDB file under `warehouse/versions/`, then
`current.json` is switched to name it, and older versions are deleted later. The
check reads `current.json` **once**, records the version in its run record, and
attaches that file read-only (opens it as a second catalog of an in-memory
DuckDB). Reading the pointer again could find a newer build, and the
`parks.duckdb` mirror is replaced in place, so neither is ever used.

A check runs in several processes (K8), and Windows lets the publisher delete a
file that another process has open, after which nothing can attach it again
(probed). So the check first gives the version's file a second name, a **hard
link** in `lakehouse-check/pinned/`: a hard link is another name for the same
file, whose data stays until its last name is gone. Every step attaches the
link, and the check removes it at the end. Where the file system refuses a link
(another drive, or a file system without hard links), the check stops before
it starts (`HoldRefused`, decision B13): the publisher keeps six versions and
deletes older ones once they are an hour old, so at the live cadence of a build
every five minutes a version is gone about an hour after it was published, and
a live check runs for hours.

### K3. The two-sided ledger

dbt never reads raw files itself: compaction packs them into batches and records
each file, its row count and its batch in the compaction manifest
(`compacted/manifest.sqlite`), and each build records the batches it loaded in
its own `warehouse_loaded_batches` table, those an incremental build inherited
included. In one short read-only transaction, the check streams the pinned
version's files (dataset, path, rows, batch) into
`lakehouse-check/selection.parquet`, checking each loaded batch against the
manifest's `sha256` and file count; any mismatch refuses the check
(`SelectionRefused`), because the version's inputs can then not be known. The
read is short because the manifest is a SQLite database in WAL mode
(*write-ahead logging*: writers append to a log that is folded into the
database at checkpoints): a long read would hold up the live compaction's
checkpoints.

Next the Spark child brings bronze up to date: it runs the queries `lakehouse
bronze` would run now, each busy source's days that are not sealed and each
small source, before anything else. That must come after the pin. The
collector lands files in today's folder every few minutes, every build first
compacts whatever has landed, and bronze lists an open day's folder only when
its query runs. So a bronze run made before the check listed today's folder at
some moment, the newest version compacted it later, and the version loaded
files bronze never saw: the ledger would almost always find some missing, and
another bronze run would only move the race along (the build's review found
this; decision B12). Listed after the pin, the open days hold every file the
pinned version loaded. These queries write bronze exactly as `lakehouse bronze`
would, under the check's writer lock, and they go into the run record's
`counts.bronze`.

Then one Spark job holds bronze to the selection, file by file, for all nine
datasets dbt reads: the selected files that have rows against bronze's rows per
`_source_file`. Both sides name a file by its path under `raw/` with forward
slashes, so the names compare as text. Whatever does not match lands in one of
four lists:

| List | Meaning | What to do |
| --- | --- | --- |
| `missing_in_bronze`, by day | A bronze source reads the file's folder, but bronze lacks the file. `reopen` names the days among them that bronze had sealed: the file landed after the seal | Reopen those days: `lakehouse bronze --reopen <day>` (with `--live` on live data), then check again. A file missing in a day bronze has not sealed means one of the check's own bronze queries failed (the record's errors say why) |
| `never_readable` | No bronze source reads it: outside a `dt=<date>` folder, a `dt=` that is not a date, a hidden name | Stop. The owner decides whether bronze gains a source for them; every path is listed |
| `newer_than_warehouse` | Bronze holds it, the version did not load it | Nothing: silver from the selection leaves it out |
| `row_count_mismatches` | Bronze holds the file with other rows than the warehouse loaded | Find out why (a file that landed twice is `duplicate_rows` in plain `check`) |

The ledger is `ready` when the first, second and fourth lists are empty; only
then is silver built. (The spec names the first two; with row counts that differ,
silver could not match dbt either.)

### K4. Silver from exactly that selection

The Spark child rebuilds the six silver tables into `lakehouse-check/silver/`
from bronze's rows of the selected files only: bronze semi-joined to the
selection on `_source_file` (a semi-join keeps the rows that have a partner and
adds none of the partner's columns). Silver is built from every park and every
day, whatever is compared: `poll_sequence` numbers each park's polls from its
first, and a reading's receipts can span parks. `--parks` and `--since` choose
only which partitions are compared.

### K5. Comparing without moving the rows

Collecting millions of rows through PySpark to compare them would be slow and
would need memory the cap does not have. The check compares in DuckDB, which
reads silver with `delta_scan` and the pinned version on one connection, and
summarises each side per **partition**: a UTC day of `observed_at` (of
`valid_from` for `ride_versions`; a park for `parks`). Per partition and side
it computes two numbers:

```sql
SELECT _partition, count(*) AS _rows,
       sum(hash(<the compared columns, in a fixed order>)::HUGEINT) AS _hash
FROM <side> GROUP BY _partition
```

`hash()` turns a row's values into one 64-bit number (a `UBIGINT`), and the same
values always give the same number. Adding the numbers up is **order
independent**: however the rows are ordered or split across files, equal
multisets of rows give equal sums. The sum of millions of 64-bit numbers
overflows 64 bits, so it is taken as a `HUGEINT` (128 bits). The columns are
the comparison's own (G2, after 3a's type mapping, and with tied groups reduced
to their compared columns), so an ordering dbt leaves open flags nothing.

The two sides' partitions are paired with a `FULL OUTER JOIN ... ON s._partition
IS NOT DISTINCT FROM d._partition`. A full outer join keeps a partition only
one side has, and `IS NOT DISTINCT FROM` pairs a NULL partition (rows with no
day) with the other side's NULL partition; with `=` two NULL partitions never
pair, and an inner join would drop a one-sided partition without a word. A
partition differs when its counts or sums differ. Never a hash computed in
Spark: Spark writes some values as text differently from DuckDB, so equal rows
would hash apart.

### K6. Why XOR fails

The textbook order-independent combination is XOR (`bit_xor`), and it is wrong
here. XOR cancels pairs: `h(a) XOR h(a)` is 0, so the multiset {a, a, b} has the
same XOR as {b}, and as {b, c, c}. A partition where dbt holds a duplicated row
and silver another row twice, with equal counts, would pass. The sum does not
cancel: {a, a, b} sums to `2·h(a) + h(b)`, and {b, c, c} to `h(b) + 2·h(c)`.
Exercise a shows both.

### K7. Differences, samples and triage

For each partition that differs, `EXCEPT ALL` finds the rows one side holds more
often than the other (it compares multisets: a row twice on one side and once on
the other leaves one copy), and the report keeps their counts and up to five
sample rows per side. A flagged partition that `EXCEPT ALL` leaves empty, such
as 0.0 against -0.0, which hash apart but compare equal, is no difference.

Then **triage**, on the pinned version: where `wait_readings` differs, the
published `fact_wait_observation` is joined again to the published `dim_ride`
with dbt's own join. A reading whose stored `ride_key` that join no longer gives
is **dbt incremental drift**: the warehouse is built incrementally and kept a key
that its ride history has since moved. Each reading's keys are compared as a
sorted list, because a reading in two overlapping versions is stored twice
(F2.5). A partition is `explained` when every row that differs is a drifted
reading's. Drift alone still fails the check: the owner confirms it with a full
dbt rebuild of a **copy** of the pinned version (spec Section 10), never as part
of the check.

### K8. Running it

| Step | Isolated (`--isolated`, `--live`) | In one process |
| --- | --- | --- |
| Empty `lakehouse-check/`, pin and hold the version, write the selection | The parent, once the guards would let a child start, at a child's priorities | The process |
| Bronze's open queries (`lakehouse bronze`'s, planned after the pin) | A Spark child | The process |
| `check/ledger`, then the six `silver` units | The same Spark child | The process |
| The six `compare` units | A second child, which never starts a JVM | The process |

The Spark child stops before the first comparison (it *hands over*): PySpark
never stops its JVM, which keeps its grown heap (J5), so DuckDB gets the whole
cap only in a fresh process.

Even in a fresh process, not all of the cap is DuckDB's. The cap counts
everything the job commits, while DuckDB's `memory_limit` bounds only its buffer
manager, which keeps the warehouse pages it has read cached up to the limit.
The child commits about 700 MB before DuckDB holds any data, nearly all of it
numpy's OpenBLAS buffers (J9). So 768 MiB of the cap is set aside for the
process first, and `memory_limit` is three quarters of what is left, never less
than 256 MiB (`duckdb_memory`, decision B17), with two threads and its spill
folder in `lakehouse-check/_spill/`. At the default cap of 4,500 MiB:

| Share of the cap | MiB |
| --- | ---: |
| The Python process (about 700 measured) | 768 |
| DuckDB's `memory_limit` | 2,799 |
| Left for what DuckDB allocates outside its limit | 933 |

The last quarter is sized for this default cap, not as a share DuckDB needs. On
a full-size synthetic warehouse, DuckDB committed about 0.35 to 0.43 GiB beyond
its limit whatever the limit was (474, 700 and 900 MiB were measured), its own
count of its memory included, which ran up to 60 MiB over the limit. The
default's 933 MiB covers that; a `2g` cap would leave 320 MiB, which does not.
The cap must also fit the check's Spark child, whose tree measured 3,558 MB with
the default `2g` heap, and any cap that does leaves a quarter of at least about
650 MiB.

The first rule, the cap less 512 MiB, gave DuckDB 3,988 MiB, and with the
process's 700 MB that is more than the cap: in the live check of 2026-10-25 (run
`20261025T023403Z-c6bd7b80`) the job refused memory 11 seconds into
`wait_polls`, in `compare_table`'s tie step (`equivalence.tied_groups`), which
then ranked every row of `raw_wait_times`, about 45 million (G2, decision B18),
and DuckDB failed with "Out of Memory Error: Allocation failure". A lower limit
only makes DuckDB spill sooner; no result changes.
`check --against-full` (F3.10) gives its DuckDB child the same share.

Each finished unit's result is saved in `lakehouse-check/reports/`, so a child
the parent ends loses nothing it finished, and the end joins them into the
report: `counts.check` in the run record, with a short summary on standard
error.

A check takes the writer lock (it writes bronze's open days itself, and nothing
else may change bronze under it) and saves a run record. Exit codes: 0 when every compared partition matches; 1 when silver
differs (an error names the count), the ledger is not ready (silver is then not
built), or a step fails; 3 when `--max-minutes` or the pause limit stopped it
(the next check starts over). It leaves the selection, silver and reports for a
look. Plain `check` (H4) refuses the new options: it lists raw folders, which it
never does on live data.

### K9. Exercises

**a) Counts and hash sums.** DuckDB only. Save as `lab_k_hash.py`:

```python
"""Part K, exercise a: comparing two sides without moving their rows: counts and hash sums."""

import duckdb

db = duckdb.connect()


def rows(values: list[str]) -> str:
    return "(VALUES " + ", ".join(f"('{value}')" for value in values) + ") AS t(v)"


kind, value = db.sql("SELECT typeof(hash('a')), hash('a')").fetchone()
print(f"hash('a') is a {kind}: {value}")
for side, values in (("silver", ["a", "a", "b"]), ("dbt", ["b", "c", "c"])):
    count, xor, total = db.sql(
        f"SELECT count(*), bit_xor(hash(v)), sum(hash(v)::HUGEINT) FROM {rows(values)}"
    ).fetchone()
    print(f"{side:6} {values}: count {count}, XOR {xor}, sum {total}")
print("NULL and '' hash apart:", db.sql("SELECT hash(NULL::VARCHAR) <> hash('')").fetchone()[0])
print("so do (1, 'a') and ('a', 1):", db.sql("SELECT hash(1, 'a') <> hash('a', 1)").fetchone()[0])

# Each side's partitions: the same day, and one partition with no day (NULL).
PARTITIONS = """
    WITH silver(_partition, _rows) AS (VALUES (DATE '2026-10-01', 3), (NULL, 1)),
         dbt(_partition, _rows) AS (VALUES (DATE '2026-10-01', 3), (NULL, 1))
    SELECT s._rows AS silver_rows, d._rows AS dbt_rows
    FROM silver s FULL OUTER JOIN dbt d ON s._partition {match} d._partition
    ORDER BY ALL NULLS LAST
"""
for match in ("=", "IS NOT DISTINCT FROM"):
    print(f"Partitions joined ON {match}:", db.sql(PARTITIONS.format(match=match)).fetchall())
```

```bash
$PY $LAB/lab_k_hash.py
```

```text
hash('a') is a UBIGINT: 12561829011207016135
silver ['a', 'a', 'b']: count 3, XOR 10660095401860160745, sum 35783753424274193015
dbt    ['b', 'c', 'c']: count 3, XOR 10660095401860160745, sum 31600020306295135891
NULL and '' hash apart: True
so do (1, 'a') and ('a', 1): True
Partitions joined ON =: [(1, None), (3, 3), (None, 1)]
Partitions joined ON IS NOT DISTINCT FROM: [(1, 1), (3, 3)]
```

XOR gives both sides the same value, although they share only `b`: each side's
pair cancels (`h(a) XOR h(a)` is 0), which leaves `h(b)` on both. The sums
differ, and each is larger than the largest `UBIGINT`,
18,446,744,073,709,551,615: that is why the sum is a `HUGEINT`. Joined with `=`,
the two NULL partitions do not pair and look like two one-sided partitions;
`IS NOT DISTINCT FROM` pairs them. Question: what would an inner join on
`_partition` do with a partition that only one side has?

**b) The check on the demo.**

```bash
$PY -m ridequeues.cli --data-dir data/demo lakehouse check --against-warehouse --isolated; echo "exit code $?"
```

```text
Isolated lakehouse check against warehouse version 20261023T032021_bb40c533: memory cap 4500m, RAM reserve 2g, CPU priority idle
  A Spark child: the ledger, then silver from the 622 raw files the version loaded, into data\demo\lakehouse-check\silver
  Then a DuckDB child: each table compared partition by partition, every park and day
2026-10-23 02:47:10,707 INFO Isolated child started (its gate is process 68892)
2026-10-23 02:47:26,659 INFO Silver parks: 8 rows in 3.4 s (version 0)
2026-10-23 02:47:28,087 INFO Silver poll_log: 44864 rows in 1.4 s (version 0)
2026-10-23 02:47:36,461 INFO Silver wait_polls: 1742492 rows in 8.2 s (version 0)
2026-10-23 02:47:38,840 INFO Silver complete_polls: 44822 rows in 2.3 s (version 0)
2026-10-23 02:47:45,457 INFO Silver ride_versions: 319 rows in 6.4 s (version 0)
2026-10-23 02:47:52,705 INFO Silver wait_readings: 871380 rows in 7.1 s (version 0)
2026-10-23 02:47:52,741 INFO Closing down clientserver connection
2026-10-23 02:47:52,984 INFO Isolated child ended: exit code 0, handed over
2026-10-23 02:47:53,046 INFO Isolated child started (its gate is process 43676)
2026-10-23 02:47:58,336 INFO Isolated child ended: exit code 0, succeeded
Lakehouse check against warehouse version 20261023T032021_bb40c533
  parks: 8 partitions, none differs
  poll_log: 29 partitions, none differs
  wait_polls: 29 partitions, none differs
  complete_polls: 29 partitions, none differs
  ride_versions: 4 partitions, none differs
  wait_readings: 29 partitions, none differs
Silver matches the warehouse.
{
  "run_id": "20261023T094709Z-e8f5f639",
  "command": "check",
  …
  "status": "succeeded",
  …
  "counts": {
    "check": {
      "ok": true,
      "complete": true,
      "version": {
        "version": "20261023T032021_bb40c533",
        "database": "D:\\Repos\\RideQueues\\.worktrees\\module-3b-lakehouse\\data\\demo\\warehouse\\versions\\20261023T032021_bb40c533.duckdb",
        "built_at": "2026-10-23T03:22:20.190987+00:00",
        "incremental": false,
        "tests_run": false,
        "held": "data\\demo\\lakehouse-check\\pinned\\20261023T032021_bb40c533.duckdb"
      },
      …
      "selected_files": 622,
      "ledger": {
        "ready": true,
        …
      },
      "differing_partitions": 0,
      …
  "isolation": {
    …
    "children": [
      {
        "started_at": "2026-10-23T09:47:10.694115+00:00",
        "available_bytes": 13164302336,
        "seconds": 42.297,
        "exit_code": 0,
        "peak_job_memory_bytes": 3532537856,
        "peak_working_set_bytes": 2897186816,
        "outcome": "handed over",
        "units": 7,
        "reported": true
      },
      {
        "started_at": "2026-10-23T09:47:53.033725+00:00",
        "available_bytes": 13120167936,
        "seconds": 5.297,
        "exit_code": 0,
        "peak_job_memory_bytes": 1811152896,
        "peak_working_set_bytes": 837513216,
        "outcome": "succeeded",
        "units": 6,
        "reported": true
      }
    ],
    …
}
exit code 0
```

The parent pinned version `20261023T032021_bb40c533` and wrote its selection, 622
raw files, before any child started. The Spark child ran the ledger and built
silver's six tables into `lakehouse-check/silver/` (seven units), then handed
over before the first comparison; the second child, which never started a JVM,
compared the six tables in about five seconds at 1,727 MB committed.

This output, and the checks of exercise c, ran before a fix from the build's
review (K3, decision B12): a check now runs bronze's open queries first. Its
plan then lists them under the Spark child, after "A Spark child: first
bronze's open queries, so that bronze holds every file the version loaded,",
one line per table as in J10 a; the child's log starts with their `Bronze ...`
lines, its unit count grows by one per query, and the record gains
`counts.bronze`. On this demo on 2026-10-23 those would be the three days
bronze keeps open for each busy dataset (2026-10-21 to 2026-10-23), and
`parks`. Questions: why does `ride_versions` have 4
partitions (F2.6 b)? What is `held`, and is it still there afterwards?

**c) Plant a difference.**

The check proves bronze holds the right files; this exercise shows what it does
when bronze holds a wrong value. Save as `lab_k_plant.py`:

```python
"""Part K, exercise c: plant one wrong wait in bronze, or put bronze back (`restore`)."""

import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from ridequeues.config import Settings
from ridequeues.lakehouse.layout import Lakehouse, writer_lock
from ridequeues.lakehouse.spark import get_spark

settings = Settings(data_dir=Path("data/demo"))
table = Path("data/demo/lakehouse/bronze/wait_times").absolute().as_posix()
spark = get_spark(settings)
# Like every lakehouse writer, this script takes the writer lock first (H2).
with writer_lock(Lakehouse(settings), "walkthrough: plant a difference"):
    bronze = DeltaTable.forPath(spark, table)
    if sys.argv[1:] == ["restore"]:
        # Bronze is append-only, so its only UPDATE commits are this script's.
        first = bronze.history().where("operation = 'UPDATE'").agg({"version": "min"}).first()[0]
        bronze.restoreToVersion(first - 1)
        print(f"restored version {first - 1}")
    else:
        row = (
            spark.read.format("delta")
            .load(table)
            .where("park_id = 4 AND wait_minutes = 30")  # the first such row, whatever the day
            .orderBy("observed_at", "ride_id")
            # As text in the session's zone, UTC: collected timestamps are in this PC's zone.
            .withColumn("at", F.date_format("observed_at", "yyyy-MM-dd HH:mm"))
            .first()
        )
        bronze.update(
            f"_source_file = '{row._source_file}' AND _source_row = {row._source_row}",
            {"wait_minutes": "wait_minutes + 5"},
        )
        print(f"planted: park {row.park_id}, ride {row.ride_id} at {row.at} UTC: 30 is now 35")
    bronze.history(1).select("version", "operation").show()  # the newest commit
```

```bash
$PY $LAB/lab_k_plant.py
$PY -m ridequeues.cli --data-dir data/demo lakehouse check --against-warehouse --isolated > $LAB/check.json; echo "exit code $?"
$PY -c "import json, sys; d = json.load(open(sys.argv[1]))['counts']['check']['tables']['wait_readings']['differences'][0]; print(json.dumps(d, indent=2))" $LAB/check.json
```

The script's output, the check's standard error without its Spark lines, the
exit code, then the difference (sample rows shortened):

```text
planted: park 4, ride 2703 at 2026-09-26 07:30 UTC: 30 is now 35
+-------+---------+
|version|operation|
+-------+---------+
|     33|   UPDATE|
+-------+---------+

Isolated lakehouse check against warehouse version 20261023T032021_bb40c533: memory cap 4500m, RAM reserve 2g, CPU priority idle
  A Spark child: the ledger, then silver from the 622 raw files the version loaded, into data\demo\lakehouse-check\silver
  Then a DuckDB child: each table compared partition by partition, every park and day
2026-10-23 03:07:20,117 INFO Isolated run waiting 30 s: memory
…
2026-10-23 03:16:52,103 INFO Isolated run waiting 30 s: memory
2026-10-23 03:17:22,167 INFO Isolated child started (its gate is process 57392)
2026-10-23 03:18:13,971 INFO Isolated child ended: exit code 0, handed over
2026-10-23 03:18:14,018 INFO Isolated run waiting 30 s: memory
…
2026-10-23 03:20:14,184 INFO Isolated run waiting 30 s: memory
2026-10-23 03:20:44,240 INFO Isolated child started (its gate is process 60688)
2026-10-23 03:20:52,369 INFO Isolated child ended: exit code 0, succeeded
Lakehouse check against warehouse version 20261023T032021_bb40c533
  parks: 8 partitions, none differs
  poll_log: 29 partitions, none differs
  wait_polls: 1 of 29 partitions differ
    2026-09-26: 1 row only in silver, 1 only in dbt
  complete_polls: 29 partitions, none differs
  ride_versions: 4 partitions, none differs
  wait_readings: 1 of 29 partitions differ
    2026-09-26: 1 row only in silver, 1 only in dbt
Silver differs from the warehouse in 2 partitions.
exit code 1
{
  "partition": "2026-09-26",
  "silver_rows": 29994,
  "dbt_rows": 29994,
  "only_in_silver": {
    "count": 1,
    "samples": [
      {
        "observation_key": "6a50a47aa2d30a778b7dc6d7648912b5",
        "ride_key": "f19fb3230cd09e44e81bb974ad934875",
        "park_id": 4,
        "ride_id": 2703,
        "ride_name": "Le Passage Enchant\u00e9 d'Aladdin",
        …
        "observed_at": "2026-09-26T07:30:00+00:00",
        "last_observed_at": "2026-09-26T07:35:00+00:00",
        "wait_minutes": 35,
        "is_open": true,
        "poll_count": 2,
        "source_conflict": true,
        …
      }
    ]
  },
  "only_in_dbt": {
    "count": 1,
    "samples": [
      {
        "observation_key": "6a50a47aa2d30a778b7dc6d7648912b5",
        …
        "wait_minutes": 30,
        "is_open": true,
        "poll_count": 2,
        "source_conflict": false,
        …
      }
    ]
  },
  "drift": 0,
  "explained": false
}
```

Bronze's version numbers depend on its history: this demo's bronze had been
planted and restored twice before. This check spent more time waiting than
working: the live service's hourly `dbt run` was committing about 20 GB, so the
parent waited ten minutes for room before the Spark child and two and a half
before the DuckDB child (750 seconds in all, within the 30-minute pause limit).
The ledger passed (the same files with the same row counts), so silver was
built, and the hash sums flagged exactly one partition in each table built from
that row; `EXCEPT ALL` then named the row on both sides. In `wait_readings` one
changed wait changed a second column: two polls received that reading, now with
two different waits, so silver calls it a `source_conflict`. Triage found no
drift, so the difference is silver's own (here, bronze's). Now put bronze back
and check again:

```bash
$PY $LAB/lab_k_plant.py restore
$PY -m ridequeues.cli --data-dir data/demo lakehouse check --against-warehouse --isolated > /dev/null; echo "exit code $?"
```

```text
restored version 28
+-------+---------+
|version|operation|
+-------+---------+
|     34|  RESTORE|
+-------+---------+

Isolated lakehouse check against warehouse version 20261023T032021_bb40c533: memory cap 4500m, RAM reserve 2g, CPU priority idle
  A Spark child: the ledger, then silver from the 622 raw files the version loaded, into data\demo\lakehouse-check\silver
  Then a DuckDB child: each table compared partition by partition, every park and day
2026-10-23 03:22:04,755 INFO Isolated child started (its gate is process 33928)
2026-10-23 03:22:23,267 INFO Isolated child ended: exit code 75, stopped: memory pressure
2026-10-23 03:22:23,318 INFO Isolated run waiting 30 s: memory
2026-10-23 03:22:53,358 INFO Isolated run waiting 30 s: memory
2026-10-23 03:23:23,411 INFO Isolated child started (its gate is process 59824)
2026-10-23 03:24:00,739 INFO Isolated child ended: exit code 0, handed over
2026-10-23 03:24:00,802 INFO Isolated child started (its gate is process 58764)
2026-10-23 03:24:07,452 INFO Isolated child ended: exit code 0, succeeded
Lakehouse check against warehouse version 20261023T032021_bb40c533
  parks: 8 partitions, none differs
  poll_log: 29 partitions, none differs
  wait_polls: 29 partitions, none differs
  complete_polls: 29 partitions, none differs
  ride_versions: 4 partitions, none differs
  wait_readings: 29 partitions, none differs
Silver matches the warehouse.
exit code 0
```

This time memory ran short during the check itself: the first Spark child
stopped after two units (the ledger and `parks`), the parent waited a minute,
and a second child built the other five tables, following the journal, before it
handed over. `RESTORE` is a Delta commit like any other: it makes version 28's
files the table again and keeps the whole history (C2). Questions: why did
neither `complete_polls` nor `ride_versions` differ? Which of the ledger's lists
would a changed row count have filled, and would silver have been built?

**d) What the check leaves behind.**

Save as `lab_k_inside.py`:

```python
"""Part K, exercise d: what the last check left in lakehouse-check/, and what its record says."""

import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

selection = Path("data/demo/lakehouse-check/selection.parquet")
version = pq.read_metadata(selection).metadata[b"ridequeues.version"].decode()
print("The selection of version", version)
for dataset, files, empty, rows, batches in duckdb.sql(f"""
    SELECT dataset, count(*), count(*) FILTER (WHERE row_count = 0), sum(row_count),
      count(DISTINCT batch_id)
    FROM '{selection.as_posix()}' GROUP BY ALL ORDER BY dataset
""").fetchall():
    print(f"  {dataset:15} {files:>4} files ({empty} empty), {rows:>9,} rows, {batches} batches")

records = (
    json.loads(p.read_text(encoding="utf-8"))
    for p in Path("data/demo/lakehouse/_runs").glob("*.json")
)
record = max((r for r in records if r["command"] == "check"), key=lambda r: r["run_id"])
report = record["counts"]["check"]
print(f"Run {record['run_id']}: {record['status']}, ok {report['ok']}, scope {report['scope']}")
ledger = report["ledger"]
print("Ledger ready:", ledger["ready"])
for name, files in ledger["datasets"].items():
    print(f"  {name:15} {files['loaded']:>4} files with rows loaded, {files['matched']:>4} matched")
for name, table in report["tables"].items():
    differ = len(table["differences"])
    print(
        f"{name:15} {len(table['partitions']):>3} partitions, {table['silver_rows']:>9,} rows in "
        f"silver, {table['dbt_rows']:>9,} in {table['relation']}, {differ} differ"
    )
```

```bash
ls data/demo/lakehouse-check data/demo/lakehouse-check/pinned
$PY $LAB/lab_k_inside.py
```

```text
data/demo/lakehouse-check:
pinned
reports
selection.parquet
silver

data/demo/lakehouse-check/pinned:
The selection of version 20261023T032021_bb40c533
  collection_log   307 files (1 empty),    44,864 rows, 30 batches
  cycle_log          1 files (1 empty),         0 rows, 1 batches
  holidays           1 files (1 empty),         0 rows, 1 batches
  operating_hours    1 files (1 empty),         0 rows, 1 batches
  park_registry      1 files (1 empty),         0 rows, 1 batches
  parks              2 files (1 empty),         8 rows, 2 batches
  ride_overrides     1 files (1 empty),         0 rows, 1 batches
  wait_times       307 files (1 empty), 1,742,492 rows, 30 batches
  weather            1 files (1 empty),         0 rows, 1 batches
Run 20261023T102203Z-7755e393: succeeded, ok True, scope {'parks': None, 'since': None}
Ledger ready: True
  wait_times       306 files with rows loaded,  306 matched
  collection_log   306 files with rows loaded,  306 matched
  parks              1 files with rows loaded,    1 matched
  park_registry      0 files with rows loaded,    0 matched
  weather            0 files with rows loaded,    0 matched
  operating_hours    0 files with rows loaded,    0 matched
  cycle_log          0 files with rows loaded,    0 matched
  holidays           0 files with rows loaded,    0 matched
  ride_overrides     0 files with rows loaded,    0 matched
parks             8 partitions,         8 rows in silver,         8 in stg_parks, 0 differ
poll_log         29 partitions,    44,864 rows in silver,    44,864 in stg_collection_log, 0 differ
wait_polls       29 partitions, 1,742,492 rows in silver, 1,742,492 in stg_wait_times, 0 differ
complete_polls   29 partitions,    44,822 rows in silver,    44,822 in int_complete_polls, 0 differ
ride_versions     4 partitions,       319 rows in silver,       319 in dim_ride, 0 differ
wait_readings    29 partitions,   871,380 rows in silver,   871,380 in fact_wait_observation, 0 differ
```

Each dataset has one empty file, `<dataset>/_schema.parquet`: the collector, the
demo and the warehouse build write one first, so that a dataset with no data yet
can still be read with its types (`initialize_raw` and `initialize_optional_raw`).
It lands no row in bronze, so the ledger counts only the files with rows, 613 of
the 622. The six light
datasets are in both lists although the demo has no data for them. Questions: why must the
ledger leave the empty files out rather than call them missing in bronze? The
`pinned` folder is empty: when did the hard link go, and what kept the version's
file safe until then?

**e) The tie step's plan.** DuckDB only, on a made-up raw table (decision B18).
Save as `lab_k_ties.py`:

```python
"""Part K, exercise e: the tie step ranks only the keys with more than one raw row."""

import json

import duckdb

from ridequeues.lakehouse.equivalence import TABLES, _tied_groups

db = duckdb.connect()
db.sql("SET TimeZone = 'UTC'")
# A thousand failed polls of park 1, each logged once; then poll c7 logged again,
# at the same time, with another error: the one tied group.
db.sql("""
    CREATE TABLE raw_collection_log AS
    SELECT 'c' || i AS cycle_id, 1 AS park_id,
        TIMESTAMPTZ '2026-10-01 12:00:00+00' + i * INTERVAL 5 MINUTE AS observed_at,
        500 AS http_status, 0 AS ride_count, 1.0 AS duration_ms, 'timeout' AS error,
        false AS is_demo
    FROM range(1000) AS t(i)
""")
db.sql("""
    INSERT INTO raw_collection_log
    SELECT * REPLACE ('reset' AS error) FROM raw_collection_log WHERE cycle_id = 'c7'
""")

# The step as it was: every raw row is ranked.
OLD = """
    SELECT cycle_id, park_id FROM (
      SELECT DISTINCT cycle_id, park_id, observed_at, http_status, ride_count,
        duration_ms, error, is_demo
      FROM (SELECT *, rank() OVER (PARTITION BY cycle_id, park_id ORDER BY observed_at DESC)
              AS _rank FROM raw_collection_log)
      WHERE _rank = 1)
    GROUP BY ALL HAVING count(*) > 1
"""
spec = TABLES["poll_log"]
NEW = _tied_groups(spec, spec.ties)
REPEATED = """
    SELECT count(*) FROM raw_collection_log WHERE hash(cycle_id, park_id) IN
      (SELECT hash(cycle_id, park_id) FROM raw_collection_log GROUP BY ALL HAVING count(*) > 1)
"""


def below_the_window(sql: str) -> list[str]:
    """The plan's operators from the WINDOW down, indented by depth, with join types."""
    plan = json.loads(db.sql(f"EXPLAIN (FORMAT JSON) {sql}").fetchall()[0][1])
    lines: list[str] = []

    def walk(node: dict, depth: int, below: bool) -> None:
        name = node["name"].strip()
        below = below or name == "WINDOW"
        if below:
            join = node.get("extra_info", {}).get("Join Type", "")
            lines.append("  " * depth + f"{name} {join}".strip())
        for child in node.get("children", []):
            walk(child, depth + 1 if below else 0, below)

    for root in plan:
        walk(root, 0, False)
    return lines


print("Tied groups, old:", db.sql(OLD).fetchall(), " new:", db.sql(NEW).fetchall())
print(
    "Rows the window ranks, old:",
    db.sql("SELECT count(*) FROM raw_collection_log").fetchone()[0],
    " new:",
    db.sql(REPEATED).fetchone()[0],
)
for name, sql in (("old", OLD), ("new", NEW)):
    print(f"Below the window, {name}:")
    print("\n".join("  " + line for line in below_the_window(sql)))
```

```bash
$PY $LAB/lab_k_ties.py
```

```text
Tied groups, old: [('c7', 1)]  new: [('c7', 1)]
Rows the window ranks, old: 1001  new: 2
Below the window, old:
  WINDOW
    SEQ_SCAN
Below the window, new:
  WINDOW
    HASH_JOIN SEMI
      SEQ_SCAN
      PROJECTION
        FILTER
          HASH_GROUP_BY
            PROJECTION
              SEQ_SCAN
```

Both forms find poll c7. The old one ranks every raw row: 1,001 here, and about
45 million in the live `raw_wait_times`. The new one ranks the two rows of the
one repeated key, because its window sits on a semi join whose other side groups
the hash of the keys (`HASH_GROUP_BY`) and keeps the hashes of two or more rows
(`FILTER`). Questions: why must a repeated key reach the window with all of its
rows, not only its first ones? What would a semi join on the keys with `=` do to
a key with a NULL part, and why does `IN` on the hash not have that problem?

---

## Appendix B: Making Spark work on Windows, one error at a time (optional)

Spark expects a POSIX system. On Windows, Hadoop's local file system sets file
permissions by running `winutils.exe` and checks them through `hadoop.dll`,
native helpers that Hadoop does not ship and that this PC does not have. Before
this module the roadmap therefore planned to run Spark under WSL 2. The
2026-10-22 Windows Spark probe
instead took Spark 4.2 and Delta 4.4.1 to native Windows, one error at a time.

### B1. The probe's errors, in order

1. **"Connection reset" from Python workers.** The old Windows failure of the
   Spark tests. PySpark starts Python workers with `PYSPARK_PYTHON`, by default
   `python3`, and on this PC the only `python3` on `PATH` is the Microsoft Store
   stub in `WindowsApps`, not an interpreter. The worker dies at once, and the
   JVM, waiting for it on a socket, sees the connection reset. Setting
   `PYSPARK_PYTHON` to the project's interpreter fixed it; all the existing
   Spark tests then passed. *Lesson: PySpark is two kinds of process, and only
   the JVM was ever configured.*
2. **Spark would not start with Delta from `spark.jars.packages`.** Packages are
   downloaded by Ivy and handed to `SparkContext.addFile`, which sets each jar's
   permissions through Hadoop's `chmod`, which needs `winutils.exe`. A plain
   session without packages started with only the "Did not find winutils.exe"
   warning. *Lesson: the failing step was jar delivery, not Spark.*
3. **`ClassNotFoundException: Class com.globalmentor.apache.hadoop.fs.BareLocalFileSystem
   not found`.** With the shim jar also delivered as a package, Spark's launcher
   needed the file-system class before Ivy's jars joined the class path (probe
   log, 2026-10-22 00:31). Putting every jar on `spark.driver.extraClassPath`
   fixed both errors; in local mode the driver is the only JVM, so that class
   path is the whole story. *Lesson: when a setting is read matters as much as
   its value.*
4. **Parquet written natively.** `com.globalmentor:hadoop-bare-naked-local-fs:0.1.0`
   is a three-class jar on Maven Central whose `BareLocalFileSystem` reads and
   writes local files through plain Java and ignores POSIX permissions. With
   `spark.hadoop.fs.file.impl` pointing at it, Spark wrote and read Parquet.
5. **Delta commits and streaming checkpoints still reached `winutils.exe`.**
   Both write through Hadoop's *other* file API, `FileContext`, which ignores
   `fs.file.impl`. Two settings redirect them to the file system above:
   `spark.delta.logStore.file.impl=io.delta.storage.LocalLogStore` and
   `spark.sql.streaming.checkpointFileManagerClass=...checkpointing.FileSystemBasedCheckpointFileManager`.
   In Spark 4.2 the class lives in the `checkpointing` package; the older name
   in Spark 3 posts, without it, is not in Spark 4.2's jar. *Lesson: one library
   can have two doors to the same files.*
6. **Everything ran.** Delta write, append, `MERGE`, `OPTIMIZE` and `VACUUM`; a
   stream with `availableNow` and a checkpoint that ingested 6 rows, 0 more on a
   rerun, then exactly the 3 rows of one new file; and DuckDB 1.5.5's
   `delta_scan` read the tables.

The session factory sets one more thing, `hadoop.home.dir`, to an empty folder.
It does not silence Hadoop's start-up warning; it only changes its text from
"HADOOP_HOME and hadoop.home.dir are unset" to naming the missing
`...\hadoop-home\bin\winutils.exe`. Nothing ever runs that file. One more quirk
seen while writing this walkthrough: a *batch* read of a path with a glob
(`spark.read.parquet(".../park_id=*/dt=*")`) logs a long
`WARN FileStreamSink: Assume no metadata directory` with
`java.nio.file.InvalidPathException: Illegal char <*>`, because the shim cannot
turn a glob into a Java path while Spark checks whether the folder was written
by a streaming query. It is harmless, and bronze's streaming reads do not
trigger it.

### B2. What the probe did not reach

No probe table passed 10 versions, so Delta never wrote a log checkpoint through
the shim; no stream passed 10 micro-batches, so the source log never compacted;
and the shim was built in 2022 for Hadoop 3.3.4, by one maintainer, and runs on
Spark 4.2's Hadoop 3.5.0 (spec D4). 3a added Windows tests for exactly these
(25 commits, 25 micro-batches) before anything relied on them; both pass here.
Part C's bronze history went past 20 versions with checkpoints at 10 and 20.

### B3. Exercises

**a) Let Spark choose its own Python.** Save as `lab_b_python.py`. It uses a
plain session, not the factory, and removes the variable the factory sets:

```python
"""Appendix B, exercise a: let Spark choose its own Python, as it did before the probe."""

import os
import tempfile

os.environ.pop("PYSPARK_PYTHON", None)  # what get_spark would set
os.environ.pop("PYSPARK_DRIVER_PYTHON", None)

from pyspark.sql import SparkSession  # noqa: E402

with tempfile.TemporaryDirectory(prefix="rq-python-", ignore_cleanup_errors=True) as scratch:
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", scratch)
        .getOrCreate()
    )
    print("Python workers start as:", spark.sparkContext.pythonExec)
    print("JVM-only work:", spark.range(3).count(), "rows")
    try:  # a Python function must run in a Python worker process
        print(spark.sparkContext.parallelize([1, 2, 3]).map(lambda n: n * 10).collect())
    except Exception as error:
        lines = [line.strip() for line in str(error).splitlines()]
        print("Python work failed:")
        for marker in ("Python worker exited", "Caused by: "):  # the cause, then its cause
            line = next(line for line in lines if marker in line)
            print("  " + line[line.index(marker) :][:110])
```

```bash
$PY $LAB/lab_b_python.py
```

```text
Python workers start as: python3
JVM-only work: 3 rows
Python work failed:
  Python worker exited unexpectedly (crashed). Consider setting 'spark.sql.execution.pyspark.udf.faulthandler.en
  Caused by: java.net.SocketException: Connection reset
```

Questions: why did `spark.range(3).count()` work? Run
`powershell -Command "Get-Command python3 -All"`: what is the `python3` Spark
found? Why must workers run the same Python version as the driver?

**b) Take one Windows setting away.** Save as `lab_b_without.py`. It puts one of
the three settings back to Spark's or Delta's default, then tries a Parquet
write, a Delta write and a stream into Delta in a temporary folder:

```python
"""Appendix B, exercise b: put one Windows setting back to Spark's default and see what breaks.

Usage: python lab_b_without.py none|shim|logstore|checkpoint
"""

import sys
import tempfile
from pathlib import Path

from ridequeues.config import Settings
from ridequeues.lakehouse.spark import get_spark

DEFAULTS = {  # Spark's and Delta's own values for the three Windows settings
    "none": {},
    "shim": {"spark.hadoop.fs.file.impl": "org.apache.hadoop.fs.LocalFileSystem"},
    "logstore": {"spark.delta.logStore.file.impl": "io.delta.storage.HDFSLogStore"},
    "checkpoint": {
        "spark.sql.streaming.checkpointFileManagerClass": (
            "org.apache.spark.sql.execution.streaming.checkpointing."
            "FileContextBasedCheckpointFileManager"
        )
    },
}


def reason(error: Exception) -> str:
    """The first line that names a Java or Python exception."""
    lines = [line.strip() for line in str(error).splitlines()]
    named = [line for line in lines if "Exception" in line or "Error" in line]
    first = (named or lines or [type(error).__name__])[0]
    return first.lstrip(": ")[:150]  # Py4J starts the Java part with ": "


which = sys.argv[1]
with tempfile.TemporaryDirectory(prefix="rq-without-", ignore_cleanup_errors=True) as scratch:
    root = Path(scratch)
    spark = get_spark(Settings(data_dir=root), extra_conf=DEFAULTS[which])
    print(f"without {which}:")

    def parquet() -> None:
        spark.range(5).write.parquet((root / "plain").as_posix())

    def delta() -> None:
        spark.range(5).write.format("delta").save((root / "delta").as_posix())

    def stream() -> None:
        source = spark.readStream.schema("id long").parquet((root / "plain").as_posix())
        query = (
            source.writeStream.format("delta")
            .option("checkpointLocation", (root / "ckpt").as_posix())
            .trigger(availableNow=True)
            .start((root / "streamed").as_posix())
        )
        query.awaitTermination()

    for name, step in (("Parquet write", parquet), ("Delta write", delta), ("stream", stream)):
        try:
            step()
            print(f"  {name}: ok")
        except Exception as error:
            print(f"  {name}: {reason(error)}")
```

Each setting is read when the JVM or a table first starts, so each case needs a
fresh process:

```bash
for setting in none shim logstore checkpoint; do $PY $LAB/lab_b_without.py $setting; done
```

```text
without none:
  Parquet write: ok
  Delta write: ok
  stream: ok
without shim:
  Parquet write: java.lang.RuntimeException: java.io.FileNotFoundException: Could not locate Hadoop executable: C:\Users\User\.ridequeues\spark-jars\delta-4.4.1\hadoop
  Delta write: java.lang.RuntimeException: java.io.FileNotFoundException: Could not locate Hadoop executable: C:\Users\User\.ridequeues\spark-jars\delta-4.4.1\hadoop
  stream: java.lang.UnsatisfiedLinkError: 'boolean org.apache.hadoop.io.nativeio.NativeIO$Windows.access0(java.lang.String, int)'
without logstore:
  Parquet write: ok
  Delta write: java.lang.RuntimeException: java.io.FileNotFoundException: Could not locate Hadoop executable: C:\Users\User\.ridequeues\spark-jars\delta-4.4.1\hadoop
  stream: [STREAM_FAILED] Query [id = aa255a07-815f-4bee-a634-0a52b9e36e83, runId = 2e4b32b3-e2d1-4ad4-a3fa-7022a42adf96] terminated with exception: java.io.Fil
without checkpoint:
  Parquet write: ok
  Delta write: ok
  stream: java.lang.RuntimeException: java.io.FileNotFoundException: Could not locate Hadoop executable: C:\Users\User\.ridequeues\spark-jars\delta-4.4.1\hadoop
```

Questions: without the shim, the stream fails differently from the writes;
which of the two native helpers in this appendix's introduction does
`NativeIO$Windows` stand for? Without `LocalLogStore`, why does the Parquet
write still work? Which single setting would you remove to reproduce the
probe's step 5 for streams only?

---

## Appendix I: WSL 2 and Ubuntu (optional)

### I1. Why it is optional

**WSL 2** (Windows Subsystem for Linux) runs a real Linux kernel in a light
virtual machine that Windows manages, with a Linux distribution such as Ubuntu
on top. It is how Spark's Linux defaults could run on this PC, as they do in CI
and on Databricks. 3a does not need it (spec D2): Spark runs natively on Windows
(Appendix B), and CI's Linux job covers Linux. A live job in WSL would also read
millions of small files through `/mnt/d`, the bridge from Linux to Windows
drives, which is slow for many small files. WSL 2 is not installed here;
installing it needs an administrator and a reboot, which is the owner's call.

### I2. Running the Spark tests in Ubuntu (not run)

These steps were **not run** for this walkthrough, because WSL 2 is not
installed and installing system software was out of bounds. They follow
Microsoft's `wsl --install` and Astral's uv instructions and the commands CI's
Linux `spark` job runs; the expected results describe what the code does on
Linux, not pasted output.

1. In PowerShell as administrator: `wsl --install -d Ubuntu-24.04`, reboot,
   then open Ubuntu and create a Linux user.
2. In Ubuntu: `sudo apt update && sudo apt install -y openjdk-17-jre-headless git`,
   then install uv with `curl -LsSf https://astral.sh/uv/install.sh | sh`.
3. Clone the repository into the Linux file system, not `/mnt/d`. Cloning from
   the Windows repository works offline and needs no push:
   `git clone /mnt/d/Repos/RideQueues ~/src/RideQueues && cd ~/src/RideQueues && git switch module-3-lakehouse`.
4. `uv sync --frozen --extra spark`, then `uv run ridequeues lakehouse setup`.
   Expected: two jars in `~/.ridequeues/spark-jars/delta-4.4.1/` (Linux needs no
   shim) and `"java": "openjdk version \"17...`.
5. `RQ_REQUIRE=spark uv run pytest -m spark -q -rs`. Expected: every Spark test
   passes with Spark's defaults, as in CI; the Windows-only open-file test of
   `reset` has no `spark` marker and is not selected.

### I3. Exercise

**a) See what Linux would get, from Windows.** This builds the factory's
settings for both platforms without starting a JVM (`_conf` is the private
function `get_spark` uses). Save as `lab_i_linux.py`:

```python
"""Appendix I: the settings the session factory gives Linux, beside Windows' (starts no Spark)."""

from pathlib import Path

from ridequeues.config import Settings
from ridequeues.lakehouse import jars
from ridequeues.lakehouse.spark import _conf  # the factory's settings, before any JVM starts

settings = Settings(data_dir=Path("data/demo"))
windows, linux = _conf(settings, windows=True), _conf(settings, windows=False)
print("Linux jars:", [jar.name for jar in jars.jars_for(windows=False)])
for key in sorted(set(windows) | set(linux)):
    if windows.get(key) != linux.get(key):
        print(key)
        print("  Windows:", windows.get(key))
        print("  Linux:  ", linux.get(key))
```

```bash
$PY $LAB/lab_i_linux.py
```

```text
Linux jars: ['delta-spark_4.2_2.13-4.4.1.jar', 'delta-storage-4.4.1.jar']
spark.delta.logStore.file.impl
  Windows: io.delta.storage.LocalLogStore
  Linux:   None
spark.driver.extraClassPath
  Windows: C:\Users\User\.ridequeues\spark-jars\delta-4.4.1\delta-spark_4.2_2.13-4.4.1.jar;…\delta-storage-4.4.1.jar;…\hadoop-bare-naked-local-fs-0.1.0.jar
  Linux:   C:\Users\User\.ridequeues\spark-jars\delta-4.4.1\delta-spark_4.2_2.13-4.4.1.jar;…\delta-storage-4.4.1.jar
spark.driver.extraJavaOptions
  Windows: -XX:ActiveProcessorCount=2 -Dhadoop.home.dir=C:/Users/User/.ridequeues/spark-jars/delta-4.4.1/hadoop-home
  Linux:   -XX:ActiveProcessorCount=2
spark.hadoop.fs.file.impl
  Windows: com.globalmentor.apache.hadoop.fs.BareLocalFileSystem
  Linux:   None
spark.sql.streaming.checkpointFileManagerClass
  Windows: org.apache.spark.sql.execution.streaming.checkpointing.FileSystemBasedCheckpointFileManager
  Linux:   None
```

On real Linux the class path is joined with `:` and the jars sit under your
Linux home folder.
Questions: which three settings does Linux leave to Spark, and why is that
enough there? Which line would change if Linux someday needed a jar Windows
does not?

---

## Decisions to confirm

**Confirmed by the owner on 2026-10-24:** every decision listed by 2026-10-24
is accepted as built.

Choices made while writing this walkthrough, without the owner:

| # | Decision | Why | Alternatives |
| --- | --- | --- | --- |
| W1 | Exercise scripts are printed in the walkthrough and saved outside the repository (`~/rq-lab`) | As in the hygiene walkthrough; the repository holds no scratch scripts | A `docs/lakehouse_lab/` folder of scripts |
| W2 | Part F's exercise c also runs on the edge-case dataset, in a temporary folder | The demo shows no difference at all, which is the lesson but not the whole exercise | The demo only |
| W3 | Appendix I is written but not run | WSL 2 is not installed, and installing it was out of bounds | Leave the appendix out until WSL is installed |
| W4 | Part F's exercise c has a folded answer block; other questions stay open | Predictions need checking; earlier walkthroughs leave questions open | No answers, or answers everywhere |
| W5 | The `check` gap of H4 is recorded, not fixed, in 3a | Found while writing this walkthrough; the fix needs a decision about raw retention | Fix it now |
| W6 | Parts F2, J and K were run in the 3b worktree on its own demo; parts A to D and F to H keep 3a's outputs | Their lessons do not change with 3b's code, and the status note says what differs | Run every part again on 3b |
| W7 | The ride-history part is "Part F2", with sections F2.1 to F2.6 | The 3b spec names it F2; Part F already has a section F2, so the intro and the part's first lines say which is which | Continue Part F as sections F6 to F11 |
| W8 | Exercise J10 c uses `isolation.py`'s private `_WindowsJob` to show the launcher race | Seeing the escape makes the gate's reason concrete; the script says it is for experiments only | Quote the review's probe without an exercise |
| W9 | Exercise K9 c plants a difference in the demo's bronze with a Delta `UPDATE` and undoes it with `RESTORE` | No copy of the demo is needed, and it shows `RESTORE` | Work on a copy of the demo under `$LAB` |
| W10 | Outputs stay as they happened beside the live service, including the memory-pressure stops and waits in exercises J10 a and K9 c | How the guards behave beside the real service is the lesson | Rerun at a quiet hour |
| W11 | Part E's exercises write their own synthetic dataset, `data/evidence-lab`, with a `demo.json` marker | The demo has no evidence, and the lakehouse commands refuse a folder without the marker; the data is made up, as a demo's is | Give `ridequeues demo` evidence of its own; or run the exercises through Python only, as part F's exercise c does |
| W12 | A Queue-Times body with a key given twice is recorded as a known limit of the reconciliation, not fixed | Found while writing part E (exercise d): bronze calls the body a parse error and counts no rides, while the service's parser keeps the last value and lands them, so `check` reports `evidence_count_mismatch`. The spec makes a repeated key a parse error on purpose; changing the count needs a decision | Count such a body with a lenient parse; or leave parse errors out of the count when their poll landed rows |

Choices made while building 3b, beyond its spec (the plan's "Found in" notes have
the details):

| # | Decision | Why | Alternatives |
| --- | --- | --- | --- |
| B1 | An isolated run's plan counts files from the compaction manifest, not from the day folders' listings the spec names | Listing would scan the live raw tree, about seven million files (review finding 1) | List the day folders; print no counts |
| B2 | A journal (`_runs/<run_id>.journal`) fixes an isolated run's plan and records each finished unit (J5) | Silver has no checkpoints: without it a restarted child rebuilds every table, and `--max-days` counts again | Resume from checkpoints and seals only |
| B3 | A run that ends before its plan is done has the status `stopped` and exits 3 | Tells "run it again" apart from a failure (1) and from done (0) | Exit 1, or 0 with a flag in the record |
| B4 | `--max-minutes` is checked in the child at each unit boundary too, not only before each child | The spec says it "stops starting new units" | Check before each child only |
| B5 | After ending a child for a tested build, the parent waits for the build to end, within the pause limit, then starts the next child | The spec only says to end the job; carrying on is what lets a long run finish | Stop the run there |
| B6 | The live check holds its version with a hard link and runs in a Spark child, then a DuckDB child (K2, K8) | The second process must attach the version again, and Windows lets the publisher delete it meanwhile | One process for every step, with DuckDB under the JVM's grown heap |
| B7 | The ledger is `ready` only when no file's row count differs, besides the spec's two lists | Silver from such a bronze cannot match dbt | The spec's two lists only |
| B8 | Children keep numpy's default OpenBLAS threads (J9) | Changing the children's environment is the owner's call | `OPENBLAS_NUM_THREADS=1` for the children, freeing about 600 MB of the cap |
| B9 | Triage compares each reading's sorted list of `ride_key` values, and drift alone keeps `ok` false (K7) | A reading in two overlapping versions is stored twice; the spec confirms drift with an owner-run rebuild | Compare row by row; count explained drift as a match |
| B10 | `status`, plain `check`, `maintain` and `reset` have no `--live` | They start Spark uncapped in the command's own process, and plain `check` lists every raw folder | Isolate them as well (a follow-up) |

Choices made while fixing the build review's findings (2026-10-23):

| # | Decision | Why | Alternatives |
| --- | --- | --- | --- |
| B11 | The tested-build guard counts this dataset's tested build and that of any dataset that is not a demo by its dbt variables (`is_demo` not true), not only this dataset's (J7) | The spec has every isolated run yield to the live tested build; a run on a demo cannot tell where the live warehouse is, and the service's build says `is_demo` false. It needs only the process list | A setting naming the live dataset; a check for `demo.json` beside the build's warehouse (a file read); every tested build on the PC |
| B12 | A check runs the bronze queries `lakehouse bronze` would run now, after it pins the version and before the ledger (K3); the ledger's `reopen` names the sealed days among the missing files' | Beside a running service the newest version always loaded files that landed after bronze's last listing of today, so the ledger would almost never be ready; the check already holds the writer lock | Pause the model worker for each check; start each check right after a bronze run that began after the last publish; ingest only the open days the ledger finds missing, then run the ledger again |
| B13 | A check stops before it starts when the file system refuses the hard link that holds its version (K2) | Nothing else keeps the version's file for the hours a live check takes, and its comparison would fail at the end | Attach the version by name with a warning (the first build); keep a plain read handle open in the parent, which makes the publisher's delete fail |
| B14 | An isolated check's parent waits for the guards before it pins its version, then pins, selects and plans at a child's CPU, I/O and memory priorities (`isolation.lowered`) (K8) | The selection reads the whole compaction manifest, about seven million rows live, and ran at the terminal's normal priorities even during a tested build or with `--max-minutes 0` | Make the pin and the selection the first unit of the first child, capped too (the parent would learn the version from the journal) |
| B15 | Each isolated child's standard output goes to the parent's standard error, and the check's DuckDB connections turn the progress bar off (J10 f) | A command's standard output must hold its JSON alone: a JVM dying at its start printed its banner there, and DuckDB imported under `python -c` draws a bar there for any query over 2 seconds (probed; under `ridequeues` or `python -m` it does not) | A log file per child in `_runs/`; keep sharing standard output and list the exceptions |
| B16 | `--live` checks that PR #6 is merged into the checkout it runs from (its module), not that the running service was restarted with it (J8) | Which code a running process loaded can only be guessed, from its start time against the merge; the operator's checklist has the restart | Compare the service supervisor's start time with `atomic_files.py`'s modification time (read-only psutil) |

Choices made while fixing the live check's comparison memory (2026-10-27), still
to confirm:

| # | Decision | Why | Alternatives |
| --- | --- | --- | --- |
| B17 | A comparison child sets aside 768 MiB of the cap for the process and gives DuckDB three quarters of what is left, at least 256 MiB (K8) | The cap counts everything the child commits, `memory_limit` binds only DuckDB's buffer manager, and the process commits about 700 MB before DuckDB holds any data; the cap less 512 MiB reached the cap in run `20261025T023403Z-c6bd7b80`. The last quarter is sized for the default cap: at live size DuckDB committed about 0.4 GiB beyond its limit whatever the limit was | The cap less 1 GiB; a `memory_limit` from the child's measured commit; `OPENBLAS_NUM_THREADS=1` for the children with the old rule (B8); a separate, larger cap for the comparison child |
| B18 | The tie step ranks only the rows whose `hash()` of the keys at least two raw rows share (G2) | The result is exactly the same, and grouping one 64-bit hash needs about half the memory of grouping the keys | Group by the keys and semi join with `IS NOT DISTINCT FROM` (as exact, about twice the memory); keep ranking every raw row |

Choices made while writing Part F3 (3c-A):

| # | Decision | Why | Alternatives |
| --- | --- | --- | --- |
| W13 | The incremental part is "Part F3", with sections F3.1 to F3.11 | The 3c plan names it F3, as the 3b spec named F2; Part F already has a section F3, so the part's first lines say which is which (as W7) | Part F4; sections F6 onwards of Part F |
| W14 | Part F3's exercises work on a copy of the demo's raw files, `data/demo-f3`, removed at the end | They land raw files, and raw is immutable: `ridequeues demo` never rewrites it, so the demo itself could only be deleted and generated again | Land in `data/demo` and regenerate it afterwards |
| W15 | Exercise d's time-zone correction is made up (Magic Kingdom to Chicago) | Local times then visibly move. The one correction the recorded catalogue could use, Efteling from `Europe/Berlin` to `Europe/Amsterdam`, has the same offsets: every poll would be recomputed and no value would change | That real correction, with nothing to see |
| W16 | Exercise e breaks the proof by commenting out one line of `refresh.py`, then undoes it with `git checkout` | One line, in the code the gate tests, shows the gate has teeth | A test-only monkeypatch of `_Work._reading_keys`; quoting the run instead of an exercise |
| W17 | Outputs stay as they happened beside the live service, including the guard's 8-minute wait for memory in exercise d's isolated check | How the guards behave beside the real service is the lesson (as W10) | Rerun at a quiet hour |

Choices made while building 3c-A, beyond its spec (the 3c plan's "Found in"
notes have the details):

| # | Decision | Why | Alternatives |
| --- | --- | --- | --- |
| R1 | `parks` takes the `_source_file`, `_source_row` tie-breakers too (F3.8) | The spec names `wait_polls` and `poll_log`; a tie in `parks` that flipped would flip the time-zone diff and differ from a full refresh | The spec's two tables only |
| R2 | The `lead`'s tie-breakers sort NULLs last, so of two versions starting at one instant the named one comes first, and silver now builds the retired row that order gives (F3.8) | Every order in silver puts NULLs last, as DuckDB does (F3's rule 1); dbt may give either row, and no fixture has the case | NULLs first; leave the tie open (the gate could then fail at random) |
| R3 | A silver table that only `OPTIMIZE` or `VACUUM` commits moved past its recorded version still counts as at it, and a refresh reads its old sides at the tables' versions as it starts (F3.9) | `maintain` vacuums silver and every refresh compacts; read strictly, each would force a full refresh. Those commits keep every row | Strict equality, with `maintain` and the compaction step recording the state again |
| R4 | Either reset, of any table, removes silver's state, a stored plan and `_ckpt/s`; a silver reset also removes the release (F3.9) | A table built again starts at version 0, so an old release or state could pair it with another refresh's tables | Only for the four bronze tables silver reads (resetting `weather` now costs one full refresh) |
| R5 | A bronze table not yet created is recorded as null, and its creation (the park registry's first file) forces a full refresh | A new table id is a changed table id; it happens once per dataset | Read a newly created table from version 0 incrementally |
| R6 | A stored plan is taken up only while the state is the one it started from, under the same fingerprint, on the same bronze tables at or past its versions, with all six silver tables, and under 6 days old; otherwise it is set aside and the state decides (F3.6) | The spec says a resumed child reuses the stored plan, not when a plan is stale; setting one aside is always safe, as a rewritten table then forces a full refresh | Always take a plan up; always discard it (a full refresh after every stop) |
| R7 | A plan is stored and the state recorded whenever any bronze table silver reads moved, even with no dirty poll (an `OPTIMIZE` alone) | `parks` is rebuilt from it, and an unrecorded commit would force a full refresh 6 days later | Do nothing, and keep the old versions |
| R8 | The plan is one JSON file, about 72 bytes a poll on the demo and 100 live (F3.6) | Simple and written in one step; a year of one park's polls after a time-zone correction is about 10 MB | A small Delta table |
| R9 | Compaction covers the days an earlier refresh's budget left, then the days the run added files to, newest first, at most 30 days an `OPTIMIZE`, none started after 120 seconds; the rest are reported as `uncompacted` and kept in the state for the next refresh (F3.7; review finding 5) | Bounds a refresh's time, and every day left is done by the next refresh, written to or not; `maintain` cannot run on live data yet, so it could not be the one to catch up | Every touched day whatever the time; leave the rest to `maintain` (OPTIMIZE of silver days holding more than one file) |
| R10 | Two costs still grow with history besides `ride_versions`: `complete_polls` is written whole, and the `wait_readings` step scans the old `wait_readings` once for the dirty readings' receipt days | Both are small next to `ride_versions` on the demo; the pilot times a refresh on real data | Partition `complete_polls`; keep each reading's receipt days in an index |
| R11 | The suite runs two property-test seeds of four to seven changes each besides `FAILED_SEEDS` (the build ran one of six to ten); the review's three adversarial inputs are kinds of the generator rather than named tests (F3.10; review finding 6) | A change costs 25 to 50 seconds on this PC, so one old seed already took 5 to 7 minutes under load; two shorter seeds try twice the worlds for about the same time. Generator kinds mix with every other kind at no cost of their own | Two or more seeds of six to ten changes (10 to 15 minutes here); a nightly run with many; named tests for each input |
| R12 | An isolated refresh that turns out to be a full one writes its tables as units of their own. Every silver commit records its fingerprint in `userMetadata`, and a full refresh that a later child finishes under another fingerprint than an earlier child's tables records no state: it removes the state and fails, so the next refresh is a full one (F3.9; review finding 2) | Whether a refresh is incremental is known only in a child, once it has read the state; a mix of two code versions' tables must never be vouched for | Make such a child start silver again from its first table; record the fingerprint per table in the journal instead of in Delta's commits |
| R13 | `check --against-full` refuses unless the state vouches for every silver table, compares every column with the partition day and no tied group let off, and uses `lakehouse-full/` (F3.10) | It reads silver at its latest versions, which must be the state's; the short folder name, because DuckDB failed on a 264-character scratch path in a deep folder (long paths are disabled on this PC) | Read silver at the state's versions by time travel and never refuse; `lakehouse-check-full/` |
| R14 | The pilot's synthetic polls go into the pilot's own bronze tables, never into raw, and its `ride_versions` build into `_timed/` (F3.10) | On the live PC raw is the live data; silver must stay as its state records it | Write raw files into the pilot's folder |
| R15 | A refresh's plan keeps its own finished steps (`done`, written after each step), and only those are skipped when it is taken up; the journal's refresh steps just tell the parent what is left (F3.6; review finding 1) | One run can follow two plans, and the journal names steps without their plan: skipping by it once recorded a release for rows silver never got. The plan's own list also lets a later run skip what an earlier one finished | Journal each step with its plan's id and skip only the same plan's |
| R16 | A refresh that finds an earlier run's plan finishes it inside its own `plan` unit, asking the guards between that plan's steps, then plans again for the bronze it landed (F3.6; review finding 3) | Otherwise that bronze waits a whole run; the pilot already did the same. An isolated run's units are fixed when it starts, so a second plan cannot get units of its own | Only say in the run record that silver is still behind bronze; units for two plans in every refresh |
| R17 | The fingerprint hashes `refresh.py` and `silver_state.py` beside `silver.py` and `rules.py`; any edit of the four costs one full refresh (F3.9; review finding 4) | The refresh's dirty sets and merges decide silver's rows too | Hash only the functions that decide rows (their source or bytecode), so comment edits are free |

## Glossary

| Term | Meaning | Where |
| --- | --- | --- |
| Action | A call that runs a plan: `count`, `collect`, `show`, a write | A2 |
| ANSI mode | Spark 4's default: invalid casts, overflow and division by zero raise errors | A4 |
| Available RAM | What processes can still get without pushing other processes' pages out | J7 |
| `availableNow` | A trigger that processes every file present, then stops | D2 |
| Backfill | Loading every day a source has ever written | J9 |
| `binaryFile` | A Spark source that reads each file whole, as bytes | E2 |
| Bronze | Raw rows as landed, plus where each came from; append-only | D1 |
| Checkpoint (Delta log) | A Parquet summary of the table every 10 commits | C1 |
| Checkpoint (streaming) | A query's progress folder: offsets, source log, commits | D3 |
| chispa | A library that compares Spark DataFrames in tests | G3 |
| Column pruning | Reading only the columns a query uses | A2 |
| Committed memory | Memory Windows has promised to back with RAM or the page file; what a job's cap limits | J1 |
| Data skipping | Skipping files whose min and max rule out a filter | C1, C3 |
| DataFrame | A table-shaped, lazy plan | A2 |
| Delta Lake | Parquet files plus a transaction log | C1 |
| Delete-then-insert merge | A `MERGE` whose source holds a delete marker for each key beside the new rows: every old row of a key goes, the new ones come in, in one commit | F3.7 |
| Dirty poll, dirty reading | A poll or reading whose silver rows a refresh recomputes | F3.3, F3.4 |
| Drift (dbt incremental) | A stored `ride_key` that the published `dim_ride` no longer gives | K7 |
| Driver | The process that plans and hands out the work | A1 |
| Evidence | The exact HTTP answers the service saves, each body beside its `.metadata.json` | E1 |
| Exactly-once | Each file's rows land once, even after a crash and a rerun | D3 |
| Executor | A process that runs tasks (none in local mode) | A1 |
| Extension (DuckDB) | An optional DuckDB feature, downloaded once into a per-user folder; `delta` reads Delta tables | C5 |
| Fingerprint (silver) | A hash of everything besides bronze's rows that decides silver's rows; a change forces a full refresh | F3.9 |
| `foreachBatch` | A streaming sink that hands each micro-batch to a Python function | E3 |
| G1 | The JVM's default garbage collector, which keeps the heap it grew | J5 |
| Gaps and islands | Finding the runs of rows that belong together, and the breaks between them | F2.2 |
| Gate | A tiny process that waits for one byte, so the parent can lower it and put it in a job before the real command starts | J3 |
| Guard | A rule that holds or stops an isolated run: room to start, memory pressure, the tested build, the pause limit, `--max-minutes` | J7 |
| Hadoop | The storage library Spark reads and writes files with | A3 |
| Hard link | A second name for the same file; the data stays until the last name goes | K2 |
| Idempotent write | A Delta append that is skipped when its writer (`txnAppId`) already committed its number (`txnVersion`) | E3 |
| Incremental refresh | Recomputing only what bronze's new rows can change, ending with exactly what a full refresh builds | F3.1 |
| Job object | A Windows kernel object that groups processes and limits them together | J2 |
| Journal | An isolated run's plan and finished units, `_runs/<run_id>.journal` | J5 |
| Launcher (venv) | The venv's `python.exe`, which starts the real interpreter a few milliseconds later | J3 |
| Lazy evaluation | Transformations build a plan; only an action runs it | A2 |
| Ledger (two-sided) | Bronze held against the exact raw files a warehouse version loaded, file by file | K3 |
| Local mode | The driver JVM runs every task itself, `local[N]` | A1 |
| Memory priority | Whose pages Windows trims first when RAM runs short: 1 (very low) to 5 | J4 |
| `MERGE` | Delta's one-commit join of a source to a table that deletes, updates or inserts rows | F3.7 |
| Micro-batch | One slice of a stream's input, committed at once | D2 |
| `OPTIMIZE` | Rewrites small files as large ones | C3 |
| Order-independent hash | A per-partition sum of row hashes: equal multisets of rows give equal sums | K5 |
| Partition (Spark) | A slice of rows in memory that one task processes | A1 |
| Partition (table) | A folder of files sharing one value, such as `_source_day` | D1 |
| Partition predicate, partition pruning | A condition naming a partitioned table's values, so that only those folders are read | F3.2, F3.7 |
| PERMISSIVE mode | `from_json`'s default: a value that does not fit its type becomes NULL, and the record goes to `_corrupt_record` | E4 |
| Pilot | A measured sample of the backfill, in a scratch lakehouse | J9 |
| Pinned version | The one published warehouse version a check reads and compares with | K2 |
| Plan (refresh) | `_state/silver_plan.json`: what one refresh reads and recomputes, stored before its first write | F3.6 |
| Predicate pushdown | Handing a filter to the file reader | A2 |
| Priority class | A process's CPU priority: idle, below normal, normal, above normal, high | J4 |
| Property test | A test that checks a property on many generated inputs | F3.10 |
| Py4J | The bridge that lets Python call the JVM | A3 |
| Python worker | A process Spark starts to run Python functions | A3, B1 |
| Raw root | The raw folder as spelled on disk, recorded beside a table's checkpoints | D3 |
| Release (silver) | `silver/_release.json`: the six table versions readers pin | F3.9 |
| Replacement character | U+FFFD (`�`), which `make_valid_utf8` puts in place of bytes that are not UTF-8 | E2 |
| Rescued data | A body's top-level keys that the schema does not declare, kept as JSON in `_rescued_data` | E4 |
| Retired row | A ride-history row for a stretch in which the ride was missing | F2.4 |
| SCD2 | A type 2 slowly changing dimension: history kept as rows with the period each was true | F2.1 |
| Seal | A marker that makes bronze skip a finished day | D5 |
| Selection | The raw files a pinned version loaded, `lakehouse-check/selection.parquet` | K3 |
| Shuffle | Moving rows between partitions, `Exchange` in a plan | A1 |
| Silver | One cleaned row per fact, built with dbt's rules | F1 |
| Sink, source | Where a stream writes, and where it reads | D2 |
| Stage, task | Work between shuffles; the work on one partition | A1 |
| `startingVersion` | The first commit a Delta stream reads, that one included | F3.5 |
| State (silver) | `_state/silver.json`: what the last refresh read from bronze and wrote | F3.9 |
| Tested build | The live service's daily `dbt build` (models and tests), about 27 GB committed | J1 |
| Three-valued logic | SQL's true, false and NULL (unknown) | F2.3 |
| Tie-breaker | A last sort column that makes an order total | F3.8 |
| Time travel | Reading an older version of a Delta table | C2 |
| Time-zone park | A park whose effective time zone changed since the last refresh | F3.3 |
| Transaction log | `_delta_log/`: the table's numbered commits | C1 |
| UDF | A Python function applied to rows by Spark | A3 |
| Unit | One step of an isolated run: a bronze day, a small source, a silver table, a comparison | J5 |
| `VACUUM` | Deletes files no version within the retention needs | C4 |
| VARIANT | Spark 4's type for any JSON value, kept with its type | E4 |
| Window function | A value per row computed from a group of rows | F2 |
| Working set | The RAM a process holds now, also called resident memory | J1 |
| Z-order | Clustering rows by several columns at once | C3 |
