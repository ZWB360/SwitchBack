# Exercise 4: streaming

Land the park catalogue in a Delta table exactly once, however often the job
runs (4a), then make it survive crashes, lost checkpoints and Windows' path
spellings (4b). This is bronze, module 3's first layer, and the local twin of
Databricks' Auto Loader.

| | Step 4a | Step 4b |
| --- | --- | --- |
| You write (in `streaming.py`) | `start_parks_stream`, `land_parks` | `land_parks_safely` (`CheckpointLost` is given) |
| Grade in the notebook | `grade("4a")` | `grade("4b")` |
| Grade in a terminal | `uv run --extra spark pytest practice/ex4_streaming/test_4a_land_parks.py -rs` | `... test_4b_recovery.py -rs` |
| Time | about 3 hours | about 2.5 hours |
| Builds on | 1a (the `_source_file` column) | 4a |

From this exercise on you may use `ridequeues.lakehouse.sources.arrow_to_spark`
and `ridequeues.ingestion.storage.PARKS_SCHEMA` for the schema.

## Why this matters

dbt loads raw files through compaction and remembers what it loaded in a ledger
table (`warehouse_loaded_batches`, `src/ridequeues/warehouse.py:161-167`). A
Structured Streaming query replaces both: its *checkpoint* remembers each file
it read, and Delta's sink skips a batch it already holds. Run with
`trigger(availableNow=True)`, it reads every new file, then stops: a batch job
that is exactly-once. On Databricks the same query uses Auto Loader
(`format("cloudFiles")`) and the same trigger (module 6). Interview question:
"How does Spark make a file ingestion exactly-once, and what happens after a crash?"

## The same ideas in Spark

| Idea | PySpark |
| --- | --- |
| a stream over files | `spark.readStream.schema(...).option(...).parquet(path)` (streams never infer a schema) |
| which files | `pathGlobFilter`, a glob path, `maxFileAge`, `maxFilesPerTrigger` |
| where a row came from | `_metadata.file_path`, `.row_index`, `.file_modification_time` |
| the sink | `df.writeStream.format("delta").outputMode("append").partitionBy(...).option("checkpointLocation", ...).trigger(availableNow=True).start(path)` |
| run it | `query.awaitTermination()`; rows read: `query.recentProgress[i].numInputRows` |

## Step 4a: your task

```python
def start_parks_stream(spark, raw_dir: Path, table: Path, checkpoint: Path, *, max_files_per_trigger: int = 1000) -> StreamingQuery
def land_parks(spark, raw_dir: Path, table: Path, checkpoint: Path) -> int
```

The raw files sit at `raw_dir/parks/dt=YYYY-MM-DD/*.parquet` (11 columns,
`PARKS_SCHEMA`). `start_parks_stream` starts the query and returns at once;
`land_parks` runs it to its end, returns the rows it read, raises if it failed.

1. **Rule 1.** A declared schema; read only `parks/dt=*/*.parquet`; no column
   from a folder name.
2. **Rule 2.** The 11 contract columns, then `_source_file` (relative to
   `raw_dir`, forward slashes), `_source_row` (the row's position),
   `_source_modified_at` (the file's modification time), `_ingested_at` (the
   micro-batch's time) and `_source_day` (the `dt=` folder's date, a DATE).
3. **Rule 3.** A Delta table partitioned by `_source_day`, append only,
   `trigger(availableNow=True)`, the given checkpoint.
4. **Rule 4.** Each raw row lands exactly once, however often `land_parks` runs;
   a run with nothing new adds no rows and no Delta commit.
5. **Rule 5.** New files, in an old day folder or a new one, land only their rows.
6. **Rule 6.** A late file whose modification time is weeks old still lands
   (Spark's `maxFileAge` default of 7 days would skip it).
7. **Rule 7.** When `land_parks` returns, or raises, no query is active.

## Step 4b: your task

```python
def land_parks_safely(spark, raw_dir: Path, table: Path, checkpoint: Path) -> int
```

1. **Rule 1.** A run stopped after its first micro-batch, then run again, lands
   every file exactly once.
2. **Rule 2.** When the sink committed a batch but the checkpoint did not (its
   `commits/<n>` is gone), the next run makes no Delta commit.
3. **Rule 3.** When the table holds rows but the checkpoint folder is gone,
   raise `CheckpointLost` and land nothing (a fresh checkpoint would land every
   file again).
4. **Rule 4.** The same folder spelled in another letter case lands nothing
   again (Windows): give Spark the path as spelled on disk.
5. **Rule 5.** The query keeps its id across runs; each run has its own `runId`.

## Explore first

The notebook's prompts (in `sandbox("ex4")`): a batch read against a stream; one
run, then `DESCRIBE HISTORY`; the checkpoint's `metadata`, `offsets/0`,
`commits/0` and `sources/0/0`; the commit's `txn` and `commitInfo`;
`lastProgress`; breaking it on purpose; the Structured Streaming tab; the same
job as Auto Loader.

## Done when

- [ ] `grade("4a")` and `grade("4b")` pass; then the terminal runs, kernel shut
      down (each takes 1 to 2 minutes on this PC).
- [ ] ruff is clean; your pull request explains what the checkpoint holds.

## Questions for your pull request

1. Which two things together make the landing exactly-once, and what does each
   remember?
2. Why does a run with nothing new make no Delta commit?
3. Step 4b: after a crash between the sink's commit and the checkpoint's, how
   does Delta know to skip the batch?
4. Module 3 gives busy datasets one query per day, and parks one query in all.
   Why?

## Read before you start

- Walkthrough [D1](../../docs/lakehouse_walkthrough.md#d1-what-bronze-holds),
  [D2](../../docs/lakehouse_walkthrough.md#d2-sources-sinks-micro-batches-and-availablenow),
  [D3](../../docs/lakehouse_walkthrough.md#d3-checkpoints-and-exactly-once),
  [C1](../../docs/lakehouse_walkthrough.md#c1-a-folder-of-parquet-files-and-a-transaction-log),
  [C2](../../docs/lakehouse_walkthrough.md#c2-versions-history-and-time-travel);
  for 4b, [D6](../../docs/lakehouse_walkthrough.md#d6-resetting-a-table).

## Read after you pass (it shows the answers)

- [D7](../../docs/lakehouse_walkthrough.md#d7-exercises);
  [D4](../../docs/lakehouse_walkthrough.md#d4-one-query-per-day);
  [E3](../../docs/lakehouse_walkthrough.md#e3-two-tables-from-one-stream-foreachbatch)
  (`txnAppId` and `txnVersion` for `foreachBatch` writers).
- `bronze.start_query`, `_read`, `_with_metadata`, `_lost_checkpoint`, `raw_root`
  (`src/ridequeues/lakehouse/bronze.py:313-343, 388-416, 577-660`). Module 3 also
  sets `BRONZE_CONF` so a day lands as one file; your code may not change session
  settings (serverless Databricks forbids it).

## Hints

<details><summary>Rule 2 (4a), Hint 1: the idea</summary>The same <code>_metadata</code> column as step 1a; your 1a code for <code>_source_file</code> works on a stream too.</details>
<details><summary>Rule 2 (4a), Hint 2: the tool</summary>The day: <code>F.regexp_extract</code> on <code>_source_file</code>, then <code>F.to_date</code>.</details>
<details><summary>Rule 4 (4a), Hint 1: the idea</summary>Nothing to add: the checkpoint and the Delta sink do it, if you keep the checkpoint where it is.</details>
<details><summary>Rule 6 (4a), Hint 1: the tool</summary>An option of the file source, measured from the newest file seen.</details>
<details><summary>Rule 7 (4a), Hint 1: the idea</summary><code>try</code> / <code>finally</code> around <code>awaitTermination()</code>.</details>
<details><summary>Rule 3 (4b), Hint 1: the idea</summary>Before starting: is there a checkpoint folder? Does the table hold rows?</details>
<details><summary>Rule 4 (4b), Hint 1: the tool</summary><code>Path(raw_dir).resolve()</code> returns the spelling on disk.</details>

## Traps on this PC

- Give Spark absolute paths with forward slashes: `Path(...).resolve().as_posix()`.
  A relative one is read from the JVM's working folder.
- Each streaming query takes seconds to start and stop on Windows.
- A checkpoint and its table are a pair: delete one and not the other and you
  get duplicates, or nothing.
- In the notebook, use `sandbox("ex4")`: never a grader's folders (Delta allows
  one writer per table on Windows).

## Stretch

Land `collection_log` too, one query per day folder, each with its own
checkpoint, as module 3 does for busy datasets.
