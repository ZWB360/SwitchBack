# Exercise 1: DataFrame basics

Read raw Parquet files the way dbt's `raw_table()` macro does (step 1a), then add
`stg_wait_times`' quality flags (step 1b).

| | Step 1a | Step 1b |
| --- | --- | --- |
| You write (in `dataframes.py`) | `WAIT_TIMES_DDL`, `COLLECTION_LOG_DDL`, `read_raw`, `open_long_waits`, `PLAN_CARD_1A` | `with_quality_flags` |
| Grade in the notebook | `grade("1a")` | `grade("1b")`, then `grade("1b", exam=True)` |
| Grade in a terminal | `uv run --extra spark pytest practice/ex1_dataframes/test_1a_read_raw.py -rs` | `uv run --extra spark pytest practice/ex1_dataframes/test_1b_quality_flags.py -rs` |
| Notebook | `ex1_explore.ipynb` | the same |
| Time | about 2 hours | about 2 hours |

## Why this matters

Every pipeline starts by reading files. Bronze reads the collector's Parquet
files this way, as a stream (exercise 4); Databricks' Auto Loader reads them the
same way, with the same hidden `_metadata` column (module 6). Step 1a is also
where you learn that a DataFrame is a *plan*: nothing runs until an action asks
for rows, and `explain()` shows what Spark will do. Interview question it
answers: "What is predicate pushdown, and how do you know it happened?"

## In dbt you wrote

```sql
-- dbt/macros/platform.sql, lines 2-6: every staging model reads raw like this
read_parquet('<raw_dir>/wait_times/**/*.parquet', union_by_name=true, hive_partitioning=false)

-- stg_wait_times.sql, lines 13 and 23-25: the age and the flags
{{ minutes_between('w.source_updated_at', 'w.observed_at') }} as source_age_minutes
coalesce(source_age_minutes > {{ var('stale_after_minutes') }} or source_age_minutes < -5, true) as is_stale,
coalesce(wait_minutes < 0 or wait_minutes > {{ var('max_wait_minutes') }}, false) as is_outlier,
wait_minutes is null or is_open is null or source_updated_at is null as is_unknown
-- dbt/macros/platform.sql, line 31
{% macro minutes_between(a, b) -%}datediff('second', {{ a }}, {{ b }}) / 60.0{%- endmacro %}
```

## The same ideas in Spark

| dbt or SQL | PySpark |
| --- | --- |
| `read_parquet(...)` | `spark.read.schema(...).parquet(...)` ([DataFrameReader](https://spark.apache.org/docs/4.0.0/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameReader.html)) |
| `hive_partitioning=false` | a glob that stops at the `dt=` folders, so Spark sees no `key=value` folder below the path |
| the file's name, `filename=true` | the hidden `_metadata` column: `_metadata.file_path`, `_metadata.row_index` |
| a column expression | `F.col`, `F.lit`, `F.when(...).otherwise(...)`, `F.coalesce`, `&`, `\|`, `~` |
| `datediff('second', a, b)` | `F.unix_seconds` (Spark's `timestampdiff`, `F.timestamp_diff` in Python, measures elapsed time instead) |
| `EXPLAIN` | `df.explain()` and `df.explain(mode="formatted")` |

## Step 1a: your task

```python
WAIT_TIMES_DDL: str        # "cycle_id STRING, park_id BIGINT, ..." (src/ridequeues/ingestion/storage.py)
COLLECTION_LOG_DDL: str
def read_raw(spark, raw_dir: Path, dataset: str, ddl: str) -> DataFrame
def open_long_waits(raw: DataFrame, *, min_wait: int) -> DataFrame
PLAN_CARD_1A = {"columns_read": ..., "shuffles": ...}
```

1. **Rule 1.** Declare the schema; never let Spark infer it. Exactly the
   contract's columns, in its order and types, then `_source_file` (string) and
   `_source_row` (bigint). Arrow's `int64` is `BIGINT`; a UTC timestamp is
   `TIMESTAMP` (an instant).
2. **Rule 2.** Read every `*.parquet` file in `<dataset>/park_id=*/dt=*/`.
3. **Rule 3.** No column comes from a folder name: no `dt` column, and
   `park_id` comes from the file. A planted file in `park_id=51/` says 999 inside.
4. **Rule 4.** Ignore other files: a `notes.txt` and a hidden `.x.tmp` sit in a
   day folder, and a hidden `_schema.parquet` beside the park folders
   (`wait_times/_schema.parquet`).
5. **Rule 5.** Building the DataFrame opens no file. The grader gives you a
   folder whose only file is not Parquet: `read_raw` must return without an error.
6. **Rule 6.** `_source_file` is the file's path relative to `raw_dir`, with
   forward slashes (`wait_times/park_id=101/dt=2026-09-01/<file>.parquet`), and
   `_source_row` its position in the file, both from `_metadata`, never from Python.
7. **Rule 7.** `open_long_waits` keeps rows that are open (`is_open` true) and
   wait at least `min_wait`; a NULL in either drops the row. It returns
   `park_id, ride_id, observed_at, wait_minutes`.
8. **Rule 8.** Its filter reaches the Parquet reader: both conditions appear in
   the plan's `PushedFilters`, and `ReadSchema` lists only the five columns it uses.
9. **The plan card.** From `explain(mode="formatted")` of
   `open_long_waits(raw, min_wait=60)`: the number of fields in `ReadSchema` and of
   `Exchange` nodes.

## Step 1b: your task

```python
def with_quality_flags(rows: DataFrame, *, stale_after_minutes: float, max_wait_minutes: float) -> DataFrame
```

Return `rows` unchanged, then four columns in this order:

1. **Rule 1.** `source_age_minutes` (DOUBLE): the whole second boundaries from
   `source_updated_at` to `observed_at`, divided by 60. 10:00:00.9 to
   10:00:01.1 is one second. NULL when either time is NULL.
2. **Rule 2.** `is_stale`: the age is above `stale_after_minutes` or below -5. A
   NULL age is stale.
3. **Rule 3.** `is_outlier`: the wait is below 0 or above `max_wait_minutes`. A
   NULL wait is not an outlier.
4. **Rule 4.** `is_unknown`: the wait, the open state or the source time is NULL.
5. **Rule 5.** No flag is ever NULL.
6. **Rule 6.** Every input column passes through, in its place.

## Explore first

The notebook's prompts: read the raw folder with no schema and no glob, and watch
`dt` and a folder `park_id` appear; look at `_metadata`; `show()` a time, then
`collect()` it; time building a plan against running it; find `FileScan`,
`ReadSchema` and `PushedFilters` in `explain()`, then cast the wait in the filter
and watch `PushedFilters` shrink; compute the age three ways; compare
`F.lit(60.0)` with `F.expr("60.0")`; fill in a three-valued logic table; write
`is_outlier` once as a Python UDF and find its `BatchEvalPython` node.

## Done when

- [ ] `grade("1a")` and `grade("1b", exam=True)` pass; then, with the kernel shut
      down, the two terminal commands above.
- [ ] `uv run ruff format practice` and `uv run ruff check --fix practice` are clean.
- [ ] Your pull request shows `explain(mode="formatted")` of `open_long_waits`
      and answers the questions below.

## Questions for your pull request

1. Why does `ReadSchema` list `is_open`, which your `select` drops?
2. Why is there no `Exchange` in step 1a's plan?
3. What would `explain()` show if Spark inferred the schema, and what extra work
   would the Jobs tab show?
4. Step 1b: why does `F.expr("wait_minutes / 60.0")` fail the types test while
   `F.col("wait_minutes") / 60.0` passes?

## Read before you start

- Walkthrough [A1](../../docs/lakehouse_walkthrough.md#a1-driver-executors-partitions-and-tasks),
  [A2](../../docs/lakehouse_walkthrough.md#a2-dataframes-lazy-evaluation-and-explain),
  [A3](../../docs/lakehouse_walkthrough.md#a3-pyspark-versus-spark),
  [A4](../../docs/lakehouse_walkthrough.md#a4-ansi-mode), and the
  [Glossary](../../docs/lakehouse_walkthrough.md#glossary) (action, column
  pruning, predicate pushdown, shuffle).
- `dbt/macros/platform.sql`, lines 1-6 (`raw_table`) and 31 (`minutes_between`),
  quoted above.

## Read after you pass (it shows the answers)

- Walkthrough [A6, exercise a](../../docs/lakehouse_walkthrough.md#a6-exercises)
  and the paragraph on declared schemas in
  [D2](../../docs/lakehouse_walkthrough.md#d2-sources-sinks-micro-batches-and-availablenow).
- `bronze._read` and `_with_metadata` (`src/ridequeues/lakehouse/bronze.py:612-660`),
  `source_file_column` (447-472), `sources.whole_glob`, and `rules.py:71-84, 190-223`.
- [F3, rules 2 and 6](../../docs/lakehouse_walkthrough.md#f3-where-duckdb-and-spark-disagree).

## Hints

<details><summary>Rule 3, Hint 1: the idea</summary>Spark turns <code>key=value</code> folder names below the path you give it into columns. Give it paths that already end at the <code>dt=</code> folders.</details>
<details><summary>Rule 3, Hint 2: the tool</summary>A glob in the path, such as <code>.../wait_times/park_id=*/dt=*</code>, and <code>Path.resolve().as_posix()</code> for an absolute path with forward slashes.</details>
<details><summary>Rule 6, Hint 1: the idea</summary>Spark's file sources offer a hidden <code>_metadata</code> struct column; select its fields like any other column. Its <code>file_path</code> is a URI (<code>file:/D:/...</code>, with <code>%20</code> for a space).</details>
<details><summary>Rule 6, Hint 2: the tool</summary><code>F.regexp_replace</code>, <code>F.url_decode</code> and <code>F.substring</code> turn the URI into a path relative to <code>raw_dir</code>, without a Python UDF.</details>
<details><summary>Rule 7, Hint 1: the idea</summary>In SQL, a comparison with NULL is NULL, and <code>WHERE</code> drops a row whose test is NULL. Spark's <code>where</code> does the same.</details>
<details><summary>Rule 1 (1b), Hint 1: the idea</summary>DuckDB counts second <em>boundaries</em>: cut each time to its second, then subtract.</details>
<details><summary>Rule 1 (1b), Hint 2: the tool</summary><code>F.unix_seconds</code> drops the fraction; divide by the Python float <code>60.0</code>.</details>
<details><summary>Rule 2 (1b), Hint 1: the idea</summary><code>coalesce(test, true)</code>: when the test is NULL, the answer is true.</details>
<details><summary>Rule 3 (1b), Hint 1: the idea</summary><code>coalesce(test, false)</code> this time.</details>
<details><summary>Rule 4 (1b), Hint 1: the idea</summary><code>isNull()</code> is never NULL itself, so no coalesce is needed.</details>

## Traps on this PC

- `collect()` returns times as naive datetimes in this PC's zone (Pacific);
  `show()` prints them in UTC, the session's zone. Compare times as text.
- ANSI mode is on: `cast("abc" as int)` fails instead of giving NULL; `try_cast`
  gives NULL.
- Combine conditions with `&`, `|` and `~`, each side in parentheses: Python's
  `and`, `or` and `not` fail on Columns.

## Stretch

Add `parks` and `park_registry` to your reader (they have no `park_id=` folders:
`parks/dt=*/`). Then read `wait_times` with a folder name that has a space and a
`%` in it, and check `_source_file` still comes out right.
