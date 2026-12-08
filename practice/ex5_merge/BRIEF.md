# Exercise 5: Delta MERGE

dbt keeps `stg_collection_log` current with `incremental_strategy='delete+insert'`:
it deletes the rows of each changed poll, then inserts the poll's new rows. Delta
does both in one `MERGE` commit (5a). Then you find the changed polls yourself,
from bronze's commits, and prove the incremental refresh equals a full rebuild (5b).

| | Step 5a | Step 5b |
| --- | --- | --- |
| You write (in `merge.py`) | `replace_polls` (`MergeOutcome` is given) | `changed_polls`, `refresh_poll_log`; stretch: `changed_polls_streaming` |
| Grade in the notebook | `grade("5a")` | `grade("5b")` |
| Grade in a terminal | `uv run --extra spark pytest practice/ex5_merge/test_5a_replace_polls.py -rs` | `... test_5b_keep_current.py -rs` |
| Time | about 3 hours | about 4 hours |
| Builds on | nothing | 2a (`latest_log_row`) and 5a |

## Why this matters

Incremental models are where data platforms spend their money, and where they
go wrong. A `MERGE` that names the partitions it may touch rewrites a few files;
one that does not rewrites the table. On Databricks this is the everyday way to
upsert (module 6), and its metrics are how you check it. The gate, incremental
equals full, is how module 3 proves its refresh (walkthrough F3.10). Interview
question: "Why does an upsert MERGE fail here, and how do you keep a MERGE cheap?"

## In dbt you wrote

```sql
-- dbt/models/staging/stg_collection_log.sql (the service's build sets registered_raw)
{{ config(materialized=('incremental' if var('registered_raw', false) else 'table'),
          unique_key=['cycle_id','park_id'], incremental_strategy='delete+insert') }}
... where exists (select 1 from warehouse_dirty_polls p
                  where l.park_id=p.park_id and l.cycle_id=p.cycle_id)
-- src/ridequeues/warehouse.py, lines 188-192: the dirty polls are the distinct
-- (cycle_id, park_id) of the new raw rows, and every poll of a park whose time
-- zone changed (this exercise leaves time zones out)
```

## The same ideas in Spark

| Idea | Delta Lake in PySpark |
| --- | --- |
| a table by path | `DeltaTable.forPath(spark, path)` ([Delta's Python API](https://docs.delta.io/latest/api/python/spark/index.html)) |
| delete + insert in one commit | `target.alias("t").merge(source.alias("s"), condition).whenMatchedDelete(...).whenNotMatchedInsert(...).execute()` |
| a NULL-safe key | `t.k <=> s.k` in the condition text |
| a partition predicate | literal days in the condition: `t.observed_date_utc IN (DATE'2026-09-01')` |
| what a commit did | `DeltaTable.history(1)`, or the commit file's `commitInfo.operationMetrics` |
| a table as of a version | `spark.read.format("delta").option("versionAsOf", v).load(path)` |
| commits as a stream (stretch) | `spark.readStream.format("delta").option("startingVersion", v)` |

## Step 5a: your task

```python
def replace_polls(spark, table: Path, deletes: DataFrame, inserts: DataFrame,
                  days: Collection[date | None]) -> MergeOutcome
```

`table` is a `poll_log` Delta table partitioned by `observed_date_utc` (three
days and the NULL day); `deletes` holds `(cycle_id, park_id)` keys; `inserts`
holds full `poll_log` rows; `days` are the UTC days the merge may touch (None is
the NULL day). Return `MergeOutcome(version, inserted, deleted, copied,
files_added, files_removed)`, from `practice._kit.delta`.

1. **Rule 1.** One `MERGE` commit replaces every row of each key in `deletes`
   with that key's rows in `inserts`. A key may go from 1 row to 2, or to 0.
   An upsert cannot do that: two source rows for one target row fail it with
   `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` (the notebook's section 2).
2. **Rule 2.** A NULL in a key matches a NULL.
3. **Rule 3.** The condition names `days` as literal partition predicates, so no
   file of another day is read or rewritten.
4. **Rule 4.** The NULL day is a day: `IS NULL`, because `IN (NULL)` matches nothing.
5. **Rule 5.** Return that commit's metrics. With nothing to do, make no commit
   and return `MergeOutcome(None, 0, 0, 0, 0, 0)`.

## Step 5b: your task

```python
def changed_polls(spark, bronze: Path, since: int) -> DataFrame
def refresh_poll_log(spark, bronze: Path, poll_log: Path, since: int) -> int
def changed_polls_streaming(spark, bronze: Path, since: int, checkpoint: Path) -> DataFrame  # stretch
```

`bronze` is an append-only `collection_log` Delta table (the contract, then
bronze's five columns, partitioned by `_source_day`); `poll_log` was built from
its first version.

1. **Rule 1.** `changed_polls` returns the distinct `(cycle_id, park_id)` of the
   rows the commits **after** `since` added. Commits at or before `since` are history.
2. **Rule 2.** `refresh_poll_log` pins bronze's latest version, then recomputes
   each changed poll from **all** its bronze rows at that version, with your
   `latest_log_row`.
3. **Rule 3.** It replaces only the changed polls, in one `MERGE` (your
   `replace_polls`), naming the UTC days of those rows: they hold each poll's old
   and new rows, because bronze only appends.
4. **Rule 4.** When bronze has no commit after `since`, nothing happens and it
   returns `since`. A commit that adds no row (an `OPTIMIZE`) makes no `poll_log`
   commit. Otherwise it returns the version it pinned.
5. **Rule 5.** After any sequence of changes, `poll_log` equals a full rebuild exactly.

## Explore first

The notebook's prompts (in `sandbox("ex5")`): history and detail; an upsert
`MERGE` that fails on fan-out; the same merge with and without the days
predicate (write amplification); `RESTORE`; bronze's versions and the late row;
changed polls two ways; the semi-join's plan; the change data feed (read only).

## Done when

- [ ] `grade("5a")` and `grade("5b")` pass; then the terminal runs, kernel shut down.
- [ ] ruff is clean; your pull request shows a MERGE's `operationMetrics` with and
      without the days predicate.

## Questions for your pull request

1. Why does an update-style `MERGE` (`whenMatchedUpdateAll`) fail when a poll
   goes from one row to two?
2. Why must the days be literals, and not a join to a table of days?
3. What does `numTargetRowsCopied` measure, and why does it matter?
4. Step 5b: why is recomputing a changed poll from all its rows correct, when
   only some of them are new?

## Read before you start

- Walkthrough [F3.1](../../docs/lakehouse_walkthrough.md#f31-why-incremental-and-the-one-rule),
  [F3.2](../../docs/lakehouse_walkthrough.md#f32-what-is-rebuilt-and-what-is-merged),
  [F3.3](../../docs/lakehouse_walkthrough.md#f33-dirty-polls),
  [C1](../../docs/lakehouse_walkthrough.md#c1-a-folder-of-parquet-files-and-a-transaction-log),
  [C2](../../docs/lakehouse_walkthrough.md#c2-versions-history-and-time-travel),
  [C4](../../docs/lakehouse_walkthrough.md#c4-vacuum-and-retention); for 5b,
  [F3.6](../../docs/lakehouse_walkthrough.md#f36-the-plan-time-travel-and-a-stop-part-way)
  and [F3.10](../../docs/lakehouse_walkthrough.md#f310-the-gate).

## Read after you pass (it shows the answers)

- [F3.7](../../docs/lakehouse_walkthrough.md#f37-a-delete-then-insert-merge),
  [F3.11 exercise b](../../docs/lakehouse_walkthrough.md#f311-exercises),
  [F3.5](../../docs/lakehouse_walkthrough.md#f35-finding-new-bronze-rows).
- `refresh._Work._merge` and `_days_sql`, `new_polls` and `dirty_rows`
  (`src/ridequeues/lakehouse/refresh.py:1021-1151, 422-464, 664-707`).

## Hints

<details><summary>Rule 1, Hint 1: the idea</summary>Make the source one "delete" row per key, plus the new rows tagged "insert". Match only the delete rows, to every target row of their key; insert the insert rows, which match nothing.</details>
<details><summary>Rule 1, Hint 2: the tool</summary><code>unionByName(..., allowMissingColumns=True)</code> and a literal tag column; <code>whenNotMatchedInsert(condition=..., values={...})</code>.</details>
<details><summary>Rule 2, Hint 1: the tool</summary><code>&lt;=&gt;</code> in the condition text.</details>
<details><summary>Rule 4, Hint 1: the idea</summary>Build the day test from the days you are given: an <code>IN</code> list of <code>DATE'...'</code> literals, plus <code>OR ... IS NULL</code> when None is among them.</details>
<details><summary>Rule 5, Hint 1: the idea</summary>Read the table's version before and after: a merge that changed nothing made no commit, and <code>history(1)</code> would show the previous commit.</details>
<details><summary>Rule 1 (5b), Hint 1: the idea</summary>Bronze only appends: the rows at the latest version that are not in the version <code>since</code> are the new ones.</details>
<details><summary>Rule 3 (5b), Hint 1: the idea</summary>Collect the few days to the driver first; then they are literals.</details>

## Traps on this PC

- Each Delta commit takes about a second on Windows: keep notebook experiments small.
- In the notebook, use `sandbox("ex5")`: never a grader's tables.
- Databricks turns deletion vectors on by default, so there a `MERGE` marks rows
  deleted instead of rewriting files, and the file metrics differ.

## Stretch

`changed_polls_streaming`: a Delta stream from `startingVersion = since + 1`
(the start is inclusive), `foreachBatch`, `availableNow`, and a fresh checkpoint.
A start past the last version fails with `DELTA_VERSION_NOT_FOUND`.
