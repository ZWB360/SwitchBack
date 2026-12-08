# Exercise 2: windows

dbt de-duplicates with `row_number() over (partition by ... order by ...) = 1`.
Here you write the same in Spark, three times: the first rows of
`stg_wait_times` and `stg_collection_log` (2a), the complete polls of
`int_complete_polls` (2b), and the readings of `fact_wait_observation` (2c).

| | Step 2a | Step 2b | Step 2c |
| --- | --- | --- | --- |
| You write (in `windows.py`) | `latest_log_row`, `first_listing`, `PLAN_CARD_2A` | `complete`, `number_polls`, `PLAN_CARD_2B` (`complete_polls` is given) | `first_receipts`, `PLAN_CARD_2C`; stretch: `with_observation_key` |
| Grade in the notebook | `grade("2a")` | `grade("2b")` | `grade("2c")` |
| Grade in a terminal | `uv run --extra spark pytest practice/ex2_windows/test_2a_first_rows.py -rs` | `... test_2b_complete_polls.py -rs` | `... test_2c_readings.py -rs` |
| Time | about 2.5 hours | about 2 hours | about 3 hours |
| Builds on | nothing (inputs are given) | nothing | nothing |

## Why this matters

Window functions are how Spark de-duplicates, numbers and summarizes without
collapsing rows, and every window needs a *shuffle*: Spark moves each group's
rows into one task. Reading a plan to see which shuffles you pay for, and making
two windows share one, is the performance skill this exercise teaches. Silver's
`wait_polls`, `poll_log`, `complete_polls` and `wait_readings` are built exactly
this way, and the same code runs on Databricks. Interview question it answers:
"How do you de-duplicate deterministically in Spark, and what does it cost?"

## In dbt you wrote

```sql
-- stg_wait_times.sql, lines 2-5 and 14
row_number() over (partition by cycle_id, park_id, ride_id
                   order by observed_at, source_updated_at desc, ride_name) as row_rank,
count(*) over (partition by cycle_id, park_id, ride_id) as raw_row_count
... where row_rank = 1
-- stg_collection_log.sql, line 3
row_number() over (partition by cycle_id, park_id order by observed_at desc) as row_rank
-- int_complete_polls.sql
select l.*, row_number() over(partition by l.park_id order by l.observed_at, l.cycle_id) as poll_sequence
from stg_collection_log l left join counts c using(cycle_id, park_id)
where l.http_status = 200 and l.error is null and l.ride_count = coalesce(c.actual_count, 0)
-- fact_wait_observation.sql, lines 2-17: one row per (ride_id, source_timestamp_missing,
-- source_identity_at), the first receipt, poll_count, last_observed_at, park_collision
-- and source_conflict over all receipts
```

## The same ideas in Spark

| dbt or SQL | PySpark |
| --- | --- |
| `over (partition by ... order by ...)` | `Window.partitionBy(...).orderBy(...)` ([Window](https://spark.apache.org/docs/4.0.0/api/python/reference/pyspark.sql/window.html)) |
| `row_number()` | `F.row_number().over(window)` |
| `order by x` (DuckDB: NULLs last) | `F.col("x").asc_nulls_last()`; descending: `.desc_nulls_last()` |
| `count(*) over (partition by ...)` | `F.count(F.lit(1)).over(Window.partitionBy(...))`, a window with no order |
| `group by ... count(*)` | `df.groupBy(...).agg(F.count(F.lit(1)))` |
| `left join ... using(a, b)` | `df.join(other, ["a", "b"], "left")` |

## Step 2a: your task

```python
def latest_log_row(collection_log: DataFrame) -> DataFrame
def first_listing(wait_times: DataFrame) -> DataFrame
PLAN_CARD_2A = {"shuffles": ..., "shuffle_keys": [...]}   # from explain() of first_listing
```

Inputs are bronze-like rows: a contract's columns plus `_source_file` and
`_source_row`. `latest_log_row` returns the eight log columns, then
`observed_date_utc` (the UTC date of `observed_at`). `first_listing` returns
`cycle_id, park_id, ride_id, ride_name, land_id, land_name, observed_at,
source_updated_at, wait_minutes, is_open, is_demo, raw_row_count` (BIGINT).

1. **Rule 1.** One row per key: `(cycle_id, park_id, ride_id)`, or
   `(cycle_id, park_id)` for the log.
2. **Rule 2.** A listing keeps the first row by `observed_at` ascending,
   `source_updated_at` descending, `ride_name` ascending, with **NULLs last in
   every key**, as DuckDB sorts. A log keeps the latest row by `observed_at`,
   NULLs last.
3. **Rule 3.** Where that order still ties, the first `_source_file`, then the
   lowest `_source_row`: silver's tie-breakers, so every run keeps the same row.
4. **Rule 4.** `raw_row_count` counts every raw row of the group, replays and
   NULL-named rows included.
5. **Rule 5.** Strings compare byte by byte ("B" before "a"): nothing to do, but
   know it.
6. **Rule 6.** Both windows of `first_listing` share **one** shuffle.

## Step 2b: your task

```python
def complete(poll_log: DataFrame, wait_polls: DataFrame) -> DataFrame     # the 8 log columns
def number_polls(complete_polls: DataFrame) -> DataFrame                  # plus poll_sequence
PLAN_CARD_2B = {"join": "broadcast" or "sort-merge", "shuffles": ...}     # explain() of complete_polls
```

1. **Rule 1.** A poll is complete when `http_status` is 200, `error` is NULL, and
   `ride_count` equals the number of its `wait_polls` rows (0 when it has none).
2. **Rule 2.** A NULL in any of those makes the test NULL, which drops the poll.
3. **Rule 3.** Polls match on column names, so a NULL key matches nothing.
4. **Rule 4.** Number each park's complete polls 1, 2, 3 by `observed_at`, then
   `cycle_id`, NULLs last. Filter first: incomplete polls take no number.
5. **Rule 5.** `poll_sequence` is a BIGINT.

## Step 2c: your task

```python
def first_receipts(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame
PLAN_CARD_2C = {"shuffles": ..., "windows": ...}                          # explain() of first_receipts
def with_observation_key(readings: DataFrame) -> DataFrame                # stretch
```

`wait_polls` has silver's 22 columns; only `cycle_id` and `park_id` of
`complete_polls` are read. Return wait_readings' columns
(`src/ridequeues/lakehouse/silver.py:134-163`) without `observation_key` and
`ride_key`: 26 columns.

1. **Rule 1.** Only rows of complete polls count.
2. **Rule 2.** A reading is `(ride_id, source_timestamp_missing,
   source_identity_at)`, where `source_identity_at = coalesce(source_updated_at,
   observed_at)` and `source_timestamp_missing = source_updated_at IS NULL`.
3. **Rule 3.** Keep each reading's first receipt by `observed_at`, `cycle_id`,
   `park_id`, NULLs last.
4. **Rule 4.** Over all its receipts: `poll_count` (rows), `last_observed_at`
   (the latest), `park_collision` (more than one `park_id`), `source_conflict`
   (more than one wait or more than one open state, **NULL counting as a value**).
5. **Rule 5.** One shuffle.
6. **Stretch.** `observation_key` = md5 of `ride_id`, `:`, and the source time as
   DuckDB writes it (Spark's string cast plus `+00`), or `receipt:` and the
   receipt time when there is no source time.

## Explore first

The notebook's prompts: find the duplicates in the edge data; sort with and
without NULLs last; a running count beside a whole-group count; one `Exchange`
feeding two `Window` nodes, against a `groupBy` and a join with two; the
broadcast join and a `SortMergeJoin` on a new session; `count_distinct` over a
window and its error.

## Done when

- [ ] `grade("2a")`, `grade("2b")` and `grade("2c")` pass, then with
      `exam=True`; then the terminal runs, kernel shut down.
- [ ] ruff is clean; your pull request shows each plan, one line per Exchange.

## Questions for your pull request

1. Which key does `first_listing`'s Exchange hash on, and why is there only one?
2. What does `dropDuplicates` keep, and why is it wrong here?
3. Step 2b: why is the join a broadcast here, and what would 200 shuffle
   partitions on Databricks change?
4. Step 2c: why does an ordered window give a running count (1, 2, 3)?

## Read before you start

- Walkthrough [F1](../../docs/lakehouse_walkthrough.md#f1-five-tables-rebuilt-in-full);
  [F3](../../docs/lakehouse_walkthrough.md#f3-where-duckdb-and-spark-disagree)
  rules 1, 7 and 10; [F3.8](../../docs/lakehouse_walkthrough.md#f38-ties-broken-for-good)
  (prose only); [G2](../../docs/lakehouse_walkthrough.md#g2-how-the-comparison-works).

## Read after you pass (it shows the answers)

- [F2](../../docs/lakehouse_walkthrough.md#f2-window-functions-and-de-duplication)
  (it prints `_first`) and [F5 exercise b](../../docs/lakehouse_walkthrough.md#f5-exercises).
- `silver._first` (`silver.py:823-833`), `build_poll_log`, `build_wait_polls`,
  `complete`, `number_polls`, `build_wait_readings`; `rules.order_nulls_last`.

## Hints

<details><summary>Rule 1 (2a), Hint 1: the idea</summary>Number each group's rows in order, keep row 1, drop the number.</details>
<details><summary>Rule 2 (2a), Hint 1: the idea</summary>Spark's ascending order puts NULLs first; DuckDB's puts them last. Say which you want, key by key.</details>
<details><summary>Rule 3 (2a), Hint 1: the idea</summary>Append <code>_source_file</code> and <code>_source_row</code> to the order, after dbt's keys.</details>
<details><summary>Rule 4 (2a), Hint 1: the idea</summary><code>count("ride_name")</code> skips NULL names; count a literal instead, over a window with no order.</details>
<details><summary>Rule 1 (2b), Hint 1: the idea</summary>Three tests joined with <code>&amp;</code>, each in parentheses.</details>
<details><summary>Rule 1 (2b), Hint 2: the tool</summary>Count rows per poll with <code>groupBy</code>, join to the log with a left join on the two key names, then <code>F.coalesce</code> the count with 0.</details>
<details><summary>Rule 2 (2b), Hint 1: the idea</summary>Nothing to add: <code>where</code> already drops a NULL test. Do not coalesce it away.</details>
<details><summary>Rule 3 (2b), Hint 1: the idea</summary>A join on column names never matches NULL to NULL; <code>eqNullSafe</code> would, which dbt does not.</details>
<details><summary>Rule 4 (2b), Hint 1: the tool</summary><code>F.row_number()</code> over <code>Window.partitionBy("park_id").orderBy(...)</code>, then <code>.cast("bigint")</code>.</details>
<details><summary>Rule 4 (2b), Hint 2: the idea</summary>Number the polls that passed, not all of them.</details>
<details><summary>Rule 1 (2c), Hint 1: the tool</summary>An inner join to the complete polls' two key columns.</details>
<details><summary>Rule 2 (2c), Hint 1: the tool</summary><code>withColumns</code> with <code>F.coalesce</code> and <code>isNull()</code>.</details>
<details><summary>Rule 3 (2c), Hint 1: the idea</summary>Two windows on the same partition: one ordered (for <code>row_number</code>), one not (for the totals).</details>
<details><summary>Rule 4 (2c), Hint 1: the idea</summary>"More than one value" is "the smallest differs from the largest": Spark has no distinct window aggregates.</details>
<details><summary>Rule 4 (2c), Hint 2: the idea</summary>Turn NULL into a value of its own first: <code>coalesce(cast(wait as string), 'null')</code>, <code>coalesce(cast(is_open as int), -1)</code>.</details>

## Traps on this PC

- `explain()` before an action shows `AdaptiveSparkPlan isFinalPlan=false`: the
  initial plan, which the graders read. The final one, after AQE, can differ.
- Shuffles here use 4 partitions (2 cores); Databricks uses 200 or chooses itself.

## Stretch

`with_observation_key`, then compare your keys with `fact_wait_observation`'s in
the notebook (`dbt_sql`).
