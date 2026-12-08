# Exercise 3: ride history

`dim_ride` keeps every past name and land of a ride, with the period each held:
a type 2 slowly changing dimension (SCD2), built from snapshots with the *gaps
and islands* pattern. You build its islands (3a), its versions (3b), then prove
your own chain, from raw files to versions, equals dbt row for row (3c).

| | Step 3a | Step 3b | Step 3c |
| --- | --- | --- | --- |
| You write (in `ride_history.py`) | `islands`, `PLAN_CARD_3A` | `ride_versions` (built on your `islands`) | `write_delta`, `ride_history` |
| Grade in the notebook | `grade("3a")` | `grade("3b")` | `grade("3c", exam=True)` |
| Grade in a terminal | `uv run --extra spark pytest practice/ex3_ride_history/test_3a_islands.py -rs` | `... test_3b_versions.py -rs` | `... test_3c_prove_it.py -rs` |
| Time | about 2.5 hours | about 3 hours | about 2 hours |
| Builds on | nothing | 3a | 1a, 2a, 2b and 3b |

## Why this matters

Gaps and islands (`lag`, then a running `sum`) is one of the most asked-about
window patterns, and SCD2 is the shape of every history table. Step 3c is the
claim you can make in an interview: *"I wrote the ride history in PySpark and
proved it matches dbt row for row."* The proof runs module 3's own gate,
`equivalence.assert_equivalent`, on your table.

## In dbt you wrote

```sql
-- dim_ride.sql, lines 1-16
lag(c.poll_sequence) over (partition by w.park_id, w.ride_id order by c.poll_sequence) as previous_sequence,
lag(w.ride_name) over (...) as previous_name,
lag(coalesce(w.land_name,'')) over (...) as previous_land,
lag(coalesce(w.land_id,-1)) over (...) as previous_land_id
...
sum(case when previous_sequence is null or poll_sequence <> previous_sequence + 1
    or ride_name <> previous_name or coalesce(land_name,'') <> previous_land
    or coalesce(land_id,-1) <> previous_land_id
    then 1 else 0 end) over(partition by park_id,ride_id order by poll_sequence) as version
...
select park_id,ride_id,ride_name,land_id,land_name,is_demo,version,
 min(observed_at) as valid_from,max(observed_at) as last_seen,max(poll_sequence) as last_sequence
from labeled group by 1,2,3,4,5,6,7
-- lines 17-27: valid_to from the next complete poll, lead(valid_from), the retired rows, ride_key
```

## The same ideas in Spark

| dbt or SQL | PySpark |
| --- | --- |
| `lag(x) over (...)` | `F.lag("x").over(window)`; `F.lead` for the next row |
| `sum(...) over (... order by ...)` | `F.sum(...).over(window_with_order)`: a running total |
| `case when ... then 1 else 0 end` | `F.when(test, 1).otherwise(0)` (a NULL test falls through, as in SQL) |
| `group by 1, ..., 7` | `groupBy(...).agg(F.min(...), F.max(...))` |
| a self-join with aliases | rename columns first (`F.col(...).alias(...)`), or `df.alias("a")` |
| `union all` | `unionByName` |
| `md5(a \|\| ':' \|\| b)` | `F.md5(F.concat(...))` |

## Step 3a: your task

```python
def islands(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame
PLAN_CARD_3A = {"shuffles": ..., "shuffle_keys": [...]}       # explain() of islands
```

`wait_polls` has silver's 22 columns (you need `cycle_id, park_id, ride_id,
ride_name, land_id, land_name, is_demo, observed_at`); `complete_polls` has
silver's 9 (you need `cycle_id, park_id, poll_sequence`, and in 3b
`observed_at`: the poll **log's** time, which can be NULL). Return one row per
group: `park_id, ride_id, ride_name, land_id, land_name, is_demo, version`
(BIGINT), `valid_from`, `last_sequence` (BIGINT).

1. **Rule 1.** A ride's appearances are its `wait_polls` rows in complete polls
   (an inner join), in `poll_sequence` order.
2. **Rule 2.** A row starts an island when it has no previous row; when its
   `poll_sequence` is not the previous one + 1; when `ride_name <> previous`
   (SQL's `<>`: a NULL on either side starts **nothing**); or when
   `coalesce(land_name, '')` or `coalesce(land_id, -1)` differs from the
   previous row's.
3. **Rule 3.** `version` is the running count of starts.
4. **Rule 4.** Group by park, ride, version and the **raw** `ride_name`,
   `land_id`, `land_name` and `is_demo`: NULL and `''` are two groups, which overlap.
5. **Rule 5.** `valid_from` is the group's earliest `wait_polls.observed_at` (a
   receipt time); `last_sequence` its largest `poll_sequence`. Every order puts
   NULLs last.
6. **Rule 6.** `lag` and the running sum share one shuffle, and the `groupBy`
   adds none.

## Step 3b: your task

```python
def ride_versions(wait_polls: DataFrame, complete_polls: DataFrame) -> DataFrame
```

Return silver's 11 columns, in order, at silver's types: `park_id, ride_id,
ride_name, land_id, land_name, is_demo, valid_from, valid_to, is_retired,
is_current, ride_key`.

1. **Rule 1.** `valid_to` is the `observed_at` of the park's complete poll
   numbered `last_sequence + 1`: the poll **log's** time, not a receipt's. It is
   NULL when there is no such poll or its log has no time.
2. **Rule 2.** The next start is `lead(valid_from)` over the ride's islands,
   ordered by `valid_from`, then `version`, then `ride_name`, `land_id`,
   `land_name`, `is_demo`, NULLs last.
3. **Rule 3.** Each island is a row with `is_retired` false. A retired row
   follows an island whose `valid_to` is set and before the next start, or with no
   next start: from `valid_to` to the next start, with the island's raw values and
   `is_retired` true.
4. **Rule 4.** `is_current` is `valid_to IS NULL`, on every row.
5. **Rule 5.** `ride_key` = md5 of `park_id:ride_id:<valid_from as DuckDB writes
   it>:<'true' or 'false'>`. DuckDB writes a UTC time as Spark's string cast plus
   `+00` (`2026-09-01 10:00:00.12+00`).

## Step 3c: your task

```python
def write_delta(frame: DataFrame, path: Path) -> None
def ride_history(spark: SparkSession, raw_dir: Path) -> DataFrame
```

1. **Rule 1.** `write_delta` replaces the Delta table at `path` in one commit;
   the old version stays readable.
2. **Rule 2.** `ride_history` chains **your own** functions: `read_raw` (1a) for
   `wait_times` and `collection_log`, `latest_log_row` and `first_listing` (2a),
   `complete_polls` (2b), `ride_versions` (3b). It returns exactly silver's
   `ride_versions` columns and types.
3. **Rule 3.** It equals `dim_ride`'s history row for row on every edge case.

Until your 1a, 2a and 2b functions are written, the tests that run your chain
report "not started", naming the first stub the chain reaches.

## Explore first

The notebook's prompts: park 607's rides with their lag columns side by side;
`F.lit(None) != "A"`; the default frame of a running sum against
`rowsBetween`; the plan's single `Exchange`, `Sort`, `Window` and a
`HashAggregate` with no new Exchange; ride 702's islands and versions beside
dbt's; joining `complete_polls` twice without renaming; rides 40 and 41 with
`lead` ordered by `valid_from` alone; your whole chain's plan and its
Exchanges; your table's `_delta_log`, `DESCRIBE HISTORY` and a DuckDB read; the
stages a second action skips in the Spark UI.

## Done when

- [ ] `grade("3a")`, `grade("3b")` and `grade("3c", exam=True)` pass; then the
      terminal runs, kernel shut down.
- [ ] ruff is clean; your pull request names each Exchange of your chain's plan.

## Questions for your pull request

1. Why does a null-safe comparison (`eqNullSafe`) start versions dbt never starts?
2. Why does the `groupBy` after the window need no new shuffle?
3. Why is `valid_to` a log time and `valid_from` a receipt time, and what goes
   wrong if you mix them up?
4. Step 3c: how many Exchanges does your chain have, and which step does each
   belong to?

## Read before you start

- Step 3a: walkthrough
  [F2.1](../../docs/lakehouse_walkthrough.md#f21-what-a-ride-version-is);
  [F2.2](../../docs/lakehouse_walkthrough.md#f22-gaps-and-islands) (its numbered
  steps only: stop before its code block);
  [F2.3](../../docs/lakehouse_walkthrough.md#f23-three-valued-logic-a-missing-name-starts-nothing).
- Step 3b: [F2.4](../../docs/lakehouse_walkthrough.md#f24-where-a-version-ends-and-the-retired-rows);
  [F3.8](../../docs/lakehouse_walkthrough.md#f38-ties-broken-for-good).
- Step 3c: [C1](../../docs/lakehouse_walkthrough.md#c1-a-folder-of-parquet-files-and-a-transaction-log),
  [C2](../../docs/lakehouse_walkthrough.md#c2-versions-history-and-time-travel),
  [G1](../../docs/lakehouse_walkthrough.md#g1-the-edge-case-dataset-is-the-gate) and
  [G2](../../docs/lakehouse_walkthrough.md#g2-how-the-comparison-works).

## Read after you pass (it shows the answers)

- Step 3a: F2.2's code block;
  [F2.6](../../docs/lakehouse_walkthrough.md#f26-exercises), exercise a.
- Step 3b: `silver.build_ride_versions` (`src/ridequeues/lakehouse/silver.py:556-668`);
  [F2.5](../../docs/lakehouse_walkthrough.md#f25-ride_key-on-wait_readings);
  [F2.6](../../docs/lakehouse_walkthrough.md#f26-exercises).
- Step 3c: [G4](../../docs/lakehouse_walkthrough.md#g4-the-test-files);
  `silver.write_table` (`silver.py:787-802`).

## Hints

<details><summary>Rule 2 (3a), Hint 1: the idea</summary>Compute the previous row's values with <code>lag</code> over the ride's window, then one test per reason to start, joined with <code>|</code>. A NULL test is not a start: <code>when</code> treats it as false.</details>
<details><summary>Rule 2 (3a), Hint 2: the idea</summary>The missed poll: compare <code>poll_sequence</code> with the previous one + 1.</details>
<details><summary>Rule 3 (3a), Hint 1: the tool</summary><code>F.sum(F.when(starts, 1).otherwise(0)).over(window)</code>: a window with an order sums from the first row to the current one.</details>
<details><summary>Rule 4 (3a), Hint 1: the idea</summary>Compare coalesced values, but group by the raw ones.</details>
<details><summary>Rule 5 (3a), Hint 1: the idea</summary>Two tables have an <code>observed_at</code>; after the join, which one is it?</details>
<details><summary>Rule 1 (3b), Hint 1: the tool</summary>Join the islands to <code>complete_polls</code> a second time, renamed, on park and <code>last_sequence + 1</code>, with a left join.</details>
<details><summary>Rule 2 (3b), Hint 1: the idea</summary><code>lead</code> needs a total order: when two islands start at one instant, the version and the raw values decide.</details>
<details><summary>Rule 3 (3b), Hint 1: the tool</summary>Two row sets, the islands and the retired rows, then <code>unionByName</code>.</details>
<details><summary>Rule 2 (3c), Hint 1: the tool</summary>Import your own functions from your other exercise modules, such as <code>from practice.ex2_windows.windows import first_listing</code> (never an answer key), and read each raw dataset with your 1a DDL constant.</details>

## Traps on this PC

- Joining a table to itself, or a second time, without renaming gives
  `AMBIGUOUS_REFERENCE` errors.
- Times in the literal tests are `HH:mm:ss` text formatted by Spark in UTC; never
  compare collected datetimes.

## Stretch

Add `ride_key` to readings (`fact_wait_observation.sql` lines 24-26): a left join
to the non-retired versions on park, ride and `observed_at` in `[valid_from,
valid_to)`. Read its plan: equality keys plus a range residual.
