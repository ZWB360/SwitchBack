# Capstone: park sessions in PySpark

A real feature, end to end, written by you: the opening hours RideQueues infers
for each park from its rides' states. dbt builds them today
(`int_ride_curation`, `int_park_polls`, `int_park_sessions`). You design the
PySpark version, write it, prove it equal to dbt, and write it up. There is no
answer key: dbt is the oracle.

| | |
| --- | --- |
| You write | `DESIGN.md` first; then `sessions.py`: `read_seed`, `ride_curation`, `park_polls`, `park_sessions`; then a one-to-two-page write-up |
| Grader | written from your design note, then `uv run --extra spark pytest practice/capstone -rs` |
| Time | about 15 to 20 hours over 7 sittings |
| Builds on | exercises 2 (de-duplication) and 3 (gaps and islands) |

## Why this one

- It finishes what module 3's original brief asked for: "sessionisation" in
  PySpark (roadmap, sub-project 3). Decision E12 kept it in dbt only because it
  depends on ride curation (decision E6).
- It feeds real pages: Data health's gap counts (`mart_data_health.sql:26`) and
  the inferred hours of `mart_park_daily`, which the API serves
  (`/v1/parks/{park_id}/daily`) and the Data workbench's weekly report lists.
- It is small (a few thousand sessions), so it is safe on this PC and readable in
  the Spark UI. It becomes module 4's dbt source, module 5's first asset and
  module 6's first Databricks job, if you take it live.

## The dbt it replaces

- `dbt/models/intermediate/int_ride_curation.sql` (11 lines): the seed
  `dbt/seeds/ride_overrides.csv`, full-outer-joined to each ride's latest user edit.
- `int_park_polls.sql` (14 lines): per complete poll, the rides seen, known and
  open over the rides curation includes; `park_is_open`; the gap to the next poll.
- `int_park_sessions.sql` (21 lines): a new session after a closed poll, on a new
  local date, or after a gap above `gap_threshold_minutes`; the session's local
  open and close times and its operating minutes.

## Phases (each is its own pull request)

1. **Design note** (one sitting): fill in `DESIGN.md` and review it before
   writing code, then build the dataset and graders from it.
2. **`read_seed`**: a CSV with a declared schema.
3. **`ride_curation`**: a full outer join with `coalesce` precedence; the latest
   edit per ride.
4. **`park_polls`**: conditional aggregation (`sum(when(...))`), a broadcast join
   to the tiny curation table, `park_is_open` NULL when no ride is known.
5. **`park_sessions`**: `lag`, `lead` and a running sum again, with a local-date
   boundary and a gap threshold; the local time of an aggregate.
6. **Write-up**: a page or two in your own words, the annotated `explain()` of
   `park_sessions`, and a note on skew by park in the Spark UI.
7. **Going live** (optional, its own decision and rollout): promote the code
   to `src/ridequeues/lakehouse/sessions.py` with its own release file and live check.

## Traps to plan for in the design note

- Thresholds come from `Settings` (`stale_after_minutes`, `gap_threshold_minutes`,
  `park_open_threshold`), as the warehouse passes them to dbt
  (`src/ridequeues/warehouse.py:252-256`); `dbt_project.yml` agrees today (20 and
  0.3), so reading the wrong source would pass every test.
- `observed_at` comes from `wait_polls` (a receipt), not from the poll log, whose
  time can be NULL (park 605).
- Two polls at one time (park 603) make DuckDB's `lag` and `lead` arbitrary there;
  the running sum's default RANGE frame includes rows with equal times.
- `operating_minutes` is a sum of doubles, so it can differ from dbt's in the last
  bit: the comparison rounds it.
- Spark's built-in `session_window` does not reproduce dbt's sessions (closed
  polls, local midnight): try it in a notebook, as a contrast.

## Read before you start

- Walkthrough [F2.2](../../docs/lakehouse_walkthrough.md#f22-gaps-and-islands) to
  [F2.4](../../docs/lakehouse_walkthrough.md#f24-where-a-version-ends-and-the-retired-rows),
  [F3](../../docs/lakehouse_walkthrough.md#f3-where-duckdb-and-spark-disagree)
  rules 2 and 4, [G1](../../docs/lakehouse_walkthrough.md#g1-the-edge-case-dataset-is-the-gate),
  [G2](../../docs/lakehouse_walkthrough.md#g2-how-the-comparison-works).
- The roadmap's sub-project 3: decisions E6 and E12, and "Module 4's interface".
- `docs/modeling_decisions.md`, on inferred hours and downtime.
