# Forecast quality gate: a floating-point walkthrough

This explains why the daily dbt quality check failed on `assert_forecast_valid`
from 2026-09-24 onwards, how it was diagnosed, why the fix clamps the forecast
statistics, and how the regression test catches the problem. The forecast model
itself is described in [modeling decisions](modeling_decisions.md#forecast-and-backtest).

Read it top to bottom once, then do the exercises in §8. They use an in-memory
DuckDB database or the test suite's temporary warehouse and never touch
`data/live`.

**Status (2026-09-28):** fixed and tested on branch `fix-forecast-quality`. Not
merged; the live service still runs the old SQL.

**Update, 2026-10-22:** merged as PR #5 (`d5e5847`) and live since that day,
so the live builds run the new SQL.

---

## 1. The symptom, and what was misleading

The model worker (`operations.py:model_worker`) does two builds per cycle:

1. a **fast build** (`dbt seed` + `dbt run`, no tests) that publishes a new
   `current.json` so the dashboard stays current;
2. once a day, a **full build** (`dbt build`, models plus tests) that publishes
   only if every test passes.

When the full build fails, the fast publication stays in place. So the dashboard
kept updating (`current.json` showed `tests_run=false` publications on September
28) even though the job's `last_success_at` stayed at 2026-09-24 23:07 UTC.
`last_success_at` records the last cycle in which every build it attempted
succeeded, not the last publication. Once the full check is due and failing,
every cycle attempts it, so `last_success_at` stops moving.

A second effect: the full build is due when `quality_checked_at` is more than a
day old, and a failed cycle never advances it. So after the first failure, the
full check ran **every cycle** instead of daily: 157 failed full builds
between September 24 and 28, each leaving a report folder under
`data/live/warehouse/reports/`.

## 2. Diagnosis: which predicate, and by how much

The test (`dbt/tests/assert_forecast_valid.sql`) returns a row when any of five
predicates holds. The table's last row is an extra check, not part of the test
(a null comparison is never true, so the test can't see nulls). A failed build deletes its candidate database, but the current
fast publication was built from the same SQL minutes earlier. Running the test's
predicates one by one against a read-only copy of it gave:

| Predicate | Failing rows |
| --- | --- |
| `support_count < 3` | 0 |
| `lower_wait_minutes < 0` | 0 |
| `predicted_wait_minutes < lower_wait_minutes` | **323** |
| `predicted_wait_minutes > upper_wait_minutes` | 0 |
| `upper_wait_minutes > 600` | 0 |
| Nulls or non-finite values | 0 |

That is the same 323 that the failed build reported. The failed build's compiled
SQL, preserved in its report folder, confirms the live settings: a 56-day window
and at least 3 supporting days.

The size of each violation:

| Largest `lower - predicted` | Rows above 1e-12 minutes |
| --- | --- |
| 7.1e-15 minutes | 0 |

This is about one unit in the last place (ULP) of a double.

The query, if you ever need it again (run against a published version opened
read-only, never the canonical `parks.duckdb` the service writes):

```sql
select count(*) filter (where support_count<3) support,
 count(*) filter (where lower_wait_minutes<0) lower_negative,
 count(*) filter (where predicted_wait_minutes<lower_wait_minutes) below_lower,
 count(*) filter (where predicted_wait_minutes>upper_wait_minutes) above_upper,
 count(*) filter (where upper_wait_minutes>600) over_max,
 max(lower_wait_minutes-predicted_wait_minutes) worst_below
from mart_forecast;
```

## 3. The cause: `percentile_cont` rounds outside the data

Joining the failing rows back to `int_forecast_training` showed that every one
had three identical training values, most often `3.0, 3.0, 3.0`. The mean was
exactly `3.0`. The lower bound was `3.0000000000000004`.

A continuous percentile sorts the values and interpolates between two neighbors.
For three values, p10 sits at position `0.1 × (3 − 1) = 0.2`, between the first
and second values, with fraction `d = 0.2`. There are two textbook ways to
interpolate:

| Formula | With lo = hi = 3.0, d = 0.2 |
| --- | --- |
| `lo + d × (hi − lo)` | `3.0 + 0.2 × 0` = **3.0** exactly |
| `lo × (1 − d) + hi × d` | `2.4000000000000004 + 0.6000000000000001` = **3.0000000000000004** |

The two are equal in real arithmetic but not in floating point. DuckDB 1.5.5
behaves like the second: its p10 of `[3, 3, 3]` is `3.0000000000000004`, above
every input. The mean is correct; the bound is wrong. Because the test compares
exactly, a correct forecast appears to sit below its own lower bound.

### It is not only p10, and it will get worse

Live history started on 2026-09-09, so every forecast currently has exactly 3
supporting days. As more weeks accumulate, support grows towards 8 (the
maximum for a 56-day window). Daily slot averages are integers, halves or
thirds. Testing the 1,300 distinct values `k/1`, `k/2` and `k/3` for k = 1…600,
each repeated n times in a grouped aggregate, on DuckDB 1.5.5:

| n | Constant values (of 1,300) that fail the gate | Main way it goes wrong |
| --- | --- | --- |
| 3 | 322 | p10 rounds above the value (today's failure) |
| 4 | 68 | p10 rounds above |
| 5 | 32 | p90 rounds below |
| 6 | 0 | none |
| 7 | 203 | `avg` itself is inexact |
| 8 | 187 | `avg` itself is inexact |

Only 323 of about 270,000 constant live groups fail today because most posted
waits are multiples of 5, and those happen to round exactly at n = 3. A fix that
touched only p10, or only n = 3, would fail again within weeks.

### Why the check passed until September 24

Forecast rows need three earlier dates with the same weekday. The first such
dates (September 9, 16 and 23) became usable on September 24–25 local time. The
last passing full check ran on 2026-09-23 22:34 UTC; the first failing one on
2026-09-24 23:29 UTC, with 92 rows. The count then grew in steps as more
weekdays reached three samples. The gate had been checking a nearly empty
forecast mart.

### Not the cause

- **Configuration.** The compiled SQL shows 56 days and minimum support 3.
- **Mean versus percentile semantics.** With at most 9 samples, a mean cannot be
  below a continuous p10 or above p90 unless all values are equal (see §5 for the
  proof sketch and the limit).
- **Near-equal values.** The failing triples are bit-identical, not just close.

## 4. The fix

Every one of the three statistics is mathematically guaranteed to lie between
the sample's minimum and maximum. So `mart_forecast` now clamps each of them to
that range with a new macro in `dbt/macros/platform.sql`:

```sql
{% macro within_sample(stat, col) -%}least(greatest({{ stat }}, min({{ col }})), max({{ col }})){%- endmacro %}
```

```sql
{{ within_sample('avg(f.observed_wait_minutes)', 'f.observed_wait_minutes') }} as predicted_wait_minutes,
{{ within_sample(percentile('f.observed_wait_minutes',0.1), 'f.observed_wait_minutes') }} as lower_wait_minutes,
{{ within_sample(percentile('f.observed_wait_minutes',0.9), 'f.observed_wait_minutes') }} as upper_wait_minutes,
```

For a constant sample, min = max = v, so all three become exactly `v`. For any
other sample the clamp changes nothing that real arithmetic would produce.
Replaying the failed build's compiled SQL and the fixed SQL on the same snapshot:

| | Failed build's SQL | Fixed SQL |
| --- | --- | --- |
| Forecast rows | 441,932 | 441,932 |
| Quality test failures | 323 | **0** |
| Values the clamp changed | | 323 lower bounds, 7 upper bounds |
| Largest change | | 7.1e-15 minutes |

The quality test's SQL is unchanged.

### Alternatives rejected

| Option | Why not |
| --- | --- |
| Add a tolerance (for example `1e-9`) to the test | Weakens the gate for every row to hide an error in a few; the model would still publish values outside its own data |
| Special-case only p10 | Fails again when support reaches 5 (p90) and 7–8 (mean) |
| Force the prediction into `[p10, p90]` | Makes the test true by construction, so it could never catch a real problem |
| Compare rounded minutes | Same as a tolerance, and hides the wrong stored value |

### Side observation (not changed)

DuckDB's `avg` over doubles depends on summation order, which varies between
runs with parallel aggregation. Running the *unchanged* model twice on the same
data gave 3,792 predictions that differed at ULP level, 11 of which changed the
displayed whole minute at an x.5 boundary. That is harmless noise, but it is why
comparing two independently computed aggregates for exact equality is fragile.

## 5. What the fix does not cover

In a sorted sample, p10 interpolates between the first two values at position
`h = 0.1 × (n − 1)`, while the mean includes the first value plus `1/n` of every
gap above it. For n ≤ 9, `(n − 1)/n > h`, so the mean is strictly above p10
unless all values are equal. At n = 10 they can tie exactly, and from n = 11 a
skewed sample (ten 0s and one 100) has a mean above its p90.

The default 56-day window gives at most 8 samples. But `Settings` allows
`forecast_training_days` up to 365. From 64 days, n can reach 10, where the
mean and p10 can be exactly equal and rounding alone (which the clamp can't
fix for a non-constant sample) can fail the test. From 71 days, n can reach 11,
and the test would fail on correct data. Similarly, `forecast_min_days` may be set to 2, but the test
requires `support_count >= 3`. Neither is live; both are listed as follow-ups.

The backtest (`int_backtest_predictions`) computes the same three statistics
without the clamp. No test checks their ordering, but `mart_backtest` counts
coverage as `observed between lower and upper`, so a constant history of 3
scored against an observed 3 counts as a miss (p10 is 3.0000000000000004).
Coverage is biased slightly low. Applying `within_sample` there too is a
follow-up that changes a reported metric.

## 6. How the test catches it

`tests/test_modeling.py` builds a real warehouse through dbt from offline
fixtures. The fix adds a fifth fixture park (UTC) with two rides polled on
Sundays before the fixture's clock date, Sunday 2026-11-01:

| Ride | History | Raw DuckDB result |
| --- | --- | --- |
| 501 | Wait 3 on 3 Sundays | p10 = 3.0000000000000004 (today's failure) |
| 502 | Polls of 1, 2 and 2 minutes on 7 Sundays, so a daily average of 5/3 | mean = 1.6666666666666665 (the future failure) |

`test_forecast_quality_gate_accepts_constant_training_history` then:

1. renders the real `dbt/tests/assert_forecast_valid.sql` with Jinja (only `ref`
   and `var` are stubbed, as in `test_freshness_guard_rejects_empty_missing_and_stale_collections`)
   and asserts it returns no rows;
2. asserts that both rides forecast their constant value exactly, with a
   zero-width band.

Before the fix the first assertion failed with exactly the two fixture rows:

```text
E  Left contains 2 more items, first extra item: (5, 502, datetime.date(2026, 11, 1), 7, 56, 1.6666666666666665, ...)
```

## 7. Rollout

The service is an editable install of the main checkout, and each build runs dbt
in a fresh process that reads `D:\Repos\RideQueues\dbt`. The fix changes only
SQL, so **no restart is needed**: merging into `main` takes effect on the next
build.

1. Check that the running build isn't in its dbt stage (merging mid-build is safe,
   but a quiet moment is simpler to observe):
   `Get-Content data\live\state\warehouse_status.json`.
2. From `D:\Repos\RideQueues`: `git merge --ff-only fix-forecast-quality`.
3. The SQL change alters the build fingerprint, so the next build is a
   non-incremental full rebuild and takes longer than usual.
4. Because `quality_checked_at` is still September 23, the next cycle runs the
   full check. Expected: `data\live\state\job-models.json` shows
   `status: succeeded`, a new `last_success_at`, and `quality_checked_at` of
   today; `current.json` shows `tests_run: true`; the build's `build.log` shows
   `PASS assert_forecast_valid`. After that, the full check returns to daily.
5. Rollback: `git revert` the merge commit on `main`. The next build uses the old
   SQL again (and fails the full check as before, while fast publications
   continue).

Keep the report folders from September 24 to 28 until the fix is confirmed;
they are the evidence for this walkthrough.

## 8. Exercises

Run these from the repository (or the worktree before merge):

```powershell
$repo = "D:\Repos\RideQueues\.worktrees\fix-forecast-quality"   # D:\Repos\RideQueues after merge
Set-Location $repo
```

1. **See the overshoot.** In DuckDB and in plain Python:
   ```powershell
   uv run python -c "import duckdb; print(duckdb.sql('select percentile_cont(0.1) within group (order by x) p10, avg(x) mean from (values (3.0::double),(3.0),(3.0)) t(x)').fetchall()); print(3.0*0.8 + 3.0*0.2, 3.0 + 0.2*(3.0-3.0))"
   ```
   Why is `3.0*0.8` not exactly `2.4`? (Hint: neither `0.8` nor `2.4` has an
   exact binary representation.)
2. **Predict, then check.** The table in §3 counts many values; any single value
   fails for only some n. Guess which n fail when a daily average of 5/3 repeats
   n times, then check:
   ```powershell
   uv run python -c "import duckdb; [print(n, duckdb.sql(f'select avg(x)<percentile_cont(0.1) within group (order by x) or avg(x)>percentile_cont(0.9) within group (order by x) from (select 1 g, 5/3 x from range({n})) group by g').fetchone()[0]) for n in range(3,9)]"
   ```
   Now delete `group by g` (and the `1 g,`) and run it again. The n = 7 answer
   changes: DuckDB rounds `avg` differently in a grouped aggregate (which the
   model uses) than in an ungrouped one. The exact bits depend on how the engine
   adds the values up, not just on the values.
3. **Watch the test catch a mistake.** In `dbt/models/marts/mart_forecast.sql`,
   replace the `predicted_wait_minutes` line with the old
   `avg(f.observed_wait_minutes) as predicted_wait_minutes,` and run
   `uv run pytest tests/test_modeling.py -q -k constant`. Which ride fails, and
   why only that one? Undo, then restore only the old p10 line, and run again.
   Undo with `git checkout -- dbt`.
4. **The gate still bites.** The clamp can't hide a real contract breach. Run:
   ```powershell
   uv run python -c "import duckdb; print(duckdb.sql('select avg(x) mean, percentile_cont(0.9) within group (order by x) p90, max(x) from (select 0.0::double x from range(10) union all select 100.0) t').fetchall())"
   ```
   The mean (9.09) is above p90 (0) and inside `[min, max]`, so clamping leaves it
   alone and the quality test would fail. How many same-weekday samples does that
   need, and which `forecast_training_days` would allow it?

## 9. Glossary

| Term | Meaning |
| --- | --- |
| ULP | Unit in the last place: the gap between a double and the next representable one (about 4.4e-16 near 3.0) |
| `percentile_cont` | Continuous percentile: interpolates between neighboring sorted values |
| Fast build / full build | `dbt run` that publishes without tests / `dbt build` that publishes only if tests pass |
| Support | Number of prior same-weekday dates behind one forecast slot |

## Further reading

- David Goldberg, [What every computer scientist should know about floating-point arithmetic](https://docs.oracle.com/cd/E19957-01/806-3568/ncg_goldberg.html)
- DuckDB, [aggregate functions: `quantile_cont`](https://duckdb.org/docs/stable/sql/functions/aggregates)
