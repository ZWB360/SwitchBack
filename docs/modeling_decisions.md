# Modeling decisions

The warehouse models **posted queue times**, collected from Queue-Times.com. These
are estimates published by operators; they are not measured visitor waiting times,
attendance counts, throughput, or a record of mechanical failures. The demo contains
synthetic waits over recorded park and ride metadata, in a separate data directory.

## Data flow and the publication boundary

```mermaid
flowchart LR
  A[Immutable JSON evidence and typed Parquet] --> B[Staging views]
  B --> C[Complete poll validation]
  C --> D[SCD2 ride dimension]
  C --> E[Distinct source readings]
  C --> F[Poll intervals and inferred park sessions]
  E --> G[Daily metrics and distributions]
  F --> G
  E --> H[Seasonal baseline and temporal backtest]
  G --> I[Immutable DuckDB publication]
  H --> I
  I --> J[Streamlit dashboards]
```

Raw Parquet and HTTP evidence are append-only. `build_warehouse()` takes a writer
lock, freezes the list of raw files, registers raw views in a private DuckDB file,
and runs dbt. Each individual raw file is atomically published. The three datasets
are not a distributed transaction: SQL accepts a complete poll only when its
successful audit row and exactly its declared number of distinct ride rows are
present. Incomplete concurrent polls appear in a subsequent build. Staging views
retain partial data for inspection; facts, live snapshots, SCD changes, and
duration models use complete polls.

On success, the builder checkpoints and moves the database into
`warehouse/versions/`, updates a canonical `warehouse/parks.duckdb` CLI mirror,
and atomically replaces `warehouse/current.json`. Dashboard connections resolve
the immutable version and open it read-only for a short query. A failed dbt model
or error-severity test leaves the prior pointer untouched. An external process
holding the canonical CLI mirror open on Windows can prevent that mirror update;
the application still publishes and reads the immutable version, with a warning.

The publisher retains the latest `RQ_WAREHOUSE_RETAIN_VERSIONS` versions (2 by
default), any explicitly held version, plus all versions less than one hour old,
and hard-links the `parks.duckdb` CLI mirror when possible. A Windows reader that
prevents old-file deletion extends that retention.
Raw retention is independent and is never applied by the publisher. Build logs,
compiled SQL, manifests, and test results are under `warehouse/reports/<version>`.
They should be archived or expired operationally once their audit retention period
is chosen. This is a full-refresh local design. At the supplied demo scale of
about 1.74 million raw rows, an initial validated build took under one minute on
the development host; workload and storage eventually require partition pruning,
incremental models, or a cloud warehouse.

## Model map

| Model | Grain and purpose |
| --- | --- |
| `stg_parks` / `dim_park` | Latest catalogue row per park, with source timezone and geography |
| `stg_wait_times` | One park/ride row per collector cycle, with raw replay count and quality flags |
| `stg_collection_log` | One park attempt per cycle, including failures |
| `int_complete_polls` | Successful snapshots whose declared and present ride counts agree |
| `dim_ride` | Park/ride/version SCD2 history, including explicit retired periods |
| `fact_wait_observation` | One distinct `(ride_id, source_updated_at)` source reading |
| `int_park_polls` / `int_park_sessions` | Inferred open status per poll and contiguous observed sessions |
| `int_ride_intervals` | Bounded elapsed intervals between consecutive complete ride observations |
| `mart_downtime_episodes` | One contiguous inferred downtime episode |
| `mart_ride_daily` / `mart_park_daily` | Park-local daily summaries |
| `mart_day_profile` | Ride, selected local date, and quarter-hour posted-wait summaries |
| `mart_wait_curve` | Ride, ISO weekday, and quarter-hour pattern across distinct historical days |
| `mart_heatmap` | Park, weekday, hour posted-wait summary |
| `mart_wait_histogram` | Ride and 15-minute posted-wait bins |
| `mart_forecast` | Supported next-seven-local-date weekday/quarter-hour baseline |
| `int_backtest_predictions` / `mart_backtest` | Held-out predictions and per-ride error summaries |
| `mart_live_board` / `mart_data_health` | Latest complete ride state and collection/source health |

`fct_wait_observation`, `fct_ride_downtime`, and `dim_time_of_day` are compatibility
views for the original specification's naming. `dim_date` covers 2000–2099;
`dim_time_slot` contains 96 quarter-hour buckets. Dates outside that planning
range still remain in facts; extend the date dimension if needed.

## Timestamps, grain, and repeated readings

Every raw row carries `observed_at` (collector receipt) and `source_updated_at`
(provider timestamp), both timezone-aware UTC instants. The fact retains the
earliest receipt for `(ride_id, source_updated_at)`, along with `poll_count` and
`last_observed_at`. Exact replays of the same collector cycle do not increase
`poll_count`; a repeated poll at a later cycle does. Poll observations remain in
staging for freshness and duration calculations.

The requested source grain assumes ride IDs are global. `park_collision` flags a
source key observed under multiple parks; the deterministic earliest receipt is
retained and the collided reading is excluded from aggregate metrics. Raw data
preserve both appearances. If later evidence disproves global ride IDs, changing
the public grain requires an explicit migration, rather than quietly changing
deduplication. `source_conflict` marks a source timestamp associated with different
waits or open states. Conflicts also remain inspectable and are excluded from
historical aggregates. `ride_key` joins the fact to the dimension version that
was effective at the earliest receipt.

Deduplicating source timestamps weights distinct published readings, not time.
A wait repeated in 12 polls contributes once to a historical posted-wait average;
those 12 polls still describe the duration for which the state was observed.
Source update semantics are not guaranteed by the provider: a timestamp may mean
last update or last state change. The freshness flag therefore means an old
source timestamp, rather than proof that an otherwise unchanged ride state is
wrong.

IANA timezones from `dim_park` derive local civil dates, weekdays, and time buckets.
Canonical timestamps remain UTC-aware. The fact's `local_date` is a DATE and
`local_time` is a TIME primitive; neither pretends to be an independent timestamp.
`observed_at_local` is an ISO 8601 string with microseconds and the **per-row UTC
offset**, derived from that row's instant and its park's IANA timezone. The
compatibility fact exposes the same unambiguous representation. For example,
`2026-11-01T01:30:00.000000-04:00` and `2026-11-01T01:30:00.000000-05:00`
share a local time bucket but represent different UTC instants during New York's
DST fall-back. Both parse to aware Python datetimes.

The staging view temporarily uses a local civil TIMESTAMP projection for timezone
calculations. Materialized facts and marts store local clock fields as TIME,
separate local DATE fields, offset-bearing ISO strings, or UTC-aware timestamps;
they do not persist naive datetimes. All sorting, elapsed durations, and deduplication
use UTC. Tests cover the DST overlap, UTC round trips, materialized timestamp
types, and a UTC instant whose local date is the previous day. SQL and Snowflake
sessions should use UTC.

## SCD2, missing rides, and classification

A successful complete snapshot can rename or move a ride, mark it absent, or
re-add it. Any changed ride name, land ID, or land name starts a new active
dimension version. The next complete poll closes the previous version. Absence
starts an explicit retired version until reappearance; an unsuccessful or
incomplete poll cannot retire a ride. A successful empty park snapshot is complete
and can retire every previously listed entry. Provider removals are observed
catalogue absence, not independently verified permanent decommissioning.

The model uses `(park_id, ride_id)` to track dimension history so an ID collision
is inspectable. There is exactly one current version per known pair and intervals
are half-open: `valid_from <= observed_at < valid_to`, with null `valid_to` for
the current version.

`dbt/seeds/ride_overrides.csv` is the explicit curation interface for ride types
and inclusion in comparisons. The initial seed excludes source-identified food,
alternate single-rider and VirtualLine queues, selected walkthroughs, and a splash
pool. It classifies a set of Efteling attractions plus rides explicitly named
as coasters in the recorded Alton Towers, Europa-Park, Islands of Adventure, and
Tokyo DisneySea responses. The broad Coaster category includes both family and
major attractions; it does not establish equal capacity, thrill level, or appeal.
Seed decisions have reasons and stable
IDs; edit them, then rebuild. The name-based `suggested_ride_type` is a review hint
only. Unreviewed entries remain **Unclassified** and included by default. This is
deliberately incomplete classification, visible in the dashboard, rather than an
unverified universal taxonomy. Comparable-type comparisons require reviewed rides.

## Operating hours and downtime

Operating hours are inferred because the API does not supply a calendar.
At each complete poll, the park is inferred open when at least
`park_open_threshold` (default **30%**) of included ride entries report open with
a non-stale, in-range reading. Curated exclusions do not inflate this denominator;
unclassified entries do contribute. Contiguous open polls become observed park
sessions, split at local midnight, closed status, or a gap longer than
`gap_threshold_minutes` (default **20 minutes**).

Ride intervals run from one complete observation to the next, in UTC. An interval
contributes time only if it is no more than 20 minutes, remains on the same local
date, has a valid fresh starting reading, and both endpoints infer the park open.
That requirement censors uncertain opening/closing boundary intervals and the last
observation; the model never extrapolates operating hours beyond observed evidence.
Consequently recorded operating minutes are a conservative observed duration,
not a park's published daily operating hours.

A closed ride contributes inferred downtime only within those valid intervals
and only if that ride was seen open at least once on the same local day. The
`seasonally_closed` field implements the requested heuristic but means **no
opening observed that day**. It cannot distinguish seasonal closure, maintenance,
a ride that never opened, or an unobserved opening. Stale observations do not prove
an opening. Adjacent qualifying closed intervals become downtime episodes. Large
gaps contribute zero estimated downtime; missing data never become an invented
outage. `data_gap_minutes` separately reports elapsed uncovered time after an
inferred-open ride observation, which may include an unknown closing boundary.

Daily availability is `100 * observed_open_minutes /
(observed_open_minutes + estimated_downtime_minutes)`, with null for no classified
time. Episode lengths, availability, and MTBF-style dashboard summaries are
descriptive estimates from status observations, not engineering reliability
measurements or confirmed failures. The inferred daily open/close fields are the
first and last observed open points; sessions preserve holes within that envelope.

## Quality policy

Source age at receipt greater than **20 minutes**, more than five minutes in the
future, or missing is marked stale. Posted waits outside **0–600 minutes** or
missing are marked outliers. Source conflicts, ID collisions, stale readings,
closed readings, and outliers are excluded from posted-wait aggregates. Outliers
are retained in facts and produce warning-severity dbt tests. The live board
also compares source and collection timestamps to the build clock. The live app
independently advances displayed freshness as wall-clock time passes.

In demo mode, the clock is the greatest collector timestamp in the fixture,
allowing the demonstration to remain reproducible. Live mode uses current UTC.
The dbt freshness test fails when the warehouse contains **no ride observations**,
or when any expected park has no successful collection or its last successful
collection is more than **30 minutes** behind the build's newest attempt. An initialized empty warehouse cannot
pass a validated build simply because there are no health rows. A recent failed
attempt cannot hide an old successful collection. `mart_data_health` covers parks
with recorded collection attempts, not every park in the source catalogue. A newly
configured park that has never been attempted has no health row yet; the warehouse
does not ingest `parks.yml` as an expected-poll registry. Check the selected park
configuration and orchestration results when reconciling expected coverage.
Gap tests warn for greater than
20 minutes after an inferred-open poll. Health metrics also report all collection
gaps, including unclassified or overnight periods, because missed observations
remain a permanent coverage hole. Default quality warnings are visible without
preventing publication; error-severity tests block a validated publication.

Freshness is measured against the build's own snapshot, not the wall clock. A
tested live build reads raw at its start, then compaction and dbt take over an
hour, so a check against `current_timestamp` saw every park as more than 30 minutes
old even when collection was healthy. `mart_data_health` therefore takes the
newest poll the build can see, failed or not, which is about when raw was read. It
reports `minutes_behind_newest`, how far each park's last success trails that poll
(the freshness test and the "Collection overdue" status use this), and
`snapshot_age_minutes`, the time from that poll to the build clock. Failed polls
count on purpose: if the source fails for every park while the collector keeps
polling, the newest poll keeps moving and each park falls behind it after 30
minutes. A collector that stops entirely leaves every park level with the newest
poll, so a separate dead-collector rule fails the test once, and marks expected
parks "Collection stopped", when the newest poll is more than **3 hours** older
than the build clock. On live that clock is the moment `mart_data_health` runs, so
the build's own duration (about 70 minutes today) uses part of the 3 hours; if
builds grow much longer, pass the build's start time to dbt instead.
`collection_age_minutes` keeps the wall-clock age for display. The live board still
ages readings by the wall clock, so after a long build a healthy park's status can
read "Source stale"; the freshness test does not use that status.

Schema tests cover primary keys, the exact fact grain, required source timestamps,
dimension relationships, SCD uniqueness/non-overlap, range flags, forecasts,
backtest training dates, and downtime bounds. The offline pytest fixture verifies
conflicting duplicates, raw replays, incomplete polls, failures versus retirement,
rename/reappearance, frozen source timestamps, outliers, DST, censored downtime,
whole-day closure, baseline support, no future leakage, percentile ties, and
failed-publication rollback.

## Queue pressure and cross-park comparison

The crowd index is a historical posted-wait percentile; it is not estimated
attendance. Each park's fixed comparison basket contains included ride IDs present
on **every observed local date** in the retained history. Presence counts closed
rides too, so a temporarily closed ride does not disappear merely because its
queue was zero. A newly introduced ride with shorter history stays outside the
basket. If no eligible basket or valid readings remain, the index is null.

For each ride's distinct valid posted reading `w`, use its own whole-history
distribution:

`percentile(w) = 100 * (count(wait < w) + 0.5 * count(wait = w)) / count(wait)`

This is an empirical percentile with midranks for ties. A constant-valued ride
receives 50, instead of falsely appearing maximally crowded. Average these
percentiles within ride and local date, then average those daily ride values
equally across the fixed basket. `basket_coverage` is the fraction of basket rides
with valid readings that day. Values near 50 represent the typical historical
position; larger values indicate relatively higher posted waits. Equal ride
weighting avoids an attraction with a faster-changing feed dominating the park.

Historical reference distributions are descriptive and use all retained history;
historical crowd values may be revised as history or curation changes. They are
not features used in the forecast or its backtest. Comparisons normalize each
ride's wait scale but cannot correct different operator padding, geography,
attraction mix, seasonal calendars, operating schedules, or missing observations.
Coverage and reviewed ride type should accompany any cross-park claim.

`mart_park_daily.avg_wait_minutes` averages the daily means of available basket
rides. Its p50/p90 summaries are percentiles of per-ride daily p50/p90 values among
included rides, **not pooled observation percentiles**. Ride daily metrics are
ordinary percentiles of distinct valid source readings. Weekday curves first
average each ride/date/quarter-hour, then summarize across dates so additional
polls within one date do not count as additional historical days. Midday is the
valid reading nearest local noon within 11:00–12:59; otherwise it is null.

## Forecast and backtest

The forecast is a transparent **weekday / quarter-hour seasonal mean** over the
previous 56 days. Each training row is the average of distinct valid posted
readings for one ride, local date, and slot. Predictions require at least three
independent prior dates with the same weekday and slot. Current local-date
observations are excluded from forecast training to avoid partial-day leakage.
There is no invented forecast when support is insufficient. Empirical p10 and
p90 of the supported historical daily slot means provide a descriptive range;
these are not guaranteed 80% prediction intervals and are not calibrated
probabilistic forecasts. The mean, p10 and p90 are each clamped to their training
sample's minimum and maximum. This only removes floating-point rounding (a constant
history forecasts exactly that value); see the
[forecast quality walkthrough](forecast_quality_walkthrough.md). The live board joins the supported slot 30 minutes
ahead; the forecast mart covers seven local dates.

The temporal backtest holds out the most recent seven observed dates. Every test
point trains only on dates strictly before that point, within the same trailing
56-day window, and requires at least two prior matching weekday/slot dates.
`int_backtest_predictions.latest_training_date` makes the cutoff auditable.
`mart_backtest` reports MAE, signed bias, empirical range coverage, distinct test
days, and tested slots. No random split, future crowd distribution, or future
wait enters these predictions. The test fixture deliberately changes the final
held-out day's posted wait and verifies that its prediction remains the prior
weekday baseline.

The baseline forecasts posted queues while a ride has historically been reported
open. It does not predict ride opening, park hours, breakdowns, actual visit time,
weather, holidays, special events, or unusual capacity changes. A forecast error
measured on synthetic demo data demonstrates the evaluation machinery; it is
not evidence of real-world predictive performance.

## DuckDB and Snowflake boundary

Adapter-specific file scans, timezone conversion, date arithmetic, ISO weekdays,
and series generation live in `dbt/macros/platform.sql`. Models otherwise use
common SQL and dbt relations. The `snowflake` target is configured in
`dbt/profiles.yml`; install the optional Snowflake adapter and provide credentials
through environment variables. `raw_table()` resolves Snowflake sources to
`SNOWFLAKE_RAW_DATABASE.SNOWFLAKE_RAW_SCHEMA.{parks,wait_times,collection_log}`,
with defaults `RIDEQUEUES.RAW`. Load those tables with the **same typed flattened
contract as the Arrow schemas** before running dbt against Snowflake. Store receipt
and source instants as timestamp types with UTC session semantics; date/time
macros convert local civil projections explicitly.

Changing `DBT_TARGET=snowflake` changes dbt execution; it does not upload local
Parquet, create cloud credentials, or rewrite Streamlit's DuckDB connection.
Cloud raw loading and a Snowflake dashboard reader are explicit deployment work.
The supplied publisher intentionally builds DuckDB. DuckDB and its offline SQL
suite have been executed here; the Snowflake target has not been integration-tested
against a real account. Treat the adapter branch as a reviewable migration path
until those warehouse integration tests run. This boundary is stated explicitly
instead of claiming that a profile can transfer a local database to the cloud.


## Global feeds and unknown readings

The global API exposes explicit null status, wait, and source timestamps. Raw
fields remain nullable. `is_unknown` marks any missing status/wait/source time;
unknown readings do not count as open, closed, downtime, or a usable posted wait.
A successfully collected unavailable feed is distinct from an HTTP failure.

For a known source timestamp the original ride/source-time grain is retained.
When the source time is null, `source_identity_at` uses receipt time and
`source_timestamp_missing=true` distinguishes it from a real source timestamp at
the same instant. This preserves each unknown poll without inventing an upstream
time. Null-to-known value conflicts at a shared real source timestamp are flagged.
The optional Spark export uses the same identity and preserves original nulls.

## Incremental publication and context

A lossless compacted layer and SQLite manifest preserve batch/file provenance and
checksums. Candidate databases copy prior immutable state, append new raw batches,
and repair affected staging polls and source identities. Late audits and metadata
changes are tested against a fresh full rebuild. SCD history, observation sessions,
and daily marts can recompute their full history to preserve boundary correctness.
Expensive history-tagged distributions and chronological forecast evaluation
refresh hourly, on quality builds, or after relevant semantic changes. Current
boards and near-term horizon estimates refresh each publication.

Audited registry overrides retain original park geography and ride metadata.
Weather, holiday scope, and published schedules preserve provider identity and
actual availability time. Invalid schedule dates/times remain evidence with
`interval_valid=false` and a validation reason. Only recent, matched, valid
`OPERATING` intervals constrain planning; missing entries are not closure proof.

## Near-term model comparison

The separate Python forecast layer writes `mart_forecast_horizons`,
`mart_forecast_backtest_points`, `mart_forecast_evaluation`, and
`mart_forecast_comparison`. It compares persistence (the current posted wait),
seasonal weekday/quarter-hour estimates, and adaptive seasonality using the known
current-day deviation and recent trend, for 15, 30, and 60 minutes ahead.

Evaluation uses hourly origins on the last seven local dates, with seven earlier
warmup days and a trailing 56-day seasonal training window. Seasonal support needs
at least three prior comparable dates. A label is the first usable observation
within ten minutes after the target; collection gaps longer than 20 minutes
invalidate that origin/target pair. Training uses completed earlier local dates.
Residuals become available for interval calibration only after their labels were
observed, strictly before the next forecast origin. The last 200 matured errors
calibrate an empirical range once at least ten exist; fewer samples produce an
explicit unavailable range.

MAE, signed bias, interval coverage/width, calibration support, and date coverage
remain visible. Comparisons against persistence use the same ride, origin, and
horizon to avoid comparing a selective seasonal sample with every persistence
prediction. Errors aggregate with their actual paired observation counts.
Persistence remains useful before seasonal history exists. Synthetic-demo scores
demonstrate the evaluation machinery, not real forecasting skill.

The current models do not fit weather coefficients. Weather and calendar context
are available with point-in-time metadata for future controlled experiments.
Historical ERA5 downloaded today cannot be treated as information known to an
older prediction; captured forecast vintages must accumulate first.
