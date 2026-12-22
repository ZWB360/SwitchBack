<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12-173328?style=flat-square&logo=python&logoColor=E5C072" alt="Python 3.12" />
  <img src="https://img.shields.io/badge/DuckDB_+_dbt-Warehouse-173328?style=flat-square&logo=duckdb&logoColor=E5C072" alt="DuckDB and dbt" />
  <img src="https://img.shields.io/badge/FastAPI_+_Streamlit-Serving-173328?style=flat-square&logo=fastapi&logoColor=E5C072" alt="FastAPI and Streamlit" />
  <img src="https://img.shields.io/badge/PySpark_+_Delta_Lake-Parity-173328?style=flat-square&logo=apachespark&logoColor=E5C072" alt="PySpark and Delta Lake" />
  <img src="https://img.shields.io/badge/Azure_DR-Terraform-173328?style=flat-square&logo=terraform&logoColor=E5C072" alt="Azure DR via Terraform" />
</p>

# SwitchBack · Theme park queue intelligence

A runnable data engineering showcase (CLI/package `ridequeues`) built around immutable raw evidence, an atomic DuckDB/dbt warehouse, and two unified interfaces sharing the same **Pocket Almanac** visual system (Daylight Parchment & Lantern Night, R/G colorblind-safe `●` / `◆` / `▲` wait tiers): a private self-hosted **FastAPI companion app (`/app`)** and a **10-view Streamlit analytics workbench**. Built with **Python 3.12, httpx, Pydantic, Parquet, DuckDB, dbt, Dagster, FastAPI, Streamlit, Plotly, and optional PySpark with Delta Lake**, with off-site backups in **Azure Blob Storage provisioned by Terraform**. SQL is the warehouse interface; no ORM.

![SwitchBack Pocket Almanac companion — Lantern Night wide-screen split view with live crowd baseline, local weather, R/G colorblind-safe wait tiers, and interactive Esri park map](docs/images/switchback_hero.png)

> *Above: SwitchBack's self-hosted FastAPI companion (`/app`, intended for private/personal hosting behind `X-API-Key`). Below: the 3-screen companion showcase and the 10-view Streamlit analytics workbench.*

## Interfaces

### Pocket Almanac Companion (`/app` — private self-hosted PWA)

Served directly by FastAPI at `/app` for personal or small-group self-hosting (including headless VPS deployments with `RQ_DASHBOARD_ENABLED=false` and `X-API-Key` authentication). It overlays sub-minute raw Parquet polls and ThemeParks.wiki live metadata (operational `DOWN`/`REFURB` status, Lightning Lane return windows, Single Rider waits, showtimes, and per-ride GPS coordinates) on top of immutable DuckDB snapshots — adding park-relative crowd baselines, hourly *"below/above usual"* wait signals, local weather and operating hours, pre-aggregated 7-day ride history charts, an interactive Esri Park Map / Satellite view with `MarkerCluster`, and a 1-tap actual-wait stopwatch (`POST /v1/actual-waits`).

![SwitchBack Pocket Almanac — Daylight Parchment guide, Big Thunder Mountain ride detail with 7-day history, and interactive Satellite park map](docs/images/mobile_pwa.png)

### Analytics Workbench (10-view Streamlit app)

For deep historical exploration and the synthetic showcase demo, SwitchBack includes a full 10-view Streamlit workbench styled in the same pine, parchment, and brass palette.

![SwitchBack Streamlit analytics workbench with synthetic demonstration data](docs/images/overview.png)

| View | What it provides |
| --- | --- |
| Overview | Searchable park selector, live waits/status, stale flags, changes, forecasts, weather, holidays, published hours, and attributed historical summaries. |
| Park directory | Global map, region/operator filters, collection pauses, audited park geography and ride metadata curation. |
| Watchlist & alerts | Local profiles, favorite rides, wait thresholds, reopening events, and in-app notification history. |
| Ride explorer | Multi-ride overlays, weekday/15-minute median and p90 curves, distributions, and availability history. |
| Park patterns | Ride-by-time heatmap for a selected date and recurring daily patterns. |
| Downtime | Availability ranking, estimated episodes, duration distributions, and time between observed episodes. |
| Compare parks | Normalized crowd index, basket coverage, park trends, and curated ride-type comparisons. |
| Trip planner | Saved plans, must-do priorities, breaks and buffers, published operating intervals, lower-wait windows, fallback estimates, and forecast model evaluation. |
| Data workbench | Filtered observations, stale/outlier inclusion, CSV exports, and downloadable weekly HTML/CSV report bundles. |
| Data health | Collection attempts, permanent gaps, source staleness, deduplication counts, quality flags, publication details, and scheduled job outcomes. |

![Ride-by-time heatmap](docs/images/heatmap.png)

Charts use precomputed dbt models or SQL queries. The dashboard opens short
read-only connections to immutable warehouse publications. Filters are bound SQL
parameters. An optional shared password protects a privately hosted showcase;
see [deployment](docs/deployment.md).

## Run the showcase

Install [uv](https://docs.astral.sh/uv/getting-started/installation/), then run from
the project directory:

```bash
uv sync --frozen
uv run ridequeues demo
uv run streamlit run app.py
```

Open **http://localhost:8501**. These commands also work in PowerShell; Make is
optional. The demo creates 28 days of labeled synthetic observations for all
311 recorded entries across eight parks, about 1.74 million raw rows (counts from
the demo manifest, 2026-09-29), then builds the warehouse. It needs no
API account, contact address, or network access after dependencies are installed.
First generation/build takes roughly one to two minutes on a development machine.
Repeated `demo` calls preserve existing raw data and rebuild its warehouse. Use
a different `--data-dir` to generate a different demo.

A single command bootstraps data and starts the app:

```bash
uv run python -m ridequeues.service
```

Or use `docker compose up --build dashboard` with Docker Compose 2.24 or later.
The included hosting manifests and commands are documented in
[deployment](docs/deployment.md), including the current Railway setup boundary.

**Demo history is simulated**, using real names and IDs from recorded API metadata.
Every demo row has `is_demo=true`; its dataset, warehouse, and UI mode are separate
from live data. The synthetic waits are not historical Queue-Times observations.

## Collect real observations

Copy `.env.example` to `.env` and set `RQ_CONTACT_EMAIL` to your real address.
Only Queue-Times requests receive that contact. `RQ_PARK_SELECTION_MODE=all`
discovers the complete provider catalogue: **141 parks as of September 10, 2026**,
including all 69 tagged North America. New catalogue entries are discovered
without a code change. Pause individual parks in **Park directory**, or use
`yaml` mode and [parks.yml](parks.yml) for a restricted selection.

```bash
uv run ridequeues init
uv run ridequeues collect
uv run ridequeues build
uv run python -m ridequeues.service
```

The example configuration enables independent collection, model refresh,
enrichment, daily backups, and a read-only API. Open the dashboard at
**http://localhost:8501** and the API docs at **http://localhost:8502/docs**.
Select **Live data**; the synthetic demo remains separate. A complete global
collection takes approximately five minutes at the conservative request pace.

On Windows, start the hidden service and optionally install sign-in recovery:

```powershell
.\deploy\run-local.ps1 -Detached
.\deploy\install-startup.ps1
```

The sign-in task restarts failed services. It cannot collect while the PC is
powered off. See [deployment](docs/deployment.md) for persistent hosting and
[operations](docs/operations.md) for logs, recovery, and backup commands.

Choose one scheduling owner. The supervisor above uses independent lightweight
workers. For Dagster run history and scheduled assets, use:

```bash
uv run dagster dev -m ridequeues.orchestration.definitions
# Or persistent daemon + webserver + dashboard:
docker compose --profile live up --build
```

Dagster separates five-minute collection and warehouse refresh, hourly public
context, daily quality tests, and daily backups. Do not run its schedules against
a dataset already owned by the supervisor's workers.

**Historical coverage is explicit.** Queue-Times' public API supplies current
snapshots. An attributed import currently adds **210 daily park summaries across
seven parks**, covering August 10 through September 9, 2026. These are not
ride-level observations. The weather job requests January 1 onward reanalysis
where valid geography is available. [Historical data](docs/historical_data.md)
documents coverage, sources, and the unavailable year-to-date ride history.

The [API guide](https://queue-times.com/pages/api) states a five-minute refresh
cadence and requires linked attribution. It publishes no numeric request quota.
This project defaults to shared two-second inter-request pacing, bounded retries,
and `Retry-After` handling. [API discovery](docs/api_schema.md) records the verified
schema, sample bodies, park IDs, and usage-terms findings.

## Architecture and storage

![SwitchBack data platform architecture and system design](docs/images/architecture.png)

The live dataset defaults to `data/live`, configurable with `RQ_DATA_DIR`. Demo
data default to `data/demo`.

### Off-site backups

A daily job archives only evidence it has not captured before, plus a snapshot
of local state. A SQLite ledger tracks each file, and a raw file that changes
after capture stops the run. Archives are verified by SHA-256 and uploaded to
Azure Blob Storage, where the upload is confirmed by size and MD5. Old evidence
moves to cheaper storage tiers, and at most seven archives of each kind stay on
local disk. The job signs in as a certificate-based service principal limited
to one container, so no secrets live in the repository or `.env`. Terraform in
[`infra/azure/`](infra/azure/README.md) creates the storage, identity, access
roles and a budget alert.

This replaced daily full copies that had reached 30 GB on the same disk. A
restore from Azure into an empty directory, followed by a full rebuild, matched
the live warehouse's 19.5 million raw readings. The
[validation record](docs/validation.md) has the measurements, and the
[backup walkthrough](docs/backup_walkthrough.md) explains the design.

```text
data/live/
  raw/
    wait_times/park_id=160/dt=2026-09-09/HHMMSSffffff_cycle_uuid.parquet
    collection_log/park_id=160/dt=2026-09-09/HHMMSSffffff_cycle_uuid.parquet
    parks/dt=2026-09-09/*.parquet
    evidence/park_id=160/dt=2026-09-09/*.json
  enrichment/history/          # attributed external daily summaries
  compacted/                   # derived compacted Parquet; originals retained
  state/                       # registry, preferences, enrichment cursors, job status
  warehouse/
    parks.duckdb               # CLI mirror
    current.json               # atomic reader pointer
    versions/*.duckdb           # immutable publications
    reports/<version>/          # dbt logs and test artifacts
```

Publication retention defaults to two versions (`RQ_WAREHOUSE_RETAIN_VERSIONS`,
plus an hour's grace for active readers and any explicit diagnostic holds), and
`parks.duckdb` is hard-linked to the active publication when the filesystem
supports it. Older reports and interrupted build
files are removed only by a manual, preview-first cleanup that you approve; see
[operations](docs/operations.md#retention-cleanup). In the 2026-09-28 inventory
of this PC's live dataset, reports totalled 6.70 GB (about 3.1 GB older than 14
days), and six older build files left by interrupted runs totalled 17.34 GB.

`observed_at` is collector receipt time; `source_updated_at` is the upstream ride
timestamp. Both are timezone-aware UTC values in raw Parquet. Unique filenames
and atomic publication prevent collisions and partial reads. A failed park does
not discard successful parks. Empty responses still create a typed snapshot and
an audit row. Original bodies preserve unexpected upstream fields.

The warehouse includes staging views, park/SCD2 ride/date/time dimensions,
deduplicated observations, inferred downtime events, daily ride and park marts,
day curves, heatmaps, forecast/backtest models, and health marts. Exact schemas,
formulas, censoring rules, and platform macros are documented in
[modeling decisions](docs/modeling_decisions.md).

Query raw snapshots directly with DuckDB SQL:

```sql
SELECT park_id, observed_at, count(*) AS ride_rows,
       min(source_updated_at) AS oldest_source
FROM read_parquet('data/live/raw/wait_times/**/*.parquet',
                  union_by_name=true, hive_partitioning=false)
GROUP BY park_id, observed_at
ORDER BY observed_at DESC;
```

## Scrub, manipulate, and extend

Raw files remain immutable. Use audited directory forms to curate geography, ride
types, and comparison inclusion. Change business rules in dbt or curate the
[ride override seed](dbt/seeds/ride_overrides.csv), and rebuild:

```bash
uv run ridequeues build
uv run ridequeues test
uv run ridequeues --data-dir data/demo test
```

The seed classifies rides and excludes known food outlets/separate queues from
comparison baskets. Unclassified entries remain visibly unclassified; suggestions
do not become authoritative metadata. The workbench exports filtered records;
SQL and quality flags let you inspect anomalies without destroying evidence.

An optional **PySpark lakehouse** (module 3: merged, live rollout under way since
2026-10-24, not used by the live service) lands each raw Parquet file exactly
once in bronze Delta Lake tables with Spark Structured Streaming, then rebuilds
dbt's core staging tables as silver tables with exactly dbt's rules, checked
row for row against dbt. It runs natively on Windows and on Linux:

```bash
# Java 17 required (JAVA_HOME). Not on the live PC: there, follow spec Section 11.
uv sync --frozen --extra spark --extra azure           # a plain sync removes other extras
uv run ridequeues lakehouse setup                      # once: Delta jars, DuckDB extension
uv run ridequeues --data-dir data/demo lakehouse run   # bronze, then silver
uv run ridequeues --data-dir data/demo lakehouse check
```

In 3a every lakehouse command but `setup` refuses a dataset without `demo.json`,
so leaving out `--data-dir` (which means `RQ_DATA_DIR` or `data/live`) never
starts a run on live data. In the live checkout the sync above would remove the
`uv` that lives in its `.venv`; there, follow the
[operations live setup steps](docs/operations.md#lakehouse-module-3a)
with the service quiesced. The regular pipeline needs no JVM: dbt still builds
the dashboard's data from raw.
The [lakehouse walkthrough](docs/lakehouse_walkthrough.md) explains Spark and Delta
Lake with exercises; [operations](docs/operations.md#lakehouse-module-3a) covers
the commands, exit codes, locks and disk.
To learn PySpark by writing it, the [practice track](practice/README.md) has
twelve graded steps and a capstone.

The dbt project includes DuckDB and Snowflake profiles with adapter macros.
Changing profiles changes SQL execution; it does **not** upload local Parquet or
convert the dashboard into a Snowflake client. Load equivalent typed raw tables
first and install `--extra snowflake`. This deployment boundary is explicit.

## Development and checks

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
uv run ridequeues --data-dir data/demo test
```

Tests use recorded and deliberately synthetic fixtures, never live API calls.
They cover parsing, retries, separate-process concurrent writers, partial/all
failures, immutable publication, deduplication, downtime, hours inference, DST,
dashboard interactions, parameterized filters, CLI lifecycle, and Dagster assets.
CI runs lint, format, types, pytest, a demo build, and dbt tests. Separate jobs
test the Azure code against the Azurite emulator, validate the Terraform, and run
the Spark tests with Java 17 on Linux and on Windows.

See the [validation record](docs/validation.md) for the completed local checks,
demo dataset size, and deployment integrations that still need a target host.

`make setup`, `collect`, `dbt-run`, `dbt-test`, `dashboard`, `dagster-dev`, `demo`,
`test`, and `lint` wrap the commands. [Operations](docs/operations.md) covers
backups, rebuilds, failed runs, and scaling boundaries.

The [feature status](docs/roadmap.md) records implemented capabilities and remaining
extensions. See [API documentation](docs/api.md), [enrichment sources](docs/enrichment_sources.md),
the [interview walkthrough](docs/resume_showcase.md), and the [operations guide](docs/operations.md) for reproducible usage.

### Worktree setup and test output

Feature work happens in a git worktree under `.worktrees/`; the live service keeps
running from the main checkout. Each worktree needs its own environment and demo:

    uv sync --frozen --extra spark --extra azure   # plain `uv sync --frozen` removes extras
    uv run ridequeues demo --days 28              # without it, dashboard tests skip
    uv run ridequeues lakehouse setup             # once per PC: Delta's jars for the lakehouse

- Temporary test datasets come from pytest's `tmp_path`/`tmp_path_factory`; no
  `--basetemp` is needed even when the repository and temp directory are on
  different drives. The reusable dashboard demo lives in the worktree's `data/demo`.
- Do not add manually named `data/test-*` directories. Git ignores generated
  files, but ignoring them does not reclaim disk space.
- Dedicated CI jobs set `RQ_REQUIRE` (`demo`, `spark`, `azure,azurite`) so a
  missing requirement fails instead of skipping. Locally, run `pytest -rs` to see
  every skip and its reason.
- Spark needs Java 17 (Spark 4.2 also supports 21); point `JAVA_HOME` at it.
  The jars live outside the repository, in `RQ_SPARK_JARS_DIR`, so worktrees
  share them. The Spark tests' session fixture fetches and verifies them, and
  installs DuckDB's `delta` extension, on its first run, as `setup` does; the
  lakehouse commands never download.
- **`PYSPARK_PYTHON`.** Spark runs Python code in separate Python worker
  processes, started with `PYSPARK_PYTHON` or, when that is unset, the first
  `python` on `PATH`. On Windows that is often the Microsoft Store stub, so the
  workers die and Spark reports "Connection reset" between the JVM and its
  worker. This, not Java, was the old Windows failure. The lakehouse's session
  factory (`ridequeues.lakehouse.spark.get_spark`) sets `PYSPARK_PYTHON` and
  `PYSPARK_DRIVER_PYTHON` to the running interpreter, so the commands and tests
  need nothing. Set both to `.venv/Scripts/python.exe` yourself before starting
  Spark any other way, such as the `pyspark` shell or your own `SparkSession`.

## What this data cannot tell you

Posted waits are estimates and may be padded by operators. They do not measure
what an individual guest waited. The API lacks official hours, closure causes,
attendance, capacity, ride types, and missing history. Some entries are eateries
or alternative queues. A closed flag has several possible causes.

Hours, downtime, seasonal closure labels, and crowd indices are inferences.
The crowd index measures relative posted-wait pressure, not attendance. Forecasts
compare persistence, seasonal, and adaptive estimates with sample support and
chronological historical error. They are estimates, not guarantees.
Synthetic-demo accuracy says nothing about real-world forecasting skill. Weather, holidays, and published hours add attributed context; forecast evaluation
uses only features available at the prediction time. Special events, priority
access, and measured walking routes are not supplied by Queue-Times. Planner
walking buffers are user estimates, not turn-by-turn routing. Gaps remain visible rather than interpolated away.

The initial hosting topology is **one service/host with a persistent volume**.
Horizontal database sharing, distributed scheduling, multi-user accounts, and
high-availability infrastructure are outside this local-first implementation.
The only provisioned cloud service is Azure Blob Storage for backups; the
application itself still runs on one local machine.

[Powered by Queue-Times.com](https://queue-times.com/)
