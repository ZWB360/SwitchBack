# Operations and extension

## Configuration and commands

Pydantic Settings reads `.env` and `RQ_` variables; environment variables take
precedence. CLI `--data-dir` goes **before** the subcommand:

```bash
uv run ridequeues --data-dir data/demo status
uv run ridequeues --data-dir data/demo build
```

Use Park directory or `yaml` selection mode to restrict IDs; see [selecting parks](parks.md)
for global coverage and live startup instructions. The catalogue
refreshes daily. Defaults:
300-second polls, two-second request delay, three retries, 60-second retry budget,
20-minute source-stale threshold, 30% open-ride threshold, 20-minute gap threshold.
Live contact settings are checked before network requests.

`RQ_POLL_INTERVAL_SECONDS` controls the lightweight `watch` runner and its hosted
worker; `watch --interval 600` overrides it explicitly. Values below 300 seconds
are rejected. Dagster's declared schedule stays at five minutes; change the
schedule definition when deliberately adopting a different Dagster cadence.
The hosting service defaults to the demonstration only when no explicit mode
was supplied through environment variables or `.env`.

## Failures and immutable evidence

Parks fail independently. Original response bodies, including invalid payloads,
and collection logs remain available when the disk accepts writes. Disk failures
appear in structured logs/exit status; no process can guarantee an audit row on
an unwritable disk. `successes` means snapshot and audit publication completed;
`snapshots_written` separately counts retained raw snapshots when auditing failed.
Exit status is nonzero if every park fails.

An initial catalogue outage can delay dimensional metadata even if queue evidence
was captured. Recover connectivity and collect again. Temporary writes end in
`.tmp` and do not enter Parquet scans. Never rewrite a historical raw file to fix
a source error: flag it and change the modeled layer.

## Warehouse rebuilding and quality

```bash
uv run ridequeues build
uv run ridequeues test
```

A build freezes raw-file lists and creates a separate DuckDB candidate, publishing
only after success. `test` also gates publication on dbt error-level tests.
Outliers and long gaps warn and remain visible; freshness/contract failures are
errors. Failed builds retain the previous publication. Logs and dbt artifacts
live in `warehouse/reports/<version>/`.

Snapshot and audit files are separately atomic; discovery of files is not a
multi-file transaction. Models use complete-poll logic where completeness matters.
Failure or incomplete collection must not be mistaken for ride retirement.

Readers use immutable versions. The publisher keeps `RQ_WAREHOUSE_RETAIN_VERSIONS`
recent versions (2 by default), any version held in `retention-holds.json`, and
an hour's grace before pruning older ones. The `parks.duckdb` CLI mirror is
hard-linked to the active publication (falling back to a copy across filesystems),
so it takes no extra disk space. Before checkpointing, the publisher drops
build-only scratch tables (`warehouse_dirty_*`, `raw_*_delta`,
`warehouse_timezone_changes`, `warehouse_ingestion_stats`), and on history-due or
tested builds it starts a fresh compact database when the previous publication's
DuckDB free-block share reaches `RQ_WAREHOUSE_COMPACT_FREE_RATIO` (0.25 by
default, with at least 256 MiB free). On Windows, close external CLI connections
before expecting `parks.duckdb` to update. Build reports follow the manual
[retention cleanup](#retention-cleanup).

**Interrupted builds.** A build that is killed (a service stop or restart, a PC
shutdown) cannot run its own cleanup. It leaves its unpublished candidate (about
8 GB live) in `warehouse/builds/`, and `state/warehouse_status.json` keeps saying
`"running"`. The next build reads that status after taking `warehouse/writer.lock`.
Every build holds the lock from before it writes `"running"` until after its final
status, so a `"running"` status read under the lock proves that its build is dead.
If the recorded version is one a build could have generated, and it is not the
current, a retained or a held version, the build removes that version's own
unpublished files: `builds/<version>.duckdb`, `builds/<version>.duckdb.wal`,
`.<version>.canonical.tmp` and `.<version>.pointer.tmp`, each only when it exists
as a regular file reached without a link or reparse point. The two temporary
files are removed even when the version is retained in `versions/` (though never
when it is current or held): a build makes them only after moving its database
there, so a build killed while publishing leaves exactly that. The database
itself stays in `versions/` until normal version pruning removes it. It records what it
removed, and anything it kept with the reason, under `interrupted_build` in
`state/warehouse_status.json`, and logs a WARNING naming the version, stage, files
and bytes. It keeps that version's report directory (for diagnosis; normal report
retention applies), protected versions, links, every other file, and older
leftovers, which still go through [retention cleanup](#retention-cleanup). An
error while cleaning up is logged and never stops the build.

## Independent workers and job status

`python -m ridequeues.service` supervises the dashboard and enabled workers.
With `RQ_SEPARATE_MODEL_WORKER=true`, collection runs with `watch --raw-only`
and models refresh independently every `RQ_WAREHOUSE_REFRESH_SECONDS` (300 by
default). Expensive historical marts refresh hourly. The model worker runs the
dbt quality gate at least daily, while retaining the previous publication on a
failed candidate. Registry cycle heartbeats and `state/job-*.json` expose start,
completion, last success, duration, and errors to Data health.

Each dbt command of a build (`seed`, `run`, or the tested build's `build`) is
stopped after `RQ_DBT_TIMEOUT_MINUTES` (60 by default, at most 1440). The build
then fails with an error that names the setting and publishes nothing, and the
next build starts over. A full-history `dbt run` took 18 to 26 minutes on the
live warehouse in October 2026, longer while the PC was busy. If builds start
failing this way, look for a slow model in that version's
`warehouse/reports/<version>/logs/dbt.log` before raising the limit.

Status files (`state/job-*.json` and `state/warehouse_status.json`) are replaced
atomically, so a reader always sees a whole old file or a whole new one. On
Windows a replace fails while any other process has the file open, so a refused
replace is retried for up to 5 seconds. A write that still fails is logged as a
WARNING ("Could not save job status …" or "Could not record the warehouse build
status …") and the worker or build carries on. A worker keeps its record in
memory, so its next successful save writes the whole record. The build status is
best-effort: `warehouse/current.json` remains the record of what is published.
Its replace is retried the same way, but if it still fails, the build fails and
readers keep the previous version. Since this was rolled out on 2026-10-24,
reading the status files (Data health, backups, cleanup, an editor or a script)
no longer endangers the service. Before that, one open reader could stop every
worker.

`RQ_ENABLE_ENRICHMENT=true` starts hourly weather, holidays, published-hours, and
external-history imports. Provider/park failures remain explicit and retry later.
`RQ_ENABLE_BACKUPS=true` starts daily checked backups. `RQ_API_ENABLED=true`
starts the read-only API. Single-owner worker locks reject duplicate runners.

The Dagster alternative has five UTC schedules:

| Job | Schedule | Serialized workload |
| --- | --- | --- |
| `collect_raw` | Every five minutes | collector |
| `refresh_warehouse` | Minute 1, 6, 11, ... | warehouse |
| `daily_dbt_quality` | 04:15 | warehouse |
| `hourly_public_context` | Minute 7 each hour | enrichment |
| `daily_backup` | 04:45 | backup |

The queue allows four workloads concurrently, at most one run per workload.
Refresh and quality share the warehouse slot. In-flight jobs cause redundant
schedule ticks to be skipped instead of building an unbounded backlog. Do not enable these schedules on a
dataset already owned by local supervisor workers. A slow collection still takes
longer than its target interval; inspect queue backlog and duration.

## Pausing builds

A build pause asks the automatic builders not to start a new warehouse build
until it ends. It never stops a build that is already running. Use it before a
[safe restart](#safe-restart); `cleanup-apply` takes one of its own. How it works,
with exercises:
[hygiene walkthrough, part D](hygiene_walkthrough.md#part-d-rollout-follow-ups).

```bash
uv run ridequeues --data-dir data/live pause-builds --minutes 120 --reason "service restart" [--wait]
uv run ridequeues --data-dir data/live resume-builds
uv run ridequeues --data-dir data/live status
```

`pause-builds` writes `state/build-pause.json` (an id, the reason, who set it, and
when it was set and ends) and prints the new pause together with any pause it
replaced. A pause lasts 1 to 1,440 minutes (24 hours) and needs a reason. It ends
by itself; `resume-builds` removes it early. With `--wait`, the command then waits
until no build holds `warehouse/writer.lock`, for at most as long as the pause
lasts, logging each minute, and prints `build_running` and `waited_seconds`. It
exits 1 if the pause ends while a build is still running. `status` shows the
active pause as `build_pause` (or `null`) and the last recorded build as `build`:
its status, stage, version, and start and completion times from
`state/warehouse_status.json`.

An expired, corrupt or implausible marker (one that claims to last more than 24
hours from now) counts as "not paused"; corrupt and implausible ones are logged as
warnings. The pause *fails open* on purpose: it decides when builds run, while
`writer.lock` and cleanup's own checks keep files safe.

| Builder | Honors the pause |
| --- | --- |
| Model worker (`model-watch`), checked before each build of a cycle | Yes |
| Combined `watch` loop (`RQ_SEPARATE_MODEL_WORKER=false`) | Yes: logs `build_deferred` and keeps collecting |
| Manual `build` and `test` | No: a WARNING says the build "was started by hand and runs anyway" |
| Dagster schedules | No: module 5 decides how Dagster honors it |
| Service bootstrap build (only when nothing is published) | No: it never happens on the live dataset |

An honoring build checks twice: before it takes `writer.lock`, and again just
after, so a build that was already waiting for the lock when the pause began
defers as well. A model cycle whose fast build is paused records status
`"deferred"` in `state/job-models.json`: `last_success_at` stays unchanged, and
the previous result is carried forward with `quality_checked: false` and the
reason under `deferred`. If only the tested build is paused, the cycle's fast
publication is recorded as the success it is, with `quality_deferred` set and the
quality check still due. Data health shows "Deferred (builds paused)" with the
reason. Publication stops while builds are paused, so the dashboard keeps showing
the last publication and its timestamps grow older; that is expected.

## Backups and restore

```bash
uv run ridequeues backup                                  # incremental run
uv run ridequeues backup --full --output data/exports     # one self-contained archive
uv run ridequeues verify-backup data/backups/evidence/TOKEN.zip
uv run ridequeues restore data/exports/ridequeues-TIMESTAMP.zip data/restored
uv run ridequeues restore-remote data/restored            # remote chain + newest state
uv run ridequeues --data-dir data/restored build
```

How it works, with exercises: [backup walkthrough](backup_walkthrough.md).

Each incremental run writes two checksummed archives under `RQ_BACKUP_DIR`:
`evidence/<token>.zip` holds raw and enrichment files not captured before, and
`state/<token>.zip` holds a full snapshot of `state/`, `parks.yml` and the ride
override seed. State is snapshotted before evidence is listed, so a restored
cursor never refers to missing evidence. `ledger.sqlite` records every archived
file; a changed raw file stops the run, because raw evidence must never change.
The ledger belongs to one dataset; give each dataset its own `RQ_BACKUP_DIR`.
`.env` and credentials are never archived. Local preferences, plans and curation
are, so treat archives as private project data.

With `RQ_BACKUP_AZURE_ACCOUNT_URL` set, archives upload to Azure Blob Storage
and are confirmed by size and MD5. Local archives beyond `RQ_BACKUP_LOCAL_KEEP`
(default 7) per kind are deleted only after confirmation. Azure keeps every
evidence archive and the newest `RQ_BACKUP_REMOTE_STATE_KEEP` (default 30) state
snapshots; evidence moves to cheaper tiers after 30 and 90 days. Without a
remote, evidence archives are never deleted locally. Demo datasets are never
uploaded.

A machine with Azure backups needs the extra installed: use
`uv sync --frozen --extra azure`. A plain `uv sync --frozen` removes the Azure
packages, and each backup then fails with "Install the optional Azure
dependencies" (shown in Data health) until the extra is reinstalled.

If an upload fails (offline, expired certificate), the archive stays local as
pending and the next run retries it first. Data health shows the pending count.
Unattended runs authenticate as the `ridequeues-backup` service principal using
the `RQ_BACKUP_AZURE_*` settings; see [Azure setup](azure_setup.md). Rotate its
certificate before `terraform output certificate_expires`:
`uv run ridequeues backup-certificate --force`, then `terraform apply`.

On a new machine or after losing `data/backups/`, run
`uv run ridequeues rebuild-backup-ledger` before the next backup, so existing
evidence is not uploaded again. `import-backup-base <zip>` seeds an empty ledger
with an existing full archive.

Restore verifies every archive before writing and requires an empty target.
An interrupted restore retains `.restore-incomplete`, and the warehouse refuses
to build it. Rebuild after restoring, because warehouse files are local to their
original host. Restore `configuration/parks.yml` and
`configuration/ride_overrides.csv` to their project locations when migrating;
keep `.env` and the certificate in a private credential store.

Concurrent polls may straddle the backup cutoff. Their evidence is retained, and
complete-poll SQL prevents an incomplete observation from implying ride
retirement. Back up Dagster's separate volume if run/event history matters.

## Retention cleanup

Cleanup is manual and preview-first. As with every command, `--data-dir` goes
before the subcommand. How it works, with exercises:
[hygiene walkthrough, part B](hygiene_walkthrough.md#part-b-retention-cleanup-and-logging).

```bash
uv run ridequeues --data-dir data/live cleanup-preview [--path data/<scratch-dataset> ...]
```

The preview never deletes or locks anything. It writes `manifest.json` and
`summary.md` to `<data_dir>/cleanup/<time>Z-<id>/` and prints the manifest's
digest. Candidates are build leftovers (a database and its WAL together),
reports whose name and newest file are both older than 14 days, temporary files
from interrupted publications, `artifacts/*.log.before-*` restart copies older
than 14 days, and nominated scratch datasets. A nomination must be a whole
directory directly under `data/` or `.test-tmp/`, named by its real path, and
never `live`, `backups`, or `demo` in any letter case. Current, retained, active,
and held versions are never listed. Links, reparse points, and entries your
account cannot read are skipped as inaccessible.

After reviewing the summary, and only with explicit approval of that digest:

```bash
uv run ridequeues --data-dir data/live cleanup-apply --manifest <dir>/manifest.json --confirm <digest> [--repo-root <checkout>] [--wait-minutes N]
```

Apply refuses a different digest, a manifest older than 24 hours, one already
applied, and one from another data directory or checkout (`--repo-root`, default
the current directory, must match the manifest). It claims `result.json` before
deleting anything. Warehouse targets run under `warehouse/writer.lock` in batches
of up to five seconds, pausing one second between batches so a waiting build
can take the lock.

While it works on warehouse targets, cleanup also
[pauses automatic builds](#pausing-builds), so the model worker starts no new
build between its batches. It takes a 15-minute pause (a *lease*), renews it after
every batch and every minute of waiting, and removes it as soon as the warehouse
targets are done, before log copies and nominated datasets. If a pause is already
active, for example your own `pause-builds`, cleanup uses it and never renews or
removes it. If that pause runs out before cleanup is done (a pause that was too
short, or the leftover of a cleanup that was killed), cleanup logs a WARNING and
takes its own pause from then on; if you remove it with `resume-builds`, builds
stay resumed. If a build holds `writer.lock` when cleanup needs it, cleanup waits
up to 90 minutes for that build to finish (`--wait-minutes N`; `0` stops at once,
as before this change). It logs the running build's version, stage and start
time with the limit and deadline, then its progress every minute. Nothing is
deleted while it waits, and Ctrl-C stops it safely.

Each target is revalidated against its rule, the protections, and its recorded
fingerprint, and only the verified entries are deleted. Outcomes are `deleted`,
`skipped` (with a reason), `partial` (stopped after removing some entries), or
`failed` (nothing removed); the run finishes as `complete`, `stopped`, or
`interrupted`. The command prints the run status as `"run"` (with a `"reason"`
when it is not `complete`) and `"lock_wait_seconds"`, and exits 1 when the run is
not `complete` or any outcome is partial or failed. `result.json` also records
`lock_wait_seconds` and `build_pause`: `held` (cleanup's own pause),
`already paused: …` (ending in `; when it ended: held` if cleanup took its own
pause after that one ran out), `not paused: …` (the marker could not be written;
cleanup carries on without one) or `not needed` (no warehouse targets). After every
apply, check that printed `run` field and `result.json`: a `stopped` run now
means a build still held the writer lock when the wait ran out (at once with
`--wait-minutes 0`), or the protections (current.json, the holds file, the build
status) could not be read. Check `reason`: nothing further was deleted; let the
build finish, or fix the unreadable file, then preview again. A manifest applies
once regardless; preview again to retry.

Protect evidence with `uv run ridequeues --data-dir data/live cleanup-hold <version> --reason <text>`,
which adds to `warehouse/retention-holds.json` (edit that file to remove a hold).
Reported bytes are logical sizes; measure reclaimed space from drive free space.

## Windows startup and recovery

```powershell
.\deploy\run-local.ps1 -Detached
.\deploy\install-startup.ps1
# To stop the application deliberately:
.\deploy\stop-local.ps1
# To remove sign-in startup (leaves current processes alone):
.\deploy\remove-startup.ps1
```

The current-user scheduled task starts a hidden supervisor after sign-in and
retries failed exits five times at one-minute intervals. The supervisor stops
all workers when any one exits, so these retries are the only crash recovery.
`run-local.ps1 -Detached` bypasses them: after a manual stop, restart with
`Start-ScheduledTask -TaskName RideQueues-<suffix>` (the name is in
`artifacts/startup-task.json`) to keep them. The launcher verifies
existing project processes to avoid duplicates. Stop verifies executable paths
and command modules before stopping the project process tree. Logs are
`artifacts/service.stdout.log` and `artifacts/service.stderr.log`; restart copies
the previous logs to `.before-<timestamp>` files, which the retention preview lists
after 14 days. Successful per-park results log at DEBUG, which the service does not
enable, so read them from `raw/collection_log` instead; failed parks and
audit-write failures log at WARNING; httpx request lines are suppressed. PID/task
records live in `artifacts`.

The PC must be powered on and signed in. A cloud host is needed for collection
independent of this PC. After restart, check both `/_stcore/health` on port 8501
and Data health's collection/publication timestamps. A responding web server does
not prove that upstream data are fresh.

### Safe restart

Stopping the service kills a running build outright, so the build never runs its
own cleanup. Checking that no build is running and then stopping is not enough:
on 2026-09-30 the model worker started a build one second after such a check,
and the stop killed it. Pause builds first, wait for the running build to finish,
then stop. In PowerShell, from the main checkout:

```powershell
# 1. Stop new automatic builds, then wait until no build is running.
.venv\Scripts\python.exe -m ridequeues.cli --data-dir data/live pause-builds --minutes 120 --reason "service restart" --wait
# 2. Stop the service.
.\deploy\stop-local.ps1
# 3. Make the change, then start the service through its scheduled task.
Start-ScheduledTask -TaskName RideQueues-<suffix>
# 4. Check /_stcore/health and Data health, then let builds run again.
.venv\Scripts\python.exe -m ridequeues.cli --data-dir data/live resume-builds
```

If step 1 exits 1 (a build outlasted the pause), run it again, or accept the
interruption: the next build removes the interrupted candidate
([interrupted builds](#warehouse-rebuilding-and-quality)). Resuming before the
start in step 3 is equally safe; resuming after it lets you check the service
first. If you forget step 4, the pause expires by itself.

`--wait` waits for `writer.lock`, not for `state/warehouse_status.json` to stop
saying `"running"`. Only a new build rewrites a stale `"running"` status (left by a
killed build, or by a lost final status write), and the pause stops new builds,
so a wait on the status file could never end. `writer.lock` is held by exactly
the build that is running, and released when it ends or dies. `stop-local.ps1`
has no switch that does step 1 for you.

The procedure relies on the running service honoring the pause. The first
restart onto this version still runs the old workers, which do not: use the
earlier careful procedure, or accept one interruption, which the new code's first
build cleans up.

## Curation

Edit `dbt/seeds/ride_overrides.csv` to classify entries and control comparison
inclusion. Keep `(park_id, ride_id)` unique. Rebuild after seed or SQL changes.
Platform-specific expressions are isolated in `dbt/macros/platform.sql`.

## Lakehouse (module 3a)

Built on branch `module-3-lakehouse` on 2026-10-22 and merged (PR #8); the
owner reviewed module 3 on 2026-10-24. Its setup is done on the live PC
(2026-10-24); its live runs are part 3b's rollout. The lakehouse is an optional
second path beside dbt. PySpark, the Python interface to the Apache Spark
engine, copies each raw Parquet file once into **bronze** tables and rebuilds
dbt's five core staging tables as **silver** tables with exactly dbt's rules.
Both are **Delta Lake** tables: Parquet files plus a transaction log that adds
commits, history and safe rewrites. dbt still reads raw and builds everything
the dashboard and API use, so no lakehouse command changes them. How it works,
with exercises: the [lakehouse walkthrough](lakehouse_walkthrough.md).

### Lakehouse setup

The lakehouse needs the `spark` extra and Java 17 through `JAVA_HOME` (Spark
4.2 also supports Java 21). Install the extra, then fetch Delta Lake's jars
once:

```bash
uv sync --frozen --extra spark --extra azure   # plain `uv sync --frozen` removes extras
uv run ridequeues lakehouse setup
```

`setup` downloads exactly three pinned jars into `RQ_SPARK_JARS_DIR` (default
`%USERPROFILE%\.ridequeues\spark-jars\delta-4.4.1`, shared by every checkout):
Delta Lake's two, and on Windows `hadoop-bare-naked-local-fs`, which lets
Hadoop (the storage library under Spark) use local files without
`winutils.exe`. Each jar must match its pinned size, SHA-256 and SHA-1. `setup`
also installs DuckDB's `delta` extension (DuckDB downloads it into
`~/.duckdb/extensions/<DuckDB version>/`; it is how `check` reads the tables
without Spark), and prints the Java, PySpark and DuckDB versions in use and the
extension's version as `duckdb_delta`. Commands never download, so the
lakehouse works offline after setup: a missing or corrupt jar stops a command
(exit 1) with a hint to run `setup` again, and `check` loads the extension with
DuckDB's automatic installs off, reporting `duckdb_unavailable` without it. Run
`setup` again after DuckDB is upgraded, as extensions are per DuckDB version.

Spark runs in local mode: one Java process (JVM) on this PC with
`RQ_SPARK_CORES` worker threads (default 2) and an `RQ_SPARK_DRIVER_MEMORY`
heap (default `2g`). The session factory points `PYSPARK_PYTHON` at the running
interpreter (see the README's worktree notes) and refuses a session whose time
zone is not UTC.

### Lakehouse commands

As with every command, `--data-dir` goes before the subcommand:

```bash
uv run ridequeues --data-dir data/demo lakehouse run      # bronze, then silver
uv run ridequeues --data-dir data/demo lakehouse status
uv run ridequeues --data-dir data/demo lakehouse check
```

In part 3a every lakehouse command but `setup` refuses a dataset without
`demo.json` (the marker `ridequeues demo` writes): it exits 1 before it takes
the lock or starts Spark. The default dataset is the live one (`RQ_DATA_DIR`,
which `.env.example` sets to `data/live`, or `data/live` itself, relative to the
working directory), and 3a never touches live data. Part 3b adds `--live`, the
only way past the refusal, with a hard memory cap
([Lakehouse live runs](#lakehouse-live-runs-module-3b)). The hints `check`
prints name the dataset with `--data-dir`, so a pasted hint acts on the dataset
it was about.

| Command | Does | Lock and run record |
| --- | --- | --- |
| `lakehouse setup` | Download and verify the jars and DuckDB's `delta` extension; print the versions | no |
| `lakehouse bronze [--dataset X] [--since D] [--until D] [--max-days N] [--reopen D]` | Land each raw file not yet in bronze, exactly once, for the nine raw Parquet datasets (3a: wait times, collection log, parks and park registry; 3b added cycle log, holidays, operating hours, ride overrides and weather) | yes |
| `lakehouse silver` | Rebuild the six silver tables from bronze (a full refresh; 3b added `ride_versions`) | yes |
| `lakehouse run` | Bronze for every dataset, then silver, even when a bronze day failed | yes |
| `lakehouse status` | Per table: version, rows, files, bytes, bytes `VACUUM` would delete, bytes on disk; sealed days; the lock's holder; the last run | no |
| `lakehouse check` | Bronze against raw and its seals, duplicate silver keys, DuckDB reads | no |
| `lakehouse maintain` | `OPTIMIZE` each newly sealed bronze day once, then `VACUUM` | yes |
| `lakehouse reset --layer bronze\|silver [--dataset X] [--dry-run]` | Remove tables together with their checkpoints and seals | yes, unless `--dry-run` |

Every command prints one JSON document on standard output. Exit codes: **0**
for success, **1** when the run recorded an error or `check` found a problem,
**2** when another lakehouse command holds the writer lock. A bronze day that
fails is recorded and skipped; the run goes on and exits 1. One exception to
"JSON only": when `maintain`'s `VACUUM` deletes files, Delta prints "Deleted N
files and directories ..." from the JVM before the JSON. Walkthrough
[part H4](lakehouse_walkthrough.md#h4-what-check-looks-for) says what each
`check` problem means and what to do.

### Lakehouse lock and run records

A writing command takes `lakehouse/writer.lock` without waiting and records its
holder (process id, command, start time) in `writer.owner.json`. A second
writer prints who holds the lock and exits 2 before starting Spark. There is
one writer at a time because on Windows Delta's `LocalLogStore` makes a commit
atomic only inside one JVM, and two queries sharing a streaming checkpoint
would corrupt it. `status`, `check` and `reset --dry-run` only read: they take
no lock and can run beside a writer. This lock is separate from the
warehouse's: dbt builds and lakehouse commands never wait for each other, but
they compete for memory.

Each writing command saves `lakehouse/_runs/<run_id>.json` when it starts
(status `running`) and again when it ends (`succeeded`, `failed` or
`interrupted`), with its arguments, timings, row counts, errors and
`peak_rss_bytes`: the most memory the Spark process tree held, sampled every
2 seconds. `status` shows the newest record.

A command killed hard (its window closed, `taskkill /f`, a crash) leaves
`writer.owner.json` and a record that says `running`, although Windows releases
the lock itself. `status` then marks both `"stale": true`: the owner's process
is gone, or is a newer process that reuses its id. The next writing command
replaces the owner file; the stale record stays as the run's only trace.

### Lakehouse disk, maintenance and reset

```text
data/<dataset>/lakehouse/
  bronze/<table>/    append-only Delta tables, partitioned by _source_day
  silver/<table>/    Delta tables, replaced by each full refresh
  _ckpt/             streaming checkpoints (per busy dataset and day; per small dataset)
  _state/            sealed-day markers and the days already optimized
  _runs/             one record per writing command
  _spark/            Spark's warehouse folder (empty: tables are addressed by path)
  writer.lock
```

On the 28-day demo (1.74 million raw rows in 4.4 MB of raw files), a first
`run` took three minutes on 2026-10-22 and left 8.0 MB of bronze and 46.5 MB of
silver on disk, plus under 1 MB of checkpoints, seals and run records; the
Spark process tree peaked at 2.8 GB with the default `2g` heap. Silver is the
larger because `wait_readings` keeps a 32-character `observation_key` per
reading, which does not compress.

Each later `silver` run adds a new version of every silver table. Delta keeps
the files older versions need until `VACUUM` removes those older than its
7-day retention (Delta refuses anything shorter), so silver's disk use grows
with each refresh until `maintain` runs. `maintain` also compacts each bronze
day once, after it is sealed, so its cost stays one day's worth. Nothing runs
it on a schedule. Live sizes are unknown until part 3b's pilot: the spec
estimates bronze near the 1.3 GB of today's compacted batches and silver
similar, but on the demo silver is six times bronze. `status` reports actual
bytes. The lakehouse is not backed up: it is rebuilt from raw.

Never delete lakehouse folders by hand; the pieces are coupled. Deleting a
bronze table but not its checkpoints makes the next run ingest nothing, and
deleting the checkpoints but not the table would duplicate every row: bronze
refuses such a day (recorded as failed) and `check` reports
`checkpoint_missing`, or `duplicate_rows` once a file's rows landed twice. Run
`lakehouse reset --layer bronze|silver [--dataset X] --dry-run` to list what
would go, then again without `--dry-run`. `reset` takes the writer lock and
renames each piece to `<name>.deleting-<UTC time>` before removing it; on
Windows the rename fails while any reader holds a file, and the reset then
undoes its renames and changes nothing.

### Lakehouse: the JSON evidence (part 3c-B)

Built on branch `module-3c-evidence` (stacked on 3b) on 2026-10-23 and merged
(PR #10); **not rolled out** (its backfill comes last in the rollout). Bronze
also lands the two raw folders of JSON evidence, the exact HTTP answers the
collector (`raw/evidence/`) and the enrichment jobs
(`raw/enrichment_evidence/`) save, each beside its
`.metadata.json`. Each file is read as bytes and becomes one row of one of two
tables both folders share, `evidence_bodies` and `evidence_metadata`, with its
SHA-256, its text, and its original bytes when the text is not exact UTF-8. A
park's wait times are also parsed, with unknown top-level keys kept. How it
works, with exercises on a small synthetic folder: walkthrough
[part E](lakehouse_walkthrough.md#part-e-the-json-evidence).

- Plain `lakehouse bronze`, `--live` included, lands the nine Parquet datasets
  only, so a Parquet backfill never starts the evidence's (3c decision C12).
  The evidence lands when named: `--dataset evidence`,
  `--dataset enrichment_evidence`, or both, after any Parquet dataset named
  with them. Each folder gets one query per day, with its own checkpoint
  (`_ckpt/b/evidence/<yyyymmdd>/`, `_ckpt/b/enrichment_evidence/<yyyymmdd>/`)
  and seal (`_state/sealed/<folder>/`). `lakehouse run` lands no evidence, as
  silver reads none.
- An empty body (an error answer without content) lands no row; its metadata
  does, and records the SHA-256 of no bytes. A seal counts the files with bytes,
  reconciles the empty ones through their metadata, and counts those nothing
  accounts for in `unaccounted_empty_files`, which `check` reports.
- `lakehouse check` adds five problems: `evidence_checksum_mismatch`,
  `evidence_unpaired`, `evidence_ledger`, `evidence_count_mismatch` and
  `missing_evidence`. Walkthrough
  [part E6](lakehouse_walkthrough.md#e6-what-check-adds) says what each means
  and what to do. Expect `evidence_count_mismatch` for a 2xx body the service
  refused, such as one with a field whose type changed: its rides never reached
  `wait_times`, and the poll's `collection_log` row has the error. A poll whose
  wait times are still in raw, waiting for bronze, is not counted: the
  `wait_times` ledger reports the file. `missing_evidence` covers every poll
  logged with an HTTP status, as the collector saves every answer before it
  retries or logs the poll.
- **`check` is for demo and lab folders only.** It refuses a folder without
  `demo.json`, and after 3b's merge `check --live` is refused without
  `--against-warehouse`, whose live check covers the nine Parquet datasets. On
  live data the evidence is verified only as bronze seals each day (every file
  with bytes landed once, the empty files reconciled). Where its checksums,
  pairs and poll reconciliation will run live is 3c decision C13, still open.
- Both folders share their tables, so
  `lakehouse reset --layer bronze --dataset evidence` (or
  `enrichment_evidence`) removes both tables with both folders' checkpoints and
  seals.
- Not covered yet: `status` and `maintain` leave the two tables out (evidence
  days are not compacted or vacuumed), and `check` does not compare a sealed
  evidence day with its seal. Live, the evidence is the largest backfill: about
  79,000 Queue-Times files a day (a body and its metadata for each of some 39,500
  polls), and `raw/evidence` already held 1.26 million files on 2026-09-26.
  Extrapolated at 60,000 to 80,000 files a day, that is roughly 3 million files
  by late October, about 11 GB of raw JSON if the ingestion walkthrough's
  example poll (7.6 KB for both files) is typical. Its duration and bronze's
  disk for it were never measured (3b's pilot times the Parquet datasets), so
  time one sealed evidence day first; the spec runs the evidence last (3c spec
  Section 6).

### Lakehouse: what not to do on the live PC yet

- Never run a lakehouse command on the live dataset. Leaving out `--data-dir`
  in the main checkout is the same as passing `--data-dir data/live`: the
  default is `RQ_DATA_DIR` or `data/live`. The commands refuse a dataset
  without `demo.json`, so they stop there; do not work around that (by adding
  the marker, say). A first live run would list over a million raw files,
  compete with the collector and the daily dbt build (which already uses about
  27 GB) for memory, and has no hard memory cap. Part 3b builds that cap, a
  Windows job object with low process priorities, and `--live`
  ([next section](#lakehouse-live-runs-module-3b)), the only way to run on the
  live dataset.
- Do not add a lakehouse worker or schedule. Any supervisor child that exits
  stops the whole service, collector included, and missed polls cannot be
  recovered.
- After review and merge, the only live steps (all done on 2026-10-24) were:
  get a `uv` outside the live `.venv`; with the service quiesced, check that
  `git diff uv.lock` only adds `delta-spark`, `chispa`, `prettytable` and
  `wcwidth` and moves `pyspark` (3.5.9 to 4.2.0) and `importlib-metadata`
  (9.0.1 to 8.7.1, which `delta-spark` requires); sync with
  `--extra spark --extra azure`; restart; run `ridequeues lakehouse setup`.
  Everything after that is part 3b's rollout, each step with the owner's
  go-ahead ([next section](#lakehouse-live-runs-module-3b)).

The Dockerfile's optional `spark` target adds Java 17 and the `spark` extra;
its default command is `ridequeues lakehouse setup`. Docker is not installed on
this PC, so that image has never been built. Part 3a runs Spark natively on
Windows, and on Linux in CI.

## Lakehouse live runs (module 3b)

Built on branch `module-3b-lakehouse` (stacked on `module-3-lakehouse`) on
2026-10-23 and merged (PR #9); the live rollout started on 2026-10-24. Every
`--live` run refuses unless the module 2 follow-ups (PR #6, merged on
2026-10-23 and live since 2026-10-24) are in the checkout it runs from. Part
3b adds bronze for the five remaining raw Parquet datasets, the ride history in
silver (`ride_versions`, and `ride_key` on `wait_readings`), and what a live
run needs: isolated runs with a hard memory cap, guards, a pilot and the live
check. How and why, with exercises: walkthrough parts
[F2](lakehouse_walkthrough.md#part-f2-ride-history),
[J](lakehouse_walkthrough.md#part-j-running-beside-the-live-service) and
[K](lakehouse_walkthrough.md#part-k-the-live-check).

### Isolated runs

`bronze`, `silver`, `run`, `pilot` and `check --against-warehouse` take
`--isolated`, and `--live` implies it. The command's own process becomes the
*parent*. It takes the writer lock, prints its plan on standard error (sources,
days, and file estimates from the compaction manifest, which lag the newest
files), and runs the work in *child* processes, one at a time, each inside its
own Windows job object:

- the job caps the memory the child's whole process tree commits
  (`RQ_LAKEHOUSE_MEMORY_LIMIT`), so a run past the cap fails instead of pushing
  the service's memory into the page file;
- the child runs at CPU priority idle (`RQ_LAKEHOUSE_CPU`), I/O priority very
  low and memory priority 1, each below the service's below normal, low and 2;
- the tree ends when its job closes, so a child never outlives its parent;
- the child's JVM commits its whole heap at the start and bounds the rest, so a
  cap that is too small fails within seconds, recorded as "memory cap reached".

On Linux the child only gets a higher `nice` value; there is no cap. The
parent never starts Spark. Each child's standard output goes to the parent's
standard error, so the parent's standard output holds its run record alone,
even when a child's JVM dies at its start and prints HotSpot's banner.

The run's units (each bronze day of a busy dataset, each small dataset, each
silver table, and a check's ledger and comparisons) are written to
`lakehouse/_runs/<run_id>.journal` as it starts; each child records the units
it finishes there, and the next child does only the rest. The run record gains
an `isolation` section: the limits, the plan, each child (exit code, outcome,
units, its job's peak committed memory and its peak working set), each stop,
the seconds paused, and the page file's use at the start and the end.

| Setting | Default | Meaning |
| --- | --- | --- |
| `RQ_LAKEHOUSE_MEMORY_LIMIT` | `4500m` | The cap on a child's committed memory: the tree measured with a `2g` heap (3,558 MB) plus a margin. Raise it if `RQ_SPARK_DRIVER_MEMORY` grows. A check's DuckDB child (`--against-warehouse`, `--against-full`) first sets aside 768 MiB of the cap for the Python process, about 700 MB (mostly numpy's OpenBLAS buffers), then gives DuckDB three quarters of what is left (2,799 MiB at the default, at least 256 MiB); the last quarter is for what DuckDB allocates outside its limit |
| `RQ_LAKEHOUSE_RAM_RESERVE` | `2g` | RAM that must stay available: a child starts only while the cap plus this is available, and stops at a unit boundary once less than this is |
| `RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES` | `30` | The longest a run waits, in all, for memory or for a tested build to end; `0` stops at the first wait |
| `RQ_LAKEHOUSE_CPU` | `idle` | The child's CPU priority class; `below_normal` if the pilot shows that idle starves Spark |

### The guards

| Guard | What it does |
| --- | --- |
| Room to start | Before each child, the parent waits (30-second steps) until available RAM covers the cap plus the reserve |
| Memory pressure | At each unit boundary, a child that finds less than the reserve available exits with code 75; the parent waits for room, then starts the next child, which carries on |
| Tested dbt build | Before each child and every 5 seconds while one runs, a `dbt build` of this dataset's warehouse, or of any dataset that is not a demo (its dbt variables say `is_demo` false, as the live service's do), makes the parent end the job at once; once the build has ended, the next child redoes the unit that was cut short. So a run on the demo yields to the live service's daily build too. It reads the process list only, never the service's state files |
| Pause limit | When the waits add up to `RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES`, the run stops |
| `--max-minutes N` | No unit starts after N minutes; it needs `--isolated` or `--live` |

Each child's outcome in the run record is `succeeded`, `failed`, `memory cap
reached`, `stopped: memory pressure`, `stopped: tested dbt build`, `stopped:
max minutes` or `handed over` (a check's Spark child, which stops before the
comparisons so that DuckDB gets a fresh process). Exit codes:

| Code | Meaning |
| --- | --- |
| 0 | Every unit finished; for a check, every compared partition matched |
| 1 | An error was recorded: a unit failed, a child reached the memory cap or ended unexpectedly, or a check found differences or a ledger that is not ready |
| 2 | Another lakehouse command holds the writer lock |
| 3 | Stopped before the plan was done (`--max-minutes` or the pause limit; the record's status is `stopped`): run the same command again to go on |

### Running live (each step with the owner's go-ahead)

The live rollout order is below.
Before the first live run: PR #6 is merged and the service restarted (without
`ridequeues.atomic_files`, `--live` refuses, but it checks only the checkout it
runs from: the restart, which makes the service's publisher retry around the
check's read of `current.json`, is yours to do); parts 3a and 3b are merged and
3a's setup above is done; and at least the cap plus the reserve (6.5 GB at the
defaults) is usually available, or every run will wait and then stop. Nothing
schedules a lakehouse run, and no worker runs one.

1. **The pilot.** `ridequeues lakehouse pilot --live` times one sealed day of
   each busy dataset, the small datasets whole, and silver, in isolated
   children, into a scratch lakehouse, `<data_dir>/lakehouse-pilot/`, which it
   empties first; the live lakehouse is not touched. Its report
   (`counts.pilot` in the run record, a summary on standard error) has files,
   rows and rates per dataset, the job's peak committed and resident memory,
   the JVM's metaspace and code cache peaks against their bounds, guard stops,
   the page file, silver's time per table, and the backfill's extrapolated
   duration. Record it in `docs/validation.md`, then calibrate: raise the cap if
   the peak came near it, set `RQ_LAKEHOUSE_CPU=below_normal` if idle starved
   Spark, and watch the metaspace headroom.
2. **The backfill, in sessions.** Run `ridequeues lakehouse bronze --live
   --max-minutes 60` again for as long as it exits 3; each session carries on
   from bronze's checkpoints and seals, and exit 0 means bronze has caught up.
   To bound a session by days instead, add `--max-days N`: such a session
   lands at most N days of each busy dataset, oldest first, and then exits 0
   although later days may remain. So repeat it until the plan it prints on
   standard error lists, for each busy dataset, only the days bronze keeps open
   (today and the `RQ_LAKEHOUSE_SEAL_AFTER_DAYS` days before it, three by
   default), whose folders the collector still writes. Then `ridequeues lakehouse silver
   --live`. Prefer the hours outside the daily tested build: the guard ends a
   child when the build starts, and memory is short while it runs.
3. **The live check.** `ridequeues lakehouse check --live --against-warehouse`,
   optionally with `--parks ID ...` and `--since YYYY-MM-DD`, which narrow only
   what is compared: silver is always built from every park and day. It brings
   bronze up to date itself, after it pins the version (next section), so it
   needs no bronze run just before it, and the service can keep publishing.

`status`, plain `check`, `maintain` and `reset` have no `--live` in 3b: they
refuse the live dataset (plain `check` lists every raw day folder). A live
table that needs a reset or maintenance is a decision for the owner.

### The live check: what it leaves, and what to do

The check pins the version `current.json` names, reading the pointer once,
and keeps its file through a hard link while it runs (where the file system
refuses one, the check stops before it starts: keep `lakehouse-check/` on the
warehouse's NTFS volume). The parent pins and writes the selection itself, so
it first waits as it would before a child (room in RAM, no tested build,
`--max-minutes`), then does both at a child's CPU, I/O and memory priorities.
Then its Spark child
first runs the bronze queries `lakehouse bronze` would run now (each busy
dataset's days that are not sealed, and each small dataset; the plan lists
them), so that bronze holds every file the pinned version loaded: the collector
lands files in today's folder all the time and every build compacts what has
landed, so a bronze run made before the check would always lack the newest of
them. Those queries write bronze, as `lakehouse bronze --live` would, under the
same writer lock; finish the backfill first, or the check does the rest of it.
Everything else it writes goes to `<data_dir>/lakehouse-check/`, which it
empties first: `selection.parquet` (the raw files that version loaded, from the
compaction manifest, read in one short read-only transaction), `silver/`
(silver built from exactly those files), `reports/` (each unit's result) and,
while it runs, `pinned/` and `_spill/`. A batch whose `sha256` or file count no
longer matches the manifest refuses the check. Bronze's queries go into the
run record's `counts.bronze`, as a bronze run's do; the check's report is
`counts.check`:

| In the report | Meaning | What to do |
| --- | --- | --- |
| `ledger.missing_in_bronze` (by day) | Files the version loaded that bronze lacks, in folders bronze reads. `ledger.reopen` names the days among them that bronze had sealed: those files landed after the seal | For each day in `ledger.reopen`, `ridequeues lakehouse bronze --live --reopen <day>`, then check again. A missing file in a day bronze has not sealed means one of the check's own bronze queries failed (the record's errors say why): check again |
| `ledger.never_readable` | Files no bronze source reads: outside a `dt=<date>` folder, an undated `dt=`, hidden names | Stop and ask the owner whether bronze should gain a source for them |
| `ledger.newer_than_warehouse` | Files in bronze the version did not load yet | Nothing: silver from the selection leaves them out |
| `ledger.row_count_mismatches` | Files bronze holds with other rows than the warehouse loaded | Stop: bronze's table needs a repair, which has no live command yet |
| `tables.<table>.differences` | Partitions (a UTC day, or a park for `parks`) whose row counts or hash sums differ, with up to five sample rows only in silver and only in dbt | Read the samples: a silver bug, a dbt change since 3b, or drift (next row) |
| `drift` and `explained` on `wait_readings` | dbt incremental drift: readings whose stored `ride_key` the published `dim_ride` no longer gives | Confirm with an owner-run full dbt rebuild of a copy of the pinned version (`dbt run --full-refresh`, no publish), never of the live warehouse |

Silver is built, and compared, only when the ledger is `ready` (no files
missing, never readable, or with other rows). Exit codes are those above: 0
when every partition matches, 1 for differences or a ledger that is not ready.

### Lakehouse live runs: what not to do

- Never run a lakehouse command on the live dataset without `--live`, and never
  give it a `demo.json` to get past the refusal.
- Do not add a lakehouse worker or schedule: a supervisor child that exits
  stops the whole service.
- Do not delete `lakehouse-check/` or `lakehouse-pilot/` while a check or a
  pilot runs; the next run empties them anyway.
- Do not raise the cap above what the pilot measured plus a margin, or the
  reserve below what the collector needs: both protect the service.
- Do not raise the cap for a comparison child that ends "memory cap reached":
  DuckDB's share of the cap is a budget (walkthrough K8), and a child that
  reaches the cap is a problem to report.

## Lakehouse fresh silver (module 3c-A)

Built on branch `module-3c-fresh-silver` (stacked on `module-3b-lakehouse`) on
2026-10-23 and merged (PR #12). The first live silver build (2026-10-24)
already wrote silver in its layout, with its state and release file; its
hourly refreshes are **not rolled out** (they follow 3b's live check). Part
3c-A keeps silver current without rebuilding it: `lakehouse refresh`
recomputes only the silver rows that bronze's new rows can change, and ends
with exactly the tables a full refresh would build. How and why, with
exercises: walkthrough
[part F3](lakehouse_walkthrough.md#part-f3-incremental-silver).

### Refresh, and the check against a full refresh

```bash
uv run ridequeues --data-dir data/demo lakehouse refresh                # bronze, then silver brought up to date
uv run ridequeues --data-dir data/demo lakehouse refresh --full         # bronze, then a full refresh, as `run`
uv run ridequeues --data-dir data/demo lakehouse check --against-full   # silver against a scratch full refresh
```

| Command | Does | Writes |
| --- | --- | --- |
| `lakehouse refresh [--full]` | Bronze for every dataset (as `run`), then silver: an incremental refresh, nothing when bronze has no commit since the last refresh, or a full refresh when silver's state cannot be trusted (next section) or with `--full` | bronze, silver, `_state/`, `silver/_release.json` |
| `lakehouse check --against-full [--parks ID ...] [--since D]` | A scratch full refresh of bronze at the versions silver's state records, compared with each silver table partition by partition (every column, exactly); `--parks` and `--since` narrow only what is compared | `<data_dir>/lakehouse-full/` |

Both take the writer lock and `--isolated`, `--live` and `--max-minutes N`, and
run isolated as 3b's commands do; their exit codes are 3b's (0 done, 1 an error
or a difference, 2 the lock is held, 3 stopped before the plan was done: run it
again). An isolated refresh's units are bronze's queries, then the refresh's
`plan` and its steps (`parks`, `poll_log`, `wait_polls`, `complete_polls`,
`ride_versions`, `wait_readings`, `optimize`, `release`); a guard can stop it
between any two. The stored plan records which of its own steps have finished,
and whoever takes it up skips exactly those. A refresh that finds a plan an
earlier run left finishes it first, within its `plan` unit (the guards still
look between that plan's steps), then plans the bronze it has just landed, so
silver does not wait a run for it. `check --against-full` refuses while a
refresh is unfinished (run `refresh` first). Its isolated form builds the
scratch tables in a Spark child, then compares them in a DuckDB child.

`refresh` records in its run record's `counts.refresh`: `decisions`, one per
decision (each child decides once, and again after finishing an earlier run's
plan): `mode` is `incremental`, `full` or `none`, with the `reason` for a full
one, `resumed` when it took up a stored plan, and the plan's run id, number of
dirty polls, time-zone parks and `done`, the steps it had already finished;
`steps`, each step's mode, rows written, deleted and copied, files added and
removed, and seconds; `compacted` and `uncompacted`, the days compaction did
and left; `earlier`, the same for an earlier run's plan it finished first (with
that plan's run id); and `released: true` once it published a release. A full
refresh's tables go into `counts.silver`, as `silver` records them. `check
--against-full` puts its report in `counts.check` and a summary on standard
error.

### What forces a full refresh

The refresh decides by itself and records why in
`counts.refresh.decisions[].reason`; none of these needs any action, but each
costs one full refresh:

| Reason | Cause |
| --- | --- |
| `no silver state (...)` | The first refresh after 3c-A is merged (it also rewrites silver in its new day folders), after a `lakehouse reset` of any table, bronze or silver, or after an isolated full refresh whose later child ran under another fingerprint than an earlier one (the code was edited during the run): that child removes the state and fails rather than vouch for a mix |
| `the fingerprint changed (...)` | `silver.py`, `rules.py`, `refresh.py` or `silver_state.py` edited (any edit, comments included: each costs one full refresh), a raw contract changed, Java's time-zone database or the Spark or Delta version upgraded, or `RQ_STALE_AFTER_MINUTES` or dbt's `max_wait_minutes` changed. The parenthesis names what changed |
| `silver <table> is missing` or `is at version N, not the recorded M` | A silver table was removed or written outside the lakehouse commands, or a full refresh stopped part way (it records its state only after its sixth table) |
| `bronze <table> is not the table silver read (...)` | A bronze table was reset and created again, or created since (the park registry's first file) |
| `bronze <table> has a commit silver has not read from ...` | No refresh for over 6 days: `VACUUM` may by now delete files that commit added |

### Cadence and budget

- **Target** (decision C1): a refresh every hour, under 10 minutes on the live
  PC at the 95th percentile. The live ride board keeps a fast path that does not
  wait for silver (module 4); scheduling is module 5's.
- **Fixed cost per refresh**, measured on the 28-day demo: about a minute for
  one new poll (63 seconds on 2026-10-23: the JVM's start, bronze's look at the
  open days, about 10 seconds to check the state and store the plan, and about a
  second for each Delta commit on Windows).
- **Costs that grow with history**: `ride_versions` is rebuilt every run (the
  review's estimate for the live history is 1.2 to 1.5 minutes at `local[2]`,
  growing by about 4 seconds a day), `complete_polls` is written whole, and the
  `wait_readings` step scans the old table once. The pilot (`lakehouse pilot
  --live`) times one full `ride_versions` build and a refresh after 5 and after
  60 minutes of synthetic polls: `counts.pilot.refresh`.
- **Costs that grow with the change**: each merge rewrites only the day folders
  its rows are in, but a time-zone correction makes every poll of its park
  dirty, and every day's file holds every park, so it rewrites nearly every
  file: about a full refresh's I/O.
- **Compaction**: each refresh compacts, within 120 seconds, first the days an
  earlier refresh's budget left, then the days it added files to. The days it
  leaves are listed as `uncompacted` in its run record and kept in the state
  (`_state/silver.json`'s `uncompacted`), so the next refresh compacts them
  first, whether or not it writes to them. `maintain` vacuums silver as well as
  bronze (7-day retention) but does not compact silver; neither forces a full
  refresh.
- **Refresh at least every 6 days**, or the next refresh is a full one. Run
  `check --against-full` weekly (module 5 can schedule it) and after any
  refresh that surprised you.

### Files, and readers

```text
data/<dataset>/lakehouse/
  silver/poll_log/, wait_polls/  one folder per UTC day of observed_at (observed_date_utc=<day>/)
  silver/wait_readings/          one folder per UTC day of the first receipt (first_receipt_date_utc=<day>/)
  silver/_release.json           the six table versions readers pin; written last, in one step
  _state/silver.json             what silver last read from bronze and wrote, with the fingerprint
                                 and the days compaction left for the next refresh
  _state/silver_plan.json        the plan of a refresh that has not finished, with its finished steps
  _ckpt/s/<table>/<run_id>/      a refresh's stream on a bronze table; removed after it
data/<dataset>/lakehouse-full/   check --against-full's scratch tables and reports; the next check empties it
```

**Readers pin the release.** A refresh commits its six tables one after another,
so a reader of each table's latest version can mix two refreshes. Module 4 reads
each table at the version `silver/_release.json` names; in DuckDB,
`delta_scan('<lakehouse>/silver/wait_readings', version => N)`.

Every silver commit a refresh (or `silver`, or `run`) makes records the
fingerprint it ran under in Delta's `userMetadata`, which `DESCRIBE HISTORY`
shows: `{"fingerprint": "<sha-256>"}`.

Do not edit `_state/silver.json` or the plan. Deleting either is safe but costs
work: without the state the next refresh is a full one, and without a stopped
run's plan the state decides, which after a stop means a full refresh too.

### Rolling out (each step with the owner's go-ahead)

Rollout sequence:
after 3b's backfill and a passing live check, run
`ridequeues lakehouse refresh --live` by hand every hour for a day, recording
each run's times in `docs/validation.md`, and then
`ridequeues lakehouse check --live --against-full`. The pilot need not run
again: it ran on the merged code on 2026-10-24, 3c-A's timed refreshes
included. The first live silver build recorded silver's state, so the first
refresh is incremental unless a reason in
[What forces a full refresh](#what-forces-a-full-refresh) applies. One applies
with time alone: since the live check of 2026-10-24 (about 16:00 UTC), bronze
has commits silver has not read, so a first refresh from about 2026-10-30
16:00 UTC is a full one. Nothing schedules a refresh, and no worker runs one.

## Snowflake boundary

The Snowflake profile assumes typed `RAW.parks`, `RAW.wait_times`, and
`RAW.collection_log` tables matching local raw columns. Install `--extra snowflake`,
provide credentials through environment variables, and run dbt directly with
`--target snowflake --profiles-dir dbt --project-dir dbt`. Uploading Parquet and
configuring cloud permissions are separate work. The dashboard still queries
DuckDB unless its data adapter is explicitly changed.

## Scaling limits

Raw files are retained unchanged. A SQLite file manifest and lossless compacted
Parquet avoid repeatedly opening thousands of tiny files; the warehouse appends
new rows into a cached raw layer and recomputes affected source keys. Late rows,
repeated old timestamps, conflict flags, incomplete polls, and metadata changes
are covered by incremental/full equivalence tests. SQL/configuration changes
invalidate the cache; a full rebuild remains available through a fresh warehouse.
`ridequeues compact` can build the derived compaction layer independently.

The observed warm live publication fell from 166 seconds before the change to
27.6 seconds at the measured history size. This is a local benchmark, not a fixed
SLA. Larger cold rebuilds, hourly marts, backups, and accumulated evidence still
consume CPU, disk, and time. Original tiny files remain retained; compaction does
not promise bounded total disk usage. Reports, build leftovers, and restart log
copies use the manual [retention cleanup](#retention-cleanup); nothing is deleted
on a schedule, with one exception: the next build removes the unpublished files of
the most recent build that was interrupted
([interrupted builds](#warehouse-rebuilding-and-quality)). Older leftovers stay
for the manual cleanup.

Shared pacing and locks cover one local dataset directory, not distributed
hosts. Keep one writer host/volume. Historical crowd scores can change as the
comparison distribution changes. Forecasts withhold estimates without sufficient
support. Gaps are unknown observation periods, not proof of continuous closure.
