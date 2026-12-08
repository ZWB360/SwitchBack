# Repository hygiene: a walkthrough

This explains learning module 2: making CI prove what it claims, making tests
work from any checkout, and understanding leftover files before anything is
cleaned up.

It has four parts: one per build stage, and one for the follow-ups the rollout
found:

- **Part A: CI and test hygiene** (below).
- **Part B: Retention cleanup and logging** (after part A).
- **Part C: Dashboard structure** (after part B).
- **Part D: Rollout follow-ups** (after part C): status files that tolerate
  readers, builds that clean up after an interrupted build, and a build pause
  for cleanup and restarts.

Read a part top to bottom once, then do its exercises.

**Status (2026-10-03):** parts A, B and C were merged in
PR #1 (`333a0ac`) and rolled
out on 2026-09-30. The live service runs the new logging and the split
dashboard. The first live cleanup is complete: eight leftover build files,
2,340 old reports and eight log copies, about 47.2 GB. The reports had to be
removed with the service stopped, because cleanup only gets a few seconds
between back-to-back builds. The
[validation record](validation.md#module-2-repository-hygiene) has the evidence,
including a 37-minute outage caused while timing that cleanup.

**Status of part D (2026-10-22):** built on 2026-10-22 on branch
`module-2-followups` and awaiting review. It is not rolled out: the live
service still runs parts A to C.

**Update, 2026-10-24:** part D was merged as PR #6 on 2026-10-23 and rolled
out on 2026-10-24, so the live service runs it
([validation record](validation.md#rollout-newly-verified-2026-10-24)).

---

## Part A: CI and test hygiene

### A1. The four CI jobs and what each proves

[ci.yml](../.github/workflows/ci.yml) runs four independent jobs once per
change: on each update of a pull request and on each push to `main` (a newer
push to the same pull request cancels the older run; until 2026-10-24 every
push ran too, so each pull request update ran everything twice). Each installs the locked dependencies with
`uv sync --frozen` (fail if `uv.lock` is out of date) and runs on
`ubuntu-24.04`, pinned so that a new Ubuntu release cannot change the machine
underneath the tests without a commit.

| Job | Installs | Proves | `RQ_REQUIRE` |
| --- | --- | --- | --- |
| `test` | Base dependencies only | Lint, formatting, types, the application tests with coverage, the dashboard against a freshly built demo, and the dbt tests | `demo` |
| `spark` | `--extra spark` and Temurin Java 17 | The lakehouse's Spark tests on Linux, including its comparisons with dbt (the Parquet export they replaced was removed in module 3a) | `spark` |
| `azure` | `--extra azure` and an Azurite container | The backup code against Microsoft's local storage emulator | `azure,azurite` |
| `terraform` | Terraform | `fmt`, `init` without a backend, and `validate` for `infra/azure` | none |

Module 3 added a fifth job in its own workflow,
[spark-windows.yml](../.github/workflows/spark-windows.yml): the Spark tests on
`windows-2025`, the settings the live PC runs. Windows minutes cost twice as
much and the job takes 50 to 75 minutes, so it runs only when the lakehouse
code, its tests, the modules it shares with the collector, or the dependencies
change, and by hand (`gh workflow run spark-windows.yml`).

**Extras.** [pyproject.toml](../pyproject.toml) declares optional dependency
groups: `spark` (PySpark) and `azure` (the Azure SDK). The `test` job installs
neither, so its Spark and Azure tests skip there; that is expected, because the
`spark` and `azure` jobs run them. On this machine, remember that
`uv sync --frozen` is an *exact* sync: it removes any extra you did not name.
The worktree was set up with `uv sync --frozen --extra spark --extra azure`.

**Why `RQ_REQUIRE`.** Before this module a job could go green without testing
its feature. If Azurite was slow to start, or `data/demo` was missing, the
relevant tests skipped and pytest still exited 0. A skip is right on a laptop
without Java, and wrong in the one job whose purpose is Spark.

[tests/support.py](../tests/support.py) resolves this with one environment
variable:

- `required(feature)` reads `RQ_REQUIRE` as a comma list.
- `skip_unless_required(feature, reason)` skips normally, but calls
  `pytest.fail` when the feature was declared required.
- `import_or_skip(module, feature)` uses `pytest.importorskip` normally, but a
  plain import (so a real `ModuleNotFoundError`) when required.

Only CI sets the variable, so local runs keep their skips. Legitimate platform
skips are untouched: the Windows service tests still skip on Linux because they
use `skipif(os.name != "nt")`, not these helpers.

The workflow adds two more guards: the `spark` job prints `java -version` and
imports `pyspark` before testing, and the `azure` job waits up to 60 seconds
for Azurite's port before running pytest. Both fail loudly instead of
producing skipped tests.

### A2. Session time zone versus file encoding

> **Since module 3a** (branch `module-3-lakehouse`): the Spark export was
> removed (lakehouse spec Section 8). `spark_etl.py` and `tests/test_spark.py`,
> named in this part, in A6's `spark` row and in exercise A7 a, exist only
> before commit `84d285d`; the links below open them on `main` at `e4483a9`.
> Read them with `git show 84d285d^:src/ridequeues/spark_etl.py` (or
> `tests/test_spark.py`). Rerunning those exercises needs a checkout of
> `84d285d^` with its own environment (PySpark 3.5.9). The lakehouse keeps the
> `TIMESTAMP_MICROS` setting in `ridequeues.lakehouse.spark`, and its Windows
> notes are in the [lakehouse walkthrough](lakehouse_walkthrough.md).

The Spark export in `src/ridequeues/spark_etl.py` (commit `e4483a9`)
(`export_silver`) already set `spark.sql.session.timeZone=UTC`. That setting
controls *interpretation*: how Spark turns a timestamp into a date
(`observed_date_utc`), formats it as text, or converts it for Python. It does
not decide what goes into the file.

The file encoding is decided by `spark.sql.parquet.outputTimestampType`. Spark
3.5 defaults to **INT96**, a legacy 12-byte format (day number plus nanoseconds
of the day) that carries no marker saying "this is a UTC instant". Other
readers therefore recover a plain wall-clock value:

- pyarrow reads it as `timestamp[ns]` with no time zone.
- DuckDB reads it as a `TIMESTAMP` without a zone, so Python gets a datetime
  whose `tzinfo` is `None`.

**TIMESTAMP_MICROS** stores a 64-bit integer of microseconds since the epoch
with the Parquet logical type `Timestamp(isAdjustedToUTC=true, MICROS)`.
pyarrow reads that as `timestamp[us, tz=UTC]` and DuckDB as a timestamp with
time zone. Microseconds matter too: `TIMESTAMP_MILLIS` would silently drop the
`.123456` in a reading. Commit 553abb3 adds one line to the session builder
(shown here without its shuffle and UI settings):

```python
spark = (
    SparkSession.builder.master(master)
    .appName("RideQueues silver ETL")
    .config("spark.sql.session.timeZone", "UTC")  # interpretation
    .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")  # encoding
    .getOrCreate()
)
```

**Two writers.** `export_silver` picks its writer by platform:
`writer = "arrow-stream" if os.name == "nt" else "spark"`. Spark's own Parquet
writer needs Hadoop's native Windows binaries, which this project does not
ship, so on Windows `_write_arrow` streams the computed rows out of Spark and
writes them with pyarrow using an explicit `pa.timestamp("us", tz="UTC")`
schema. It formats timestamps as ISO text with an offset inside Spark first,
because Spark's Python conversion would otherwise apply the driver's local
zone. The Arrow path was already correct; the config fix only changes the
Linux writer. Because each platform exercises a different writer, success on
one says nothing about the other.

**The evidence.** The new test `test_spark_export_writes_utc_microsecond_instants`
in `tests/test_spark.py` (commit `e4483a9`) writes two raw rows (one with a null
`source_updated_at`, one at 23:59:59.999999), exports them, and checks every
output file's schema and DuckDB's reading of the values.

| Where | Result | Verified |
| --- | --- | --- |
| Linux CI, before the fix (`run 36605215385`) | `spark` failed: `observed_at_utc` was `TimestampType(timestamp[ns])` (INT96), and the existing roundtrip test got `tzinfo` `None`. `test`, `azure` and `terraform` passed | Yes |
| Windows, portable Temurin 17 in `.tools/` | The new test passes on the Arrow path; the file holds `INT64` `TIMESTAMP_MICROS` with `isAdjustedToUTC=true` | Yes |
| Linux CI, after the fix (`run 36630379005`) | All four jobs passed, including `spark` | Yes |

One local caveat: `test_spark_dedup_scrubbing_and_flags` fails on this Windows
machine with `java.net.SocketException: Connection reset` during a shuffle. It
failed the same way before this module, it does not touch the export, and it
passed on Linux in the run above. The Linux `spark` job is the authoritative
check for it.

### A3. Worktrees, hard links, copies, and `link_or_copy`

A **git worktree** is a second working directory attached to the same
repository, with a different branch checked out. This module is built in
`.worktrees/module-2-hygiene` while the live service keeps running from the
main checkout. Ignored files are not shared, so each worktree needs its own
`.venv`, `.tools` and `data/demo`. The [README](../README.md) section
"Worktree setup and test output" lists the setup commands.

A **hard link** is a second name for the same file: no bytes are copied, and
the file's link count (`st_nlink`) goes from 1 to 2. Both names must be on the
same volume. A **copy** is a new file with its own bytes and a link count of 1.

The dashboard fixture used `os.link` to put the demo database into pytest's
temporary directory. This worktree is on `D:`, but Windows' temporary
directory is on `C:`, so the link failed and two dashboard workflow tests
errored in the baseline. Windows reports that failure as
`ERROR_NOT_SAME_DEVICE`, which Python maps to `errno.EXDEV`.

`link_or_copy` in [tests/support.py](../tests/support.py) keeps the fast path
and adds one narrow fallback: it copies with `shutil.copy2` **only** when the
error is `EXDEV`. A missing source (`FileNotFoundError`) or a denied link
(`PermissionError`) is re-raised, because those are real problems a silent
copy would hide. [test_support.py](../tests/test_support.py) covers all three
cases, simulating the cross-drive error with `monkeypatch` so it runs on any
machine.

### A4. Fixture isolation and skipped tests

Two fixtures in [test_dashboard.py](../tests/test_dashboard.py) do the work:

- `demo_publication` finds the published database under the worktree's
  `data/demo`. If there is none, it calls `skip_unless_required("demo", ...)`,
  so it skips locally and fails the CI `test` job, which builds the demo first.
- `isolated_product_app` builds a throwaway dataset under `tmp_path/demo`: the
  linked or copied database in `warehouse/versions/`, plus a `current.json`
  pointer. It points `RQ_DATA_DIR` there, so the app's preference writes land in
  `tmp_path/demo/state/preferences.json` and never in `data/demo`.

The fixture now `yield`s instead of `return`ing, so it can check afterwards
that the source database's size and modification time are unchanged and that
the preference store is inside `tmp_path`. That check matters most on the
hard-link path, where a write through the link would change the shared demo.

**Seeing skips.** A skip is quiet by default. `pytest -rs` prints one line per
skipped test with its reason, which is how you tell "no Azurite" from "no demo
built". `-r` is a single option, so `-rs` on the command line replaces the
project's `addopts = "-ra"`: the summary then lists skips only, and failures
still print their full tracebacks above it.

### A5. Generated artifacts and the clutter inventory

Tests and manual checks leave files behind: `.test-tmp/`, `data/test-*`
datasets, screenshots, logs. [.gitignore](../.gitignore) keeps them out of
version control, but ignoring a file does not delete it or free disk space.

The new convention: temporary test data comes from pytest's `tmp_path` and
`tmp_path_factory` (pytest keeps the last three runs and removes older ones),
and the reusable demo lives in each worktree's `data/demo`. No more manually
named `data/test-*` directories and no `--basetemp` needed.

Before anything existing is removed, a dated,
read-only inventory of the main checkout's `.test-tmp/` and ten scratch
datasets: 117 targets, of which 38 were readable (about 2.14 GiB) and 79 raised
`PermissionError`. The most useful finding is about access, not size: which
directories can be read depends on the Windows identity running the scan. An
earlier session read all ten `data/` datasets and was denied three `.test-tmp`
entries; this one was denied eight of those datasets and could read exactly
those three entries. So "the unreadable directories" is not a fixed list, and a
cleanup tool can only fingerprint what its own account can read.

The inventory also records that an old timestamp, or no match in a code
search, does not prove a directory is unused. It authorizes no deletion;
part B builds the preview-and-approve tool for that.

### A6. Reproducing a CI failure locally

Start from the failing job's log (`gh run view <run-id> --log-failed`), then
run the same step locally from the worktree, in Git Bash. The plan's standard
commands:

```bash
PY=.venv/Scripts/python.exe
```

| Check | Command |
| --- | --- |
| Lint | `$PY -m ruff check .` |
| Format | `$PY -m ruff format --check .` |
| Types | `$PY -m mypy` |
| Tests | `$PY -m pytest -rs` |
| dbt | `$PY -m ridequeues.cli --data-dir data/demo test` |

Use `$PY -m ...` rather than `uv run`, which would re-sync the environment. To
behave like a specific job, set its `RQ_REQUIRE` and run its test command:

| Job | Local equivalent |
| --- | --- |
| `test` | `$PY -m ridequeues.cli demo --days 28`, then `RQ_REQUIRE=demo $PY -m pytest -rs` |
| `spark` | Java 17 on `PATH` (see exercise a), then `RQ_REQUIRE=spark $PY -m pytest tests/test_spark.py -m spark -v -rs` |
| `azure` | In another terminal, `azurite --silent --location $env:TEMP\azurite` (PowerShell; installed per [Azure setup](azure_setup.md)), then `RQ_REQUIRE=azure,azurite $PY -m pytest -m azure -v -rs` |
| `terraform` | `terraform fmt -check -recursive infra`, then `terraform -chdir=infra/azure init -backend=false -input=false` and `terraform -chdir=infra/azure validate` |

Local is not identical to CI. Windows runs the Arrow writer rather than
Spark's, Spark 3.5 needs Java 17 (this machine's default Java is 25), and
there is the shuffle "Connection reset" noted in A2. When a failure only
appears on Linux, CI is the reproduction.

### A7. Exercises

All of these run in the worktree and write only to pytest's temporary
directory. None of them need `RQ_REQUIRE`.

**a) Read a timestamp's encoding.**

Spark needs Java 17. The plan downloaded a portable Temurin 17 into the
ignored `.tools/`. In PowerShell, from the worktree:

```powershell
$env:JAVA_HOME = (Get-ChildItem .tools -Directory -Filter 'jdk-17*').FullName
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
java -version
.venv\Scripts\python.exe -m pytest tests/test_spark.py -k utc_microsecond -v -rs
```

The test's output stays in pytest's temporary directory. Save this as
`show_timestamps.py` outside the repository (not `inspect.py`: that name
shadows a standard-library module and breaks pyarrow's import), then run it
with `.venv\Scripts\python.exe <path>\show_timestamps.py`:

```python
import getpass
import tempfile
from pathlib import Path

import pyarrow.parquet as pq

root = Path(tempfile.gettempdir()) / f"pytest-of-{getpass.getuser()}" / "pytest-current"
path = next(root.resolve().glob("test_spark_export_writes_utc*/silver/**/*.parquet"))
print(path)
schema = pq.read_schema(path)
for name in ("observed_at_utc", "source_updated_at", "last_observed_at", "source_identity_at"):
    print(name, schema.field(name).type)
print(pq.ParquetFile(path).schema.column(schema.get_field_index("observed_at_utc")))
```

Identify the unit and zone in the Arrow type (`timestamp[us, tz=UTC]`), then
the physical type and `isAdjustedToUTC` in the Parquet column. Open
`_ridequeues_manifest.json` in the `silver` folder and confirm
`"writer": "arrow-stream"`. Question: why can't this machine show you the INT96
problem, even if you deleted the `outputTimestampType` line?

Run the script straight after the test: `pytest-current` always points at the
latest pytest run. No Java 17? You can still inspect the raw files, which the
collector writes with pyarrow (not Spark), from Git Bash with `PY` set as in A6:

```bash
$PY -c "import pyarrow.parquet as pq; s = pq.read_schema('data/demo/raw/wait_times/_schema.parquet'); print(s.field('observed_at').type)"
```

This shows the encoding the export must match, not the export itself.

**b) Trace a CI failure to its test line.**

```bash
gh run view 36605215385 --log-failed | grep -E "FAILED|AssertionError|tests/test_spark.py:"
```

Find the two failed tests, the assertion message naming
`TimestampType(timestamp[ns])`, and the `tests/test_spark.py:<line>` entries.
Open those lines at commit 44cc016
(`git show 44cc016:tests/test_spark.py`). Which assertion checks the unit, and
which one would have caught a missing zone even if the unit were right? Why did
`test_spark_export_roundtrip`, a test older than this module, also fail?

**c) Follow the dashboard workflows' files.**

```bash
$PY -m pytest tests/test_dashboard.py -k "profile_favorites or personal_plan" -v -rs
```

Both should pass (under half a minute). Then save and run
this as another script outside the repository:

```python
import getpass
import tempfile
from pathlib import Path

root = Path(tempfile.gettempdir()) / f"pytest-of-{getpass.getuser()}" / "pytest-current"
for test_dir in sorted(root.resolve().glob("test_p*[0-9]")):
    demo = test_dir / "demo"
    paths = [*demo.glob("warehouse/versions/*.duckdb"), demo / "state" / "preferences.json"]
    for path in paths:
        print(path, "links:", path.stat().st_nlink)
```

Each database prints `links: 1`. Explain why: which drive is the worktree on,
which is the temporary directory on, and which branch of `link_or_copy` ran?
Then run `$PY -m pytest tests/test_support.py -k hard_link -v` to see the
same-drive path produce a link count of 2. Finally, find the two assertions
after `yield` in `isolated_product_app` and say what each would catch.

---

## Part B: Retention cleanup and logging

Stage B adds two things. Manual, preview-first cleanup: three commands,
`cleanup-preview`, `cleanup-apply` and `cleanup-hold`, built from
[src/ridequeues/cleanup/](../src/ridequeues/cleanup/). And quieter service
logs: [logging_setup.py](../src/ridequeues/logging_setup.py) plus one change in
[collector.py](../src/ridequeues/ingestion/collector.py). How to run them is in
[operations](operations.md#retention-cleanup); this part explains why they
work the way they do.

### B1. Where the disk space goes

A read-only scan of the main checkout on 2026-09-28 measured this. It is a
**historical** snapshot of logical file sizes (not physical allocation, and not
what cleanup will free). Nested rows overlap their parents.

| Area (2026-09-28, historical) | Logical GB |
| --- | ---: |
| `data/live` total | 94.41 |
| `warehouse/versions`: six databases | 42.73 |
| `warehouse/builds`: seven files | 24.73 |
| canonical `warehouse/parks.duckdb` | 7.39 |
| `warehouse/reports`: 3,180 version directories | 6.70 |
| `raw`: 3,076,494 files | 11.01 |
| `compacted` | 1.29 |
| `data/backups` | 7.24 |
| `.test-tmp` (partly readable) | 5.46 |
| ten scratch or restore datasets | 1.01 |
| `artifacts` | 0.41 |

Most of it is not a cleanup candidate. The six published versions, the
canonical copy, raw and compacted data are kept on purpose (publication
retention keeps six versions; raw evidence never changes). What had
accumulated without a rule was: six older build files (17.34 GB; the seventh
was an active build), reports (about 3.1 GB of them older than 14 days), twelve
`.before-*` restart log copies (371 MB), and scratch datasets. Those are the
candidate rules below.

The logs had their own measurement. The active `service.stderr.log` grew by
31.2 MB in about 1.3 days, roughly 24 MB a day (2026-09-28, historical):

| Share of bytes | Source | Also recorded elsewhere? |
| ---: | --- | --- |
| 74.3% | Per-park JSON result at INFO | Yes: `raw/collection_log`, written just before |
| 24.3% | httpx `HTTP Request: GET … 200` at INFO | Yes: status and duration are in the same record |
| 1.4% | Cycle summaries, dbt progress, tracebacks | No: the useful part |

### B2. Preview versus apply

Cleanup is two commands with a person in between.

**`cleanup-preview`** deletes nothing and takes no lock. It scans, then writes
`manifest.json` and a readable `summary.md` to
`<data_dir>/cleanup/<time>Z-<id>/` and prints the manifest's **digest**: the
SHA-256 of the manifest file's bytes. The short random `<id>` keeps two
previews in the same second apart. Like the dashboard, it reads
`current.json` and the build status without the lock; if a write lands
mid-read, that file is unreadable and build targets are withheld, with a note in
the summary.

The rules, in [rules.py](../src/ridequeues/cleanup/rules.py), each select from
one parent directory:

| Rule | Selects | Parent |
| --- | --- | --- |
| `build-leftover` | `<version>.duckdb` and its `.wal`, as one target | `warehouse/builds/` |
| `report` | a version directory whose name time and newest file are both older than 14 days | `warehouse/reports/` |
| `interrupted-temp` | `.<version>.canonical.tmp` or `.<version>.pointer.tmp` | `warehouse/` |
| `log-copy` | `*.log.before-<stamp>` whose stamp and modification time are older than 14 days | `artifacts/` |
| `nominated` | a whole directory you name with `--path` | `data/` or `.test-tmp/` |

Never listed: the version in `current.json`, every version in `versions/` (and
so its report), the active build from `state/warehouse_status.json`, and
versions in `warehouse/retention-holds.json`. The preview never infers what
happened to a report: its observation is either "`run_results.json` reports
failures" or "unknown".

**`cleanup-apply --manifest … --confirm <digest>`** is the deletion step. The
digest is the approval: editing one byte of the manifest changes it, so what
runs is exactly what was reviewed. Apply refuses a digest mismatch, a manifest
older than 24 hours (or with a future or zone-less `created_at`), another data
directory, another checkout (`--repo-root` must match), and a manifest that
already has a `result.json`.

**Why approval goes stale.** Checking something and then acting on it later is
a *time-of-check to time-of-use* (TOCTOU) race: the world can change in
between, and here "between" is however long the review takes. The 2026-09-28
inventory saw it happen: a build file that looked abandoned was an active build,
and it published shortly afterwards. So the approval names an exact list, and
apply checks every entry again at deletion time. Anything new, changed,
protected, linked or unreadable is skipped with a reason, never adjusted to
fit.

Apply records everything in `result.json` beside the manifest. It creates that
file with exclusive creation *before* deleting anything, so two applies of one
manifest cannot both run, and rewrites it after each batch. Each target ends
as `deleted`, `skipped`, `partial` (stopped after removing some entries) or
`failed` (nothing removed); the run ends as `complete`, `stopped` (a busy lock
or unreadable protections) or `interrupted` (an error or Ctrl-C, with the
error). The command exits 1 when anything is partial or failed.

### B3. Fingerprints, tree digests, containment, and links

Every target member is recorded with a fingerprint
([fingerprint.py](../src/ridequeues/cleanup/fingerprint.py)):

| Field | Meaning |
| --- | --- |
| `kind` | `file` or `directory` |
| `identity` | `st_dev:st_ino`: on Windows the volume serial and file ID. A directory deleted and recreated under the same name gets a new identity |
| `size`, `files` | Total bytes and file count of the tree |
| `newest_mtime_ns` | Newest modification time in the tree |
| `tree_digest` | SHA-256 over one line per entry, sorted by path: `d\0<path>` for a directory, `f\0<path>\0<size>\0<mtime_ns>` for a file |

The tree digest describes metadata, not content. That keeps previewing
thousands of report directories cheap, and it catches any added, removed,
renamed, resized or re-timed file. It would not catch a rewrite that keeps the
same size and modification time; for write-once reports that is an accepted
limit.

**Containment.** `contained(path, root)` requires the path to be strictly below
its root and checks every component on the way down with `lstat`, so no step
may be a link. **Links are refused everywhere**, including inside a tree. On
Windows that means reparse points too: a junction is not a symlink (`S_ISLNK`
is false), so `is_link` also checks `FILE_ATTRIBUTE_REPARSE_POINT`. The
danger is concrete: a junction inside an old report that points at
`data/live` would make a recursive delete remove live data, and the
fingerprint would be describing someone else's files. Entries the account
cannot read raise `UnsafeEntry` and are skipped as inaccessible; as part A
found, which ones those are depends on who runs the command.

**Deleting only what was verified.** `fingerprint_entries` returns the exact
entries it hashed. Apply deletes those files, then those directories deepest
first, then the root, rechecking each for links. It never lists the directory
again, so a file created after verification survives, the final `rmdir`
fails, and the target is recorded as `partial`.

### B4. Writer-lock etiquette and the 30-second build wait

A build holds `warehouse/writer.lock` for its whole run, and waits at most 30
seconds to get it (`FileLock(..., timeout=30)` in
[warehouse.py](../src/ridequeues/warehouse.py)), polling every 50 ms. After
that the build fails. Cleanup of warehouse targets therefore follows four
rules ([apply.py](../src/ridequeues/cleanup/apply.py)):

1. **Never wait.** It tries the lock with `timeout=0`. If a build has it,
   cleanup stops and records the remaining targets as skipped.
2. **Hold it briefly.** It releases the lock once a batch has run for five
   seconds (checked after each target, so one very large target can run
   longer).
3. **Step aside.** After releasing, it pauses one second before trying again,
   so a waiting build gets the lock (B7 explains why this pause exists).
4. **Reread protections under the lock**, every time it takes it, so a version
   that became current or active since the preview is skipped.

```text
cleanup   [batch <= 5 s]  release, pause 1 s, try again without waiting -> busy -> stop
build           waiting, polling every 50 ms --------> takes the lock during the pause
```

Log copies and nominated datasets are outside the warehouse and need no lock.

### B5. Why modification time cannot prove disuse

A tempting rule is "not modified for two weeks means unused". It fails here
for a specific reason. An incremental build starts by copying the published
database into `builds/<new version>.duckdb` with `shutil.copy2`, and `copy2`
copies metadata as well as bytes, including the modification time. So a build
that started a minute ago has a file that claims to be as old as its
predecessor, until DuckDB first writes to it. Restores, copy tools and
`touch -d` (which the exercise uses on purpose) move times around too.

So each rule combines evidence that fails differently:

- **Build leftovers** use no age at all. They are protected by version: current,
  retained, active (from the build status) or held. If the build status cannot
  be read, build targets are not listed, and apply skips them as "activity
  unknown".
- **Reports and log copies** need both the time in the name (set once, when the
  build or restart happened) and the newest file time to be older than 14 days.
- **Nominations** have no automatic rule: you name them.

Even together these do not prove nothing will read a file; that is why a
person approves the list.

### B6. Logging: levels, per-library loggers, and what was deferred

Python logging levels are ordered `DEBUG < INFO < WARNING < ERROR`. A record
is emitted only if its logger's effective level allows it. Loggers are named
per module (`ridequeues.ingestion.collector`, `httpx`, `filelock`), so each
library's volume can be set separately. The shared `configure_logging()`
(used by both `cli.main` and `service.main`) sets the root to INFO and the
`httpx` logger to WARNING, so httpx never produces its per-request line.

The collector now logs each park's result by outcome:

| Result | Level | Why |
| --- | --- | --- |
| Success | DEBUG | Already durable in `raw/collection_log` |
| Error from the park | WARNING | An operator should see it |
| Audit-log write failed | WARNING | The log line is now the only record |

`cycle_complete` summaries, dbt output and tracebacks are unchanged.

**A durable record makes the duplicate unnecessary.** `raw/collection_log` is
Parquet, queryable, and backed up; the INFO line repeated it as text in a file
nobody queries. Removing duplication at its source cut the two largest shares
in B1, an estimated drop from about 24 MB to 0.3 to 0.5 MB a day, to be
measured after rollout.

**Rotation bounds file size, not total storage.** A rotating log caps each file
but keeps a set of old files, and restarts here also copy the logs to
`.before-*` files. Total storage is a deletion decision, which is why restart
copies became the `log-copy` retention rule rather than part of logging.

**Why the capture process was deferred.** `run-local.ps1` redirects the
supervisor's stdout and stderr to the two log files, and the workers,
Streamlit and dbt inherit those streams. A Python `RotatingFileHandler` in one
process cannot rotate a file other processes hold open, and Streamlit and dbt
output bypasses Python logging anyway. Proper segmented capture would have to
be owned by the supervisor, which changes how the live service starts, stops
and fails. That is worth doing only if the measured volume still justifies it
after this change.

### B7. What the safety review changed

The first working version of cleanup (commits `8220fcd` to `892d73c`) passed
its tests. A safety review then found problems the tests had not asked about.
Three matter most.

**1. A case-variant nomination could delete backups (critical).** The protected
dataset check was `path.name in {"live", "backups", "demo"}`, a case-sensitive
string comparison. Windows file names are not case-sensitive, so
`cleanup-preview --path data/BACKUPS` passed the check, named the real
`data/backups` directory, and would have listed every local backup archive as
a "user-nominated" target. An 8.3 short name such as `data/BACKUP~1` had the
same effect. The fix (`757ff24`, `b9aadf2`) compares names with `casefold()`
and requires a nominated path to be its own canonical form: no `..`, and
resolving it must not change it, which refuses 8.3 names and junction or
symlink aliases. It must exist, be a directory, and not overlap the selected
data directory, and apply checks all of this again. The lesson: a deny-list
comparison has to follow the file system's rules for names, not Python's
string rules.

**2. Cleanup could starve a build.** The first apply loop released the lock
and re-acquired it immediately. A waiting build polls every 50 ms; cleanup's
next attempt came microseconds later, so it won that race every time. With
more than 30 seconds of targets, the build would time out: the exact failure
the five-second batches were meant to prevent. The fix (`b927307`) pauses one
second after each release. Because cleanup never waits, if the build takes the
lock in that second, cleanup's next attempt fails and it stops as busy.

**3. Apply trusted the manifest's roots.** Apply checked containment against
each target's recorded `root` and its fingerprint. But the digest only proves
the manifest is the one reviewed, not that preview wrote it: anyone can edit a
manifest and hash it again. A target whose root was `D:\` would have passed
both checks. The fix (`a356f81`, `b9aadf2`) revalidates every target against
its rule with the same `target_problem` preview uses: the root must be the
rule's parent (the warehouse comes from settings, not the manifest), names must
match the rule, and nominations are rechecked. The manifest's `repo_root` must
match `--repo-root`, and a malformed manifest is refused before anything is
deleted.

Smaller fixes from the same review: `result.json` is claimed before the first
deletion and finalized even on Ctrl-C (`4e4bd98`); only verified entries are
deleted, with the `partial` outcome, `created_at` checks and uuid-suffixed
preview directories (`a306d37`); and the rules moved into `rules.py` so
preview and apply share one definition (`6618178`).

### B8. Exercises

Run these in Git Bash from the worktree root, against the worktree's
disposable `data/demo` only. Paths in the output are shortened to `…`.

```bash
PY=.venv/Scripts/python.exe
```

**a) Watch apply refuse a changed target, then delete an unchanged one.**

First, preview the demo as it is:

```bash
$PY -m ridequeues.cli --data-dir data/demo cleanup-preview
```

```text
{
  "directory": "…\\data\\demo\\cleanup\\20260929T220131Z-eb7f83",
  "manifest": "…\\data\\demo\\cleanup\\20260929T220131Z-eb7f83\\manifest.json",
  "digest": "eecefec704d1fa6d11b6e20369f673b80c5c5a98a2530865b9ba7d72068b5c95",
  "targets": 0,
  "bytes": 0
}
```

No targets: the demo is recent. Open the `manifest.json` and find
`"protected": {"20260929T163033_f03e2f9e": "current publication"}`. The
summary's "Protected and skipped" table is empty, because the demo's only
report is younger than 14 days and the age check comes first.

Now make a fake old report: copy the real one to a version name 20 days old,
and age every file in it.

```bash
OLDV=$(date -u -d '20 days ago' +%Y%m%dT%H%M%S)_0badc0de
cp -r "$(ls -d data/demo/warehouse/reports/* | head -1)" "data/demo/warehouse/reports/$OLDV"
find "data/demo/warehouse/reports/$OLDV" -exec touch -d '20 days ago' {} +
$PY -m ridequeues.cli --data-dir data/demo cleanup-preview
```

```text
  "manifest": "…\\cleanup\\20260929T220148Z-1d573e\\manifest.json",
  "digest": "1590a688a5ab8d6e3b064442c7cb8829a0c3942141a17e8d9acf3e734bbe64bc",
  "targets": 1,
  "bytes": 2150414
```

The summary lists one `report` target with observation `unknown`, and the
manifest records its fingerprint (88 files, 2,150,414 bytes, a tree digest).
Now change the target after the "review", aging the new file so time cannot
give it away, and apply the old approval:

```bash
echo "late" > "data/demo/warehouse/reports/$OLDV/late.log"
touch -d '20 days ago' "data/demo/warehouse/reports/$OLDV/late.log"
M=data/demo/cleanup/20260929T220148Z-1d573e/manifest.json   # use your own
$PY -m ridequeues.cli --data-dir data/demo cleanup-apply --manifest $M \
  --confirm 1590a688a5ab8d6e3b064442c7cb8829a0c3942141a17e8d9acf3e734bbe64bc
```

```text
{ "deleted": 0, "partial": 0, "skipped": 1, "failed": 0, "deleted_bytes": 0, … }
```

`result.json` beside the manifest says `"status": "complete"` and the target's
`"reason": "changed since preview"`. The directory is still there. Run the
same apply again:

```text
ERROR This manifest was already applied or is being applied; run cleanup-preview again
```

Protect the copy with a hold and preview again:

```bash
$PY -m ridequeues.cli --data-dir data/demo cleanup-hold $OLDV --reason "walkthrough exercise"
$PY -m ridequeues.cli --data-dir data/demo cleanup-preview
```

This time `targets` is 0 and the summary's "Protected and skipped" table shows
the copy as `protected: held: walkthrough exercise`. The demo had no holds
file before, so remove the one you just created
(`rm data/demo/warehouse/retention-holds.json`; if it had other holds, delete
only your entry). Finally, preview the now-unchanged copy and apply straight
away:

```bash
$PY -m ridequeues.cli --data-dir data/demo cleanup-preview
# then, with the manifest and digest it printed:
$PY -m ridequeues.cli --data-dir data/demo cleanup-apply --manifest <manifest> --confirm <digest>
```

```text
{ "deleted": 1, "partial": 0, "skipped": 0, "failed": 0, "deleted_bytes": 2150419, … }
```

The copy is gone and only the real report remains. Questions: which
fingerprint fields changed when you added `late.log`, and why did aging it not
help? Why is `bytes` now 2,150,419? Why did the first preview not list the
current report as protected in the summary, and why is it safe anyway?

**b) See which log lines each level keeps.**

```bash
$PY -c "from ridequeues.logging_setup import configure_logging; import logging; configure_logging(); print(logging.getLogger('httpx').isEnabledFor(logging.INFO))"
```

It prints `False`: `configure_logging` set the `httpx` logger to WARNING, so
an INFO record from httpx is dropped before any handler sees it. Now run a
mocked collection cycle (two parks, no network) at INFO, then at DEBUG:

```bash
$PY -m pytest tests/test_ingestion.py -k successful_park -o log_cli=true -o log_cli_level=INFO
$PY -m pytest tests/test_ingestion.py -k successful_park -o log_cli=true -o log_cli_level=DEBUG
```

At INFO the live log shows only three lines, all httpx:

```text
INFO     httpx:_client.py:1025 HTTP Request: GET https://queue-times.com/parks.json "HTTP/1.1 200 OK"
INFO     httpx:_client.py:1025 HTTP Request: GET https://queue-times.com/parks/1/queue_times.json "HTTP/1.1 200 OK"
INFO     httpx:_client.py:1025 HTTP Request: GET https://queue-times.com/parks/275/queue_times.json "HTTP/1.1 200 OK"
```

At DEBUG the two per-park results appear, together with dozens of `filelock`
lines:

```text
DEBUG    ridequeues.ingestion.collector:collector.py:371 {"cycle_id": "…", "park_id": 1, "http_status": 200, "ride_count": 48, "error": null, …}
DEBUG    ridequeues.ingestion.collector:collector.py:371 {"cycle_id": "…", "park_id": 275, "http_status": 200, "ride_count": 34, "error": null, …}
```

Run it once more with `-k failed_park` at INFO: park 1 answers 503, and its
result appears as a `WARNING` line even at INFO. Questions: why do the httpx
lines appear under pytest when the first command printed `False`? (Hint: which
function configures logging here, and who calls it?) What does the `filelock`
noise at DEBUG tell you about running the service at DEBUG?

---

## Part C: Dashboard structure

Stage C split the dashboard's two large files into one module per page plus
shared panel modules, without changing what any page shows. Before,
`dashboard/app.py` (1,200 lines) held the shell, two selectors and eight pages,
and `dashboard/workspaces.py` (1,236 lines) held two more pages and the
sections several pages share. Now `app.py` is 289 lines and `workspaces.py` is
gone. Every function moved unchanged (commits `4d18883` to `f3f6cb8`), checked
by a test written before the first move (`451ca1c`).

### C1. Streamlit's rerun model and widget identity

A Streamlit app is a script, not a set of callbacks. Every interaction (a
click, a changed select box, the refresh timer) reruns the whole script top to
bottom. The root [app.py](../app.py) calls `main()`, which draws the sidebar
and then calls one page function through `VIEWS[page](data, park, start, end)`.
Streamlit collects the `st.*` calls made during that run and sends them to the
browser. Anything that must outlive a run is kept in `st.session_state` (for
example `active_data_directory`, which `main` sets and `session._context`
reads) or in a cache (`@st.cache_data` on `query` in
[data.py](../src/ridequeues/dashboard/data.py)).

The stage depends on one question: after a rerun, how does Streamlit know that
this `st.selectbox("Visit date", ...)` is the same widget as last time, so it
can hand back the visitor's choice? It computes an ID for each widget
(`compute_and_register_element_id` in Streamlit 1.63's
`streamlit/elements/lib/utils.py`) from:

- the element type (`selectbox`);
- the explicit `key`, if the call has one (`key=f"visit_{park_id}"`);
- the call's parameters, such as label, options and default (for most widget
  types these are left out when a key is given);
- the form it sits in, and whether it is in the sidebar or the main area;
- a hash of the entry script (the root `app.py`).

The ID decides which stored state a widget gets. Its position in the run
decides where and in what order it is drawn. Two widgets with the same ID in
one run raise `StreamlitDuplicateElementId`.

Nothing in that list names the Python module or function that made the call.
Streamlit only sees the sequence of `st.*` calls. Moving `itinerary_builder`
from `workspaces.py` to `panels/planning.py` unchanged produces the same calls,
in the same order, with the same arguments: the same IDs, the same session
state, the same page. Change a label, a key, or the order of two calls, and it
is no longer the same page.

Two things do depend on location, and stage C left both alone:

- `@st.cache_data` puts the function's `__module__` and `__qualname__` in its
  cache key. Moving `query` out of `data.py` would have started from an empty
  cache: harmless, but a cold start. `data.py` did not move.
- The entry script hash. Streamlit's native multipage (`st.navigation` with
  `st.Page`) runs each page as its own script, so the hash, the URLs, and the
  sidebar all change. That is why the spec rejected it (section 7).

### C2. A characterization test

A characterization test records what code does now, not what it should do, so
that a change meant to preserve behavior can be checked.
`test_dashboard_page_structure_matches_baseline` in
[test_dashboard.py](../tests/test_dashboard.py) renders every page against the
worktree's demo with Streamlit's `AppTest` (a headless script runner) and
compares each page's `page_structure` with the committed baseline,
[dashboard_structure.json](../tests/fixtures/dashboard_structure.json). It also
fails if any page raises an exception.

`page_structure` walks the sidebar, then the main area, in render order, and
records one row per element it cares about:

| Records | Row | Example |
| --- | --- | --- |
| Headings: `title`, `header`, `subheader` | area, type, text | `["main", "subheader", "Your lower-wait shortlist"]` |
| Containers: `tab`, `expander`, `status`, `form` | area, type, label, key | `["main", "expander", "Turn these windows into a personal itinerary", ""]` |
| Widgets: buttons, text and number inputs, selectors, sliders, toggles, checkboxes, date and time inputs | area, type, label, key | `["main", "selectbox", "Visit date", "visit_#"]` |

It deliberately leaves out:

- **Data-dependent values.** Every digit in a label or key becomes `#`, because
  demo dates and park ids change between builds: `visit_16` and `visit_275`
  both record as `visit_#`.
- **Content elements.** Metrics, captions, markdown, info and warning boxes,
  charts, and tables (including `st.data_editor`) carry data. A structure test
  that failed whenever the data changed would soon be ignored.
- **Widget values** and which option is selected.

So it answers one question: does each page still draw the same headings,
sections and controls, with the same labels and keys, in the same order? That
is what a move must preserve and, from C1, what Streamlit uses for identity.
During stage C the baseline is never regenerated; a difference means a move
changed behavior. (For a deliberate UI change later, run the test with
`RQ_UPDATE_DASHBOARD_STRUCTURE=1` to rewrite the baseline, then review its
diff before committing.)

**What building it taught.** The plan's list of recorded types included
`"expandable"`, the name of the field in Streamlit's protobuf message for an
expander block. But Streamlit 1.63's `AppTest` wraps that block in an
`Expander` node whose `.type` is `"expander"` (or a `Status` node, `"status"`,
for `st.status`). With the plan's list, all 33 expander rows now in the
baseline would have been missing, and the test would still have passed, before
and after every move. A characterization test that records too little passes
for the wrong reason. The fix was to look at what `AppTest` actually reported
for pages with known expanders before trusting the baseline; the comment above
`STRUCTURE_NODES` records why.

The test has limits. It cannot see chart contents or caption text, and it
renders each page once with default choices, so a branch reached only after a
click (a form submit, a changed selection) is recorded only as far as its
controls are drawn by default. The page render tests and the workflow tests in
[test_product_features.py](../tests/test_product_features.py) cover some of
those paths, and both suites ran after every move.

### C3. The module map

All under [src/ridequeues/dashboard/](../src/ridequeues/dashboard/). Line counts
are from `wc -l`, so they include imports and blank lines.

| Module | Lines | Contents |
| --- | ---: | --- |
| `app.py` | 289 | Shell only: `main` (sidebar, dataset and park selection, dispatch), `authenticated`, `dashboard_environment`, `dataset_directory`, `automatic_refresh`, and the `VIEWS` registry |
| `selectors.py` | 65 | `_dates` (the sidebar history range) and `_ride_selector` |
| `session.py` | 22 | `_context`: this session's settings, preference store and profile, read from `st.session_state` |
| `panels/context.py` | 217 | `weather_and_calendar`, `external_history` |
| `panels/planning.py` | 410 | `forecast_comparison`, `itinerary_builder`, `published_operating_windows`, `near_term_plan`, `saved_plans` |
| `panels/operations.py` | 173 | `operational_status`, `scheduled_job_outcomes`, `_job_error_summary` |
| `views/<page>.py` | 79 to 261 (1,444 in all) | One page function per module, ten in all. `watchlist.py` also holds `evaluate_saved_watches`, and `workbench.py` its only panel, `weekly_reports` |
| `components.py`, `data.py` | 177, 553 | Unchanged: shared visual helpers, and the `DashboardData` query interface |

A **panel** is a section used by more than one caller:
`operational_status` draws on Data health and, in compact form, above every
other page; `weather_and_calendar` appears on Park patterns and Trip planner;
`itinerary_builder` is called by Trip planner and by `near_term_plan`. A
section only one page uses stays in that page's module. `session.py` exists
because `_context` is needed by panels and by two views (Park directory and
Watchlist); in its own module it can be shared without anything importing the
shell.

**Nothing imports `app.py`.** Imports point one way:

```text
root app.py -> dashboard/app.py -> views/* -> panels/*, selectors.py -> session.py, components.py, data.py
```

Two views also use `session.py`, any module may use `components.py` and
`data.py` directly, and the shell imports `operational_status` and `_dates`
for the sidebar. The shell imports every view, so a view that imported the
shell would close a cycle. Whichever of the two Python started loading first
would be half-initialized when the other asked it for a name, and whether that
failed would depend on import order. Keeping the shell at the top of the graph
also keeps navigation in one place.

Two tests from commit `b275191` hold the layout in place:

- `test_pages_and_panels_never_import_the_shell` parses every module in
  `views/` and `panels/`, plus `selectors.py` and `session.py`, with `ast`
  (without importing them) and fails if any `import` or `from ... import`
  names `ridequeues.dashboard.app`. It matches that absolute module name, the
  only import style the package uses; `from ridequeues.dashboard import app`
  or a relative `from ..app import main` would slip past it.
- `test_navigation_lists_every_registered_page_once` checks
  `list(VIEWS) == PAGES`. That was already true, but by coincidence: `PAGES`
  was a second hand-written list. `app.py` now defines `PAGES = list(VIEWS)`
  straight after the registry, so the sidebar order is the registry order
  (dictionaries keep insertion order) and adding a page is one line. The page
  render tests are parametrized over `PAGES`, so a new page is tested
  automatically.

### C4. Why long functions were deferred

Several functions are still long (lines from `def` to the last line):

| Function | Module | Lines |
| --- | --- | ---: |
| `park_directory` | `views/park_directory.py` | 247 |
| `main` | `app.py` | 170 |
| `forecast_comparison` | `panels/planning.py` | 162 |
| `weather_and_calendar` | `panels/context.py` | 157 |
| `itinerary_builder` | `panels/planning.py` | 142 |

They moved unchanged on purpose. A move-only commit can be reviewed
mechanically: each function's text is byte-for-byte the same before and after
(the stage checked every one), so the only questions are about imports.
Mixing a move with an edit turns the diff into "250 lines removed here, 250
slightly different lines added there", which is exactly where a changed label
or a reordered call hides. Keeping them apart also means that when the
structure test fails, you know which kind of change caused it.

Decomposing is design work, not a move. Splitting `park_directory` means
choosing new helper boundaries, parameters and return values, which deserves
its own review. `forecast_comparison` also sits next to forecasting code that
the separate forecast-quality branch may change (coordination note). Both are
recorded as a follow-up on the [roadmap](roadmap.md), to be done behind the
structure test.
`panels/planning.py`, at 410 lines and five functions, is the obvious
candidate to split after that.

### C5. Exercises

Run these in Git Bash from the worktree root, with `PY` set as in A6. Both
need the worktree's `data/demo`.

**a) Watch the structure test catch a harmless heading.**

Add one line at the top of `downtime` in
[views/downtime.py](../src/ridequeues/dashboard/views/downtime.py), directly
under the `def` line and indented like the body:

```python
st.subheader("Exercise")
```

Then run the structure test:

```bash
$PY -m pytest tests/test_dashboard.py -k structure_matches
```

It renders all ten pages (about 6 seconds here) and fails. The default output
names the page but truncates the rows:

```text
E         Omitting 9 identical items, use -vv to show
E         Differing items:
E         {'Downtime': [['sidebar', 'radio', 'Dataset', 'dataset'], … ]} != {'Downtime': [['sidebar', 'radio', 'Dataset', 'dataset'], … ]}
FAILED tests/test_dashboard.py::test_dashboard_page_structure_matches_baseline
```

`-vv` prints both dictionaries in full (hundreds of lines), then a "Full diff".
Filter for the changed lines:

```bash
$PY -m pytest tests/test_dashboard.py -k structure_matches -vv 2>&1 | grep -B4 -A4 "^E  *+"
```

```text
E                   [
E                       'main',
E         +             'subheader',
E         +             'Exercise',
E         +         ],
E         +         [
E         +             'main',
E                       'title',
E                       'Availability tells another story.',
E                   ],
```

`+` marks lines present only in what the test observed. Read it as one new row,
`["main", "subheader", "Exercise"]`, before the page title; the diff lines up
on the shared `'main',` line, which is why the `+` block starts mid-row. Now
revert and confirm the test passes again:

```bash
git checkout -- src/ridequeues/dashboard/views/downtime.py
$PY -m pytest tests/test_dashboard.py -k structure_matches
```

Questions: the heading was harmless, so why is failing the right result during
stage C? Would `st.caption("Exercise")` have failed the test? Would moving the
existing `st.subheader("Where unavailable time accumulated")` call ten lines
lower, without changing it?

**b) Trace Trip planner from the registry to its data.**

Start at the registry:

```bash
grep -n '"Trip planner"' src/ridequeues/dashboard/app.py
```

`VIEWS` maps it to `trip_planner`, imported from
`ridequeues.dashboard.views.trip_planner`, and `main` calls it as
`VIEWS[page](data, park, start, end)`. Next, list the data calls in the page
and in the panel:

```bash
grep -n "data\.[a-z_]*(" src/ridequeues/dashboard/views/trip_planner.py
grep -n "itinerary_builder\|_context()\|data\.database\|build_itinerary" src/ridequeues/dashboard/panels/planning.py
```

What you should find:

1. [trip_planner](../src/ridequeues/dashboard/views/trip_planner.py) begins
   with `del start, end`: it ignores the sidebar's history range. It calls
   `saved_plans`, `_ride_selector` and `forecast_comparison`, then queries
   `DashboardData.forecast_dates`, `best_windows` and `forecast` (and later
   `backtest`). The `forecast` result is passed to
   `itinerary_builder(data, park, forecast, rides, visit_date, hours)`.
2. [itinerary_builder](../src/ridequeues/dashboard/panels/planning.py) makes
   **no** `DashboardData` query of its own. It reads settings, store and
   profile from `session._context()`, schedules the rows it was given with
   `build_itinerary` from [planner.py](../src/ridequeues/planner.py), gets
   operating hours from `published_operating_windows` (none for the demo; on
   live data, provider schedules from the enrichment module, not the
   warehouse), and uses `data` only to record `data.database` as a saved
   plan's `warehouse_version`.
3. So the query behind the itinerary is `DashboardData.forecast` in
   [data.py](../src/ridequeues/dashboard/data.py): `mart_forecast` joined to
   `mart_live_board` for the ride names, filtered by park, rides, visit date,
   15-minute slot range (`first_hour * 4` up to `last_hour * 4`) and minimum
   support. It runs through `self.read`, then the module-level `query`, which
   is cached for 60 seconds and opens a read-only DuckDB connection in UTC.

Questions: `itinerary_builder` has a second caller. Find it, and name the
query that produces the rows it passes in. Which of `itinerary_builder`'s
keyword arguments exist only because of that caller? `query` takes a
`version` argument it immediately deletes: what is it for, and what happens
to the cache when the warehouse publishes a new version?

---

## Part D: Rollout follow-ups

Rolling parts A to C out (2026-09-30 to 2026-10-03) showed four ways the
running service gets in its own way. None of them touched published data, but
together they cost a 37-minute outage, about 8 GB of disk for every interrupted
build, and a cleanup that could only finish with the service stopped. Part D
fixes all four. The new
code is [atomic_files.py](../src/ridequeues/atomic_files.py),
[cleanup/interrupted.py](../src/ridequeues/cleanup/interrupted.py) and
[build_pause.py](../src/ridequeues/build_pause.py), with smaller changes in
`operations.py`, `warehouse.py`, `cleanup/apply.py` and `cli.py`. How to run
the new commands is in [operations](operations.md#pausing-builds).

What it teaches: atomic file replacement and how Windows file sharing differs
from Linux; bounded retries with exponential backoff; *leases*, locks that
expire unless renewed; checking twice around a lock to close a race; and when a
control should fail open rather than closed.

### D1. What the rollout found

| Item | Date | What happened | Cause | Fixed by |
| --- | --- | --- | --- | --- |
| F1 | 2026-10-03, 09:18Z to 09:55Z | The whole service was down for 37 minutes; collection missed about seven cycles | A script read `state/job-models.json` every 20 ms. On Windows a file cannot be replaced while it is open, so the model worker's status save raised `PermissionError`, the worker exited, and the supervisor stopped everything | D2: status replaces retry briefly, and a failed status write no longer stops anything |
| F2 | 2026-09-30, 2026-10-01 (twice), 2026-10-03 | Each interrupted build left an unpublished database of about 8 GB in `warehouse/builds/`, and the build status kept saying `"running"` | A service stop, restart or PC shutdown is a hard kill, which never runs a build's own cleanup | D3: the next build removes the dead build's own files |
| F3 | 2026-10-03 | An approved cleanup removed 8 build leftovers and 13 reports, then stopped with 2,255 targets left; the rest had to be removed with the service stopped | Cleanup stopped whenever a build wanted `writer.lock`, and builds ran back to back, so it got one five-second batch per 60 to 90 minute cycle | D4: a build pause, and a bounded wait for a running build |
| F4 | 2026-09-30 | The restart killed build `20260930T064939_dcb1d67a`, leaving 7.9 GB | The restart checked "no build running"; the model worker started one a second later | D5: a safe restart built on `pause-builds --wait` |

### D2. Replacing a file while someone reads it (F1)

**Atomic replace.** The status files are small JSON files that one process
writes and others read. Rewriting a file in place is not safe: a reader that
opens it halfway through sees half a file, and a power cut can leave it empty.
So the writers here use the standard *atomic replace*:

1. Write the new text to a temporary file in the same directory, created with
   mode `"x"` (exclusive: it fails rather than overwrite an existing file).
2. `flush` it (Python's buffer to the operating system) and `fsync` it (the
   operating system's cache to the disk), so the bytes are stored before
   anything points at them.
3. `os.replace(temporary, target)`: rename the temporary file over the target.
   A rename within one directory is *atomic*: a reader sees the whole old file
   or the whole new one, never a mixture.

**Where Windows differs.** Step 3 is where the outage happened. On Linux,
`rename()` over a file that someone has open simply works; the reader keeps
reading the old file, which lives on without a name until it is closed. On
Windows, every open *handle* (a process's reference to an open file) carries a
*share mode*: what other processes may do to the file while it is open. A file
can be replaced or deleted only if every open handle allows deletion
(`FILE_SHARE_DELETE`). Python's `open()` does not ask for that, so any Python
reader (Data health, the backup's state snapshot, a script polling every
20 ms) makes `os.replace` fail with `PermissionError: [WinError 5] Access is
denied` until it closes the file. Linux CI can never see this, which is why the
bug survived until the rollout. Exercise a shows it.

**A bounded retry with exponential backoff.** Readers hold these files for
milliseconds, so the fix is to wait and try again.
[atomic_files.py](../src/ridequeues/atomic_files.py) retries a refused replace
with *exponential backoff*: the first wait is 50 ms, each wait doubles up to
1 second, and the whole retry stops after 5 seconds:

| Attempt | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Starts after (seconds) | 0 | 0.05 | 0.15 | 0.35 | 0.75 | 1.55 | 2.55 | 3.55 | 4.55 | 5.00 |

Short first waits catch a brief reader quickly; doubling stops a busy file from
being hammered; the cap keeps the gaps sensible; and the budget is the part that
matters most. A reader that never lets go, such as an editor that locks files,
now costs at most 5 seconds and a clear error, never a frozen worker. Only
`PermissionError` is retried: any other error, such as a full disk, is raised at
once, because waiting will not fix it. When the helper gives up, it deletes its
own temporary file, so a failed write leaves nothing behind (the old build-status
code left a `.<uuid>.status.tmp` file whenever its replace failed). Many
libraries also add *jitter*, a random
part in each wait, so that many clients retrying one server do not retry in
step. Here one process writes each file, so there is nothing to spread out, and
plain doubling is easy to test with a fake clock. The same module's
`remove_file` deletes a file with the same retry; the build pause uses it (D4).

**Best-effort status, strict publication.** Even 5 seconds can run out, so the
code also decides what a failed write means, file by file:

- *Job status* (`state/job-*.json`) is information for Data health. A failed
  save is now logged ("Could not save job status …") and the worker carries on.
  Before, the exception ended the worker, and the supervisor stops the whole
  service when any worker exits. The worker reads its record once, when it
  starts, and keeps it in memory from then on: its worker lock
  (`state/worker-models.lock`) makes it the file's only writer, so its memory is
  never older than the file, and the next successful save writes everything.
  The model worker's check of whether the daily quality build is due uses that
  memory too, so a lost save cannot make it run the tested build again.
- *Build status* (`state/warehouse_status.json`) is information too: Data health
  shows it, and cleanup uses it to name a running build. Every write goes
  through `_record_build_status`, which logs instead of raising. A failed build
  now deletes its candidate in a `finally`, so a lost status write cannot leave a
  leftover, and a lost final `"succeeded"` write can no longer make a published
  build look failed.
- *The publication pointer* (`warehouse/current.json`) is not information: it is
  the publication. It uses the same retrying helper but stays strict. If its
  replace still fails, the build fails exactly as before and readers keep the
  previous version. A best-effort pointer could produce a build that counts as
  published but that no reader can see.

The rule behind the three: what a lost write costs decides whether it may fail
quietly. A lost status write costs one stale row in Data health; a lost pointer
would cost the publication itself.

### D3. A dead build cleans up after itself, next time (F2)

**Why `except` cannot run.** `build_warehouse` already cleans up after a
failure: its `except` block deletes the unpublished candidate. But Python runs
`except` and `finally` only while it unwinds after an exception or a Ctrl-C. A
*hard kill* ends the process from outside, and none of its code runs again. For a
build, every way the service stops is a hard kill:

| How the service stops | What happens to a running build |
| --- | --- |
| `deploy\stop-local.ps1` | `Stop-Process -Force` on the verified process tree, which is Windows' `TerminateProcess` |
| The supervisor stopping (a worker exited, or the service is shutting down) | `TerminateJobObject` on each child's *job object*, a Windows container that ends every process inside it at once |
| A PC shutdown or power loss | Everything ends; nothing runs |

The Linux equivalent is `SIGKILL` (`kill -9`), which a process cannot catch,
unlike the polite `SIGTERM`. So a killed build leaves `builds/<version>.duckdb`
(about 8 GB live) behind, and `state/warehouse_status.json` keeps saying
`"running"`: four times between 2026-09-30 and 2026-10-03.

**The lock is the proof.** The next build can tell that the previous one is dead
without asking any process. Every build takes `warehouse/writer.lock` before it
writes `"running"` and keeps it until after its final status. The operating
system releases a lock when its holder dies, however it dies, because the lock
belongs to an open file handle, and the system closes a dead process's handles.
So when a new build holds the lock and reads a `"running"` status, the build that
wrote it cannot still be running. That is why the self-clean happens inside
`build_warehouse`, right after it takes the lock and before it writes its own
`"running"` status: the old record is the only evidence of which version died.
Doing it there also covers manual and Dagster builds, and in practice it still
runs at startup, because the model worker builds within seconds of the service
starting.

**The strict version check.** The version is the only part of the paths that
comes from a file, so [interrupted.py](../src/ridequeues/cleanup/interrupted.py)
accepts only a value that `build_warehouse` itself could have generated:
`re.fullmatch(r"[0-9]{8}T[0-9]{6}_[0-9a-f]{8}", version)`. The usual way to
write that pattern, `^\d{8}T\d{6}_[0-9a-f]{8}$`, has two loopholes in Python,
checked on 2026-10-22:

| Value | `re.match` with `^\d{8}T\d{6}_[0-9a-f]{8}$` | `re.fullmatch` with the strict pattern |
| --- | --- | --- |
| `20261020T120000_0badc0de` | Accepted | Accepted |
| The same with a trailing newline | Accepted: `$` also matches just before a final newline | Refused |
| `２０２６１０２０T120000_0badc0de` (full-width digits) | Accepted: `\d` matches any Unicode digit | Refused |
| `20261020T120000_0BADC0DE` | Refused | Refused |

`fullmatch` must match the whole string, and `[0-9]` means only the ten ASCII
digits. A `"running"` status whose version fails the check was not written by a
build, so nothing is removed and a WARNING says so (exercise b). Part B's
`protections.VERSION_PATTERN` still has both loopholes; that is harmless for
names that come from a directory listing on Windows, but not for a value read
from a file.

**Exact names only.** The self-clean never lists a directory and never uses a
wildcard. It builds four names from the version and looks at each:

| Path (under `warehouse/`) | What it is |
| --- | --- |
| `builds/<version>.duckdb` | The unpublished candidate database |
| `builds/<version>.duckdb.wal` | Its DuckDB write-ahead log |
| `.<version>.canonical.tmp` | A half-made copy for the `parks.duckdb` CLI mirror |
| `.<version>.pointer.tmp` | A half-written `current.json` |

Each is removed only if it exists and is a regular file reached without a link:
the same `contained` check as B3 (every step checked with `lstat`, junctions and
other reparse points refused), then `lstat` once more to require a regular file.
A directory, link or reparse point with one of these names is kept, and listed
under `kept` with the reason.

**Protections still apply.** The version is kept if `protected_versions` says it
is the current publication, a retained one in `versions/`, or held in
`retention-holds.json` (B2). A hold is your explicit "keep this", and an
automatic clean-up never overrules it. If the protections cannot be read, every
file is kept and a WARNING is logged: when deleting, "unknown" means no.

One exception: for the two temporary files, "retained" does not count. A build
moves its finished database into `versions/` first and only then makes the
mirror copy and the new `current.json`, so a build killed while publishing
always looks "retained". Without the exception, a kill during the mirror copy
would leave a partial copy of the database (up to about 8 GB live), which even
`cleanup-preview` could select only after six newer builds had pushed the
version out of `versions/`. The never-published database stays where it is: it
is complete, and version pruning removes it.

**What is kept, and why.**

- `reports/<version>/` holds the dead build's dbt logs, which show how far it
  got. Normal 14-day report retention applies.
- Older leftovers, such as the about 42 GB observed read-only in `data/live` on
  2026-10-22: the status records only the most recent build, so only that
  build's death is proven. Older ones go through `cleanup-preview`, your review
  and an approved `cleanup-apply`.
- A DuckDB *spill directory*, `builds/<version>.duckdb.tmp/`, where DuckDB writes
  intermediate results that do not fit in memory. A kill can leave one, but it is
  a directory with unpredictable contents, outside the four exact names. The
  preview reports it as unrecognized; handling it is a roadmap follow-up.

**Recorded, and never in the way.** The result goes into the new build's status
as `interrupted_build` (version, stage, start time, each removed file with its
bytes, `removed_bytes`, and `kept` with reasons) and into one WARNING. Any
unexpected error in the self-clean is logged and the build continues: cleaning
up after a dead build must never stop a live one. This is the one exception to
"nothing is deleted on a schedule": limited to the one version whose death is
proven, and to files that version's own build would have published or deleted.

### D4. Pausing builds: a lease with an expiry (F3)

**Cordon and drain.** In Kubernetes (a system that runs containers across many
machines), taking a machine out of service has two steps. `kubectl cordon` marks
it so that no *new* work is scheduled on it; `kubectl drain` then moves its
running work away gracefully before the machine is serviced. Here the *build
pause* is the cordon: while it is active, the automatic builders start no new
build. The drain is simpler: wait for the running build to finish, because a
pause never stops a running build. `cleanup-apply` and the safe restart (D5)
both cordon, then drain.

The pause is one file, `state/build-pause.json`:

```json
{
  "id": "5f0c2b7e9a4d4c1e8b3a6d2f1e0c9b8a",
  "reason": "cleanup-apply of manifest 699658b1c2d3",
  "created_by": "cleanup-apply pid 12345",
  "created_at": "2026-10-22T07:00:00+00:00",
  "expires_at": "2026-10-22T07:15:00+00:00"
}
```

Automatic builders call `build_warehouse(..., honor_pause=True)`, which raises
`BuildsPaused` before it writes or deletes anything while a pause is active. The
model worker and the combined `watch` loop honor it; a manual `build` or `test`
does not (it logs a WARNING and runs, because you asked for it); Dagster's
schedules do not yet (module 5 decides). The full table is in
[operations](operations.md#pausing-builds).

**Leases.** A pause that ends only when someone removes it is dangerous: if
cleanup crashed while holding one, builds would stay paused, and publication
would quietly stop. So every pause has an expiry, and cleanup's pause is a
*lease*: a lock that expires unless its holder renews it in time. Distributed
systems use leases because a crashed holder cannot release anything:

- Azure Blob Storage leases a blob to one writer for 15 to 60 seconds (or
  indefinitely), and the writer renews the lease to keep it.
- etcd, the database behind Kubernetes, attaches keys to a lease with a
  *time-to-live*; the keys vanish when the holder stops sending keep-alives.
- Kubernetes `Lease` objects: every node renews its own about every ten seconds,
  and leader election uses them too, so a dead holder is noticed when its lease
  runs out.

Cleanup takes a 15-minute lease and renews it after every batch (seconds apart)
and every minute of waiting, so a healthy cleanup never lets it lapse and a
crashed one delays builds by 15 minutes at most. Each pause has an `id`, and
cleanup renews or removes only a marker that still carries its own id: it never
extends or removes a pause you set meanwhile. If a pause is already active when
cleanup starts (yours, for example), cleanup uses it as it is, but keeps an eye
on it: if it runs out before cleanup is done (say, the leftover lease of a
cleanup that was killed a few minutes earlier), cleanup takes its own lease, so
builds cannot start crowding it out halfway. If you remove it early with
`resume-builds`, that is your decision and builds stay resumed. A manual pause
lasts 1 to 1,440 minutes, so a typo cannot stop builds for days. A short
`state/build-pause.lock` makes setting, renewing and clearing take turns.

**Checking twice.** Part B2 named the *time-of-check to time-of-use* (TOCTOU)
race: the world can change between a check and the action that relies on it. One
check before taking `writer.lock` leaves exactly that gap, because a build may
wait up to 30 seconds for the lock (B4):

```text
time ─────────────────────────────────────────────────────────────────────────►
model worker   check: not paused   wait for writer.lock ……………………… get it, build for an hour
cleanup              take the pause, take writer.lock, batch <= 5 s, release it
```

With only the first check, that build runs for an hour while cleanup waits. So
`build_warehouse` checks before taking the lock, so that a paused worker never
touches the lock at all, and again right after taking it: the build above finds
the pause, releases the lock and defers. Any honoring build that obtains the
lock after the marker exists defers. A build that obtained the lock earlier runs
to completion, and cleanup waits for it.

**Fail open or fail closed.** When a control cannot tell what to do, because
the marker is corrupt or claims to last a year, it can *fail closed* (assume the
restrictive answer, "paused") or *fail open* (assume "not paused"). The right
choice depends on what the control protects. The pause protects *liveness*:
when builds run. Safety, meaning which files may be deleted, still comes from
`writer.lock` and cleanup's revalidation under it. A corrupt marker that stopped
builds would silently stop publication until someone noticed, which is worse than
letting one build through, so the pause fails open and logs a WARNING. Cleanup's
protections are the opposite case: unreadable protections withhold or skip build
targets (B2 and B5), because there the risk is deleting something that should
have been kept. Same
project, opposite defaults, each for a stated reason.

**Deferred is not success.** When the model worker's fast build is paused, its
cycle returns `Deferred`, and `run_periodic` records the status `"deferred"`.
`last_success_at` stays unchanged, so Data health never shows a skipped cycle as
a fresh success, and the daily quality schedule carries forward:
`quality_checked_at` is copied from the previous result, so the quality build is
still due. If a pause begins during the fast build, the tested build that would
follow is skipped, and the fast publication is recorded as the success it is,
with `quality_deferred`. Data health labels the status "Deferred (builds
paused)" and shows the reason.

**Cleanup's wait, and why 90 minutes.** Before, a busy `writer.lock` stopped
cleanup at once (B4, rule 1). Now cleanup waits for it, for up to 90 minutes. It
announces the running build's version, stage and start time, the limit and the
deadline, then reports every minute, and each report also renews the lease. 90
minutes is longer than the longest observed back-to-back cycle (60 to 90 minutes
for two builds), so one build that is already running usually finishes inside
it, while the pause stops a second one from starting. Each dbt command of a
build is also bounded, by `RQ_DBT_TIMEOUT_MINUTES` (a fixed 30 minutes when this
was written, 60 by default since 2026-10-27), so a slow build whose dbt commands
come near that limit can outlast the wait. Cleanup then stops as before, skipping
the remaining targets with nothing lost. `--wait-minutes 0` restores the old
behavior exactly. `result.json` records the time waited as `lock_wait_seconds`,
and how cleanup paused builds as `build_pause`.

```text
time ──────────────────────────────────────────────────────────────────────────►
owner          cleanup-apply: claim result.json, take the build pause (15-minute lease)
cleanup          writer.lock busy -> "A build is running (…); waiting up to 90 minutes"
                 (renews the lease and reports every minute)
model worker   [fast build, started before the pause ………………] releases writer.lock
                                                                tested build? paused -> skipped
cleanup                                                         takes the lock -> batch <= 5 s
                                                                -> pause 1 s -> batch … -> done
                                                                -> clears the build pause
model worker                                                    cycles record "deferred" …
                                                                … the next cycle builds again
```

**What stays the same.** Everything that made cleanup safe in B4 and B7:
batches of at most five seconds; the one-second pause after each batch, so a
manual build, which ignores the pause, still gets the lock; protections reread
and every target revalidated under the lock; digest approval, the 24-hour
manifest limit, and `result.json` claimed first. If cleanup cannot write the
marker at all, it logs a WARNING and carries on without one: the pause helps
cleanup *finish*, and was never what made it *safe*. Cleanup holds the pause only
while it works on warehouse targets, and removes it before log copies and
nominated datasets, which need no lock.

### D5. A safe restart (F4)

**The race.** On 2026-09-30 the restart checked that no build was running, then
stopped the service. The model worker started build `20260930T064939_dcb1d67a`
one second after the check, and the stop killed it, leaving 7.9 GB. It is the
TOCTOU pattern again (B2, D4): nothing stopped the worker from starting a build
in that second.

**The procedure** is cordon and drain by hand, in PowerShell from the main
checkout (the full text is in
[operations, safe restart](operations.md#safe-restart)):

```powershell
.venv\Scripts\python.exe -m ridequeues.cli --data-dir data/live pause-builds --minutes 120 --reason "service restart" --wait
.\deploy\stop-local.ps1
# make the change, then:
Start-ScheduledTask -TaskName RideQueues-<suffix>
# check /_stcore/health and Data health, then:
.venv\Scripts\python.exe -m ridequeues.cli --data-dir data/live resume-builds
```

`pause-builds` cordons; `--wait` drains, for at most as long as the pause lasts,
and exits 1 if the pause ends first. If it does, run it again, or accept the
interruption, which D3 cleans up. If you forget `resume-builds`, the pause
expires by itself.

**Why `--wait` watches the lock, not the status file.** The obvious test for "no
build running" is to read `state/warehouse_status.json`. But after a killed
build that file says `"running"` until the next build overwrites it, and now
that status writes are best-effort (D2), a lost final write can leave
`"running"` too. While builds are paused, no new build will overwrite it, so a
wait on the status file might never end. `writer.lock` is held by exactly the
build that is running, and the operating system releases it when that build ends
or dies (D3). Exercise d shows the difference: the wait message names an old
build read from the status file, while the lock is held by a stand-in that wrote
no status at all.

**If you skip it.** Stopping during a build still kills the build, as on
2026-09-30. What has changed is what happens next: the model worker builds
within seconds of the service starting, and that build removes the dead build's
candidate (D3). The cost is the lost build time and a later publication, not
8 GB of disk. No `-AfterBuild` switch was added to `stop-local.ps1`: nothing
tests the PowerShell scripts today, and `pause-builds --wait` gives the same
protection with tests in Python (decision D17 in the spec).

**The first restart after rollout** still runs the old workers, which have no
pause to honor. Use the earlier careful procedure or accept one interruption;
the new code's first build removes the candidate the old one left.

### D6. Exercises

Run these in Git Bash from the worktree root, against the worktree's disposable
`data/demo` only, with `PY` set as in B8. Paths, ids and times in the output are
shortened to `…`. Exercises b and c build the demo three times in all (about 20
seconds per build here).

**a) The Windows sharing violation and the retry.**

This one needs no dataset: it works in a temporary directory that Python deletes
afterwards. It holds a file open for reading, tries a plain `os.replace`, then
uses the helper twice: once with a reader that closes after half a second, and
once with a reader that holds on for 10 seconds.

```bash
$PY - <<'EOF'
import os
import tempfile
import threading
import time
from pathlib import Path

from ridequeues.atomic_files import write_text_atomic

with tempfile.TemporaryDirectory() as folder:
    target = Path(folder) / "job-models.json"
    target.write_text('{"status": "old"}', encoding="utf-8")

    # 1. Plain os.replace while a reader has the file open.
    staged = Path(folder) / "staged.tmp"
    staged.write_text('{"status": "new"}', encoding="utf-8")
    reader = target.open(encoding="utf-8")
    try:
        os.replace(staged, target)
    except PermissionError as error:
        print(f"1. os.replace: {type(error).__name__}: {error}")
    reader.close()
    staged.unlink(missing_ok=True)

    # 2. The helper, while a reader closes the file after 0.5 s.
    reader = target.open(encoding="utf-8")
    threading.Timer(0.5, reader.close).start()
    started = time.monotonic()
    write_text_atomic(target, '{"status": "new"}')
    print(f"2. write_text_atomic succeeded after {time.monotonic() - started:.2f} s")
    print("   the file now holds", target.read_text(encoding="utf-8"))

    # 3. The helper, while a reader holds the file for 10 s.
    reader = target.open(encoding="utf-8")
    timer = threading.Timer(10, reader.close)
    timer.start()
    started = time.monotonic()
    try:
        write_text_atomic(target, '{"status": "newer"}')
    except PermissionError as error:
        print(f"3. gave up after {time.monotonic() - started:.2f} s: {type(error).__name__}: {error}")
    timer.cancel()
    reader.close()
    print("   files left:", sorted(path.name for path in Path(folder).iterdir()))
EOF
```

```text
1. os.replace: PermissionError: [WinError 5] Access is denied: '…\\staged.tmp' -> '…\\job-models.json'
2. write_text_atomic succeeded after 0.75 s
   the file now holds {"status": "new"}
3. gave up after 5.00 s: PermissionError: [WinError 5] Access is denied: '…\\.job-models.json.a6fdf231….tmp' -> '…\\job-models.json'
   files left: ['job-models.json']
```

Step 2 succeeded after about 0.75 seconds, not 0.5: the reader closed between
the attempts at 0.35 and 0.75 seconds in the D2 table. Step 3 gave up on schedule
and deleted its temporary file, so only the target is left. Questions: when
would a reader that closes after 1.6 seconds be noticed? On Linux, what would
step 1 print, and why? Why must the helper delete the temporary file it created
when it gives up, but never a `temporary` file that already existed?

**b) An interrupted build cleans up after itself.**

Pretend a build of version `V` was killed during its model stage: write the
`"running"` status it would have left (this replaces the demo's build status,
and the next build writes a new one), a 1 MiB stand-in for its candidate, and a
half-written pointer. Then build.

```bash
V=20261020T120000_0badc0de
cat > data/demo/state/warehouse_status.json <<EOF
{"status": "running", "stage": "models", "version": "$V", "started_at": "2026-10-20T12:00:00+00:00"}
EOF
head -c 1048576 /dev/zero > "data/demo/warehouse/builds/$V.duckdb"
echo '{}' > "data/demo/warehouse/.$V.pointer.tmp"
$PY -m ridequeues.cli --data-dir data/demo build
```

```text
… WARNING Build 20261020T120000_0badc0de was interrupted during models; removed its unpublished files: builds/20261020T120000_0badc0de.duckdb (1048576 bytes), .20261020T120000_0badc0de.pointer.tmp (3 bytes)
… INFO dbt seed succeeded; artifacts: …\data\demo\warehouse\reports\20261022T185328_f8eedd08
… INFO dbt run succeeded; artifacts: …\data\demo\warehouse\reports\20261022T185328_f8eedd08
…\data\demo\warehouse\versions\20261022T185328_f8eedd08.duckdb
```

Check that both files are gone, and read the record:

```bash
ls data/demo/warehouse/builds/ "data/demo/warehouse/.$V.pointer.tmp"
$PY -c "import json; print(json.dumps(json.load(open('data/demo/state/warehouse_status.json'))['interrupted_build'], indent=2))"
```

```text
ls: cannot access 'data/demo/warehouse/.20261020T120000_0badc0de.pointer.tmp': No such file or directory
data/demo/warehouse/builds/:
{
  "version": "20261020T120000_0badc0de",
  "stage": "models",
  "started_at": "2026-10-20T12:00:00+00:00",
  "removed": [
    {
      "name": "builds/20261020T120000_0badc0de.duckdb",
      "bytes": 1048576
    },
    {
      "name": ".20261020T120000_0badc0de.pointer.tmp",
      "bytes": 3
    }
  ],
  "removed_bytes": 1048579,
  "kept": []
}
```

Now repeat the four commands that write the status and the two files and run
the build, with an uppercase version:

```bash
V=20261020T120000_0BADC0DE
# the same cat, head, echo and build commands as above
```

```text
… WARNING The previous build status says running, but '20261020T120000_0BADC0DE' is not a build version; nothing was removed
…
```

Both files are still there, and the new status has no `interrupted_build` key.
They are yours, so delete them by hand:

```bash
rm "data/demo/warehouse/builds/$V.duckdb" "data/demo/warehouse/.$V.pointer.tmp"
```

Questions: the 1 MiB file of zeros is not a DuckDB database, yet it was removed.
What does the self-clean prove about a file before removing it, and what does it
not check? Windows file names ignore case, so the uppercase name would reach the
same file as a lowercase one: why refuse it anyway? What would a second `build`
straight after the first one remove, and why?

**c) Pause, defer, resume.**

```bash
$PY -m ridequeues.cli --data-dir data/demo pause-builds --minutes 10 --reason walkthrough
```

```text
{
  "paused": {
    "id": "54faa32e…",
    "reason": "walkthrough",
    "created_by": "pause-builds",
    "created_at": "2026-10-22T18:54:55.424407+00:00",
    "expires_at": "2026-10-22T19:04:55.424407+00:00"
  },
  "replaced": null
}
```

`status` now shows the pause next to the last recorded build:

```bash
$PY -m ridequeues.cli --data-dir data/demo status
```

```text
{
  …
  "build": {
    "status": "succeeded",
    "stage": "published",
    "version": "20261022T185414_e61df991",
    "started_at": "2026-10-22T18:54:14.882889+00:00",
    "completed_at": "2026-10-22T18:54:34.429569+00:00"
  },
  "build_pause": {
    "id": "54faa32e…",
    "reason": "walkthrough",
    …
    "expires_at": "2026-10-22T19:04:55.424407+00:00"
  }
}
```

Run one model-worker cycle, then read its job record:

```bash
$PY -m ridequeues.cli --data-dir data/demo model-watch --once
cat data/demo/state/job-models.json
```

```text
… INFO Periodic models job deferred: Builds are paused by pause-builds until 2026-10-22 19:04 UTC: walkthrough
{
  "name": "models",
  "status": "deferred",
  …
  "result": {
    "quality_checked": false,
    "quality_checked_at": null,
    "deferred": "Builds are paused by pause-builds until 2026-10-22 19:04 UTC: walkthrough"
  },
  "error": null,
  …
  "elapsed_seconds": 0.016
}
```

There is no `last_success_at`: the demo's model worker has never succeeded, and
a deferred cycle does not count as a success. A manual build runs anyway, with a
warning:

```bash
$PY -m ridequeues.cli --data-dir data/demo build
```

```text
… WARNING Automatic builds are paused by pause-builds until 2026-10-22 19:04 UTC: walkthrough. This build was started by hand and runs anyway.
… INFO dbt seed succeeded; …
… INFO dbt run succeeded; …
…\data\demo\warehouse\versions\20261022T185508_25ccacf7.duckdb
```

Resume, and check:

```bash
$PY -m ridequeues.cli --data-dir data/demo resume-builds
$PY -m ridequeues.cli --data-dir data/demo status
```

```text
{
  "resumed": true,
  "removed": {
    "id": "54faa32e…",
    "reason": "walkthrough",
    …
  }
}
{
  …
  "build": {
    "status": "succeeded",
    "stage": "published",
    "version": "20261022T185508_25ccacf7",
    …
  },
  "build_pause": null
}
```

Questions: the deferred cycle took 16 ms. Which of the two pause checks stopped
it, and why is it useful that this check comes before `writer.lock`? What does
Data health's "Last successful run" column now show for Models, and why is that
better than counting the cycle as a success? If you ran `model-watch --once`
again now, how many builds would it run, and why?

**d) Cleanup waits for a running build.**

Make an old report copy as in exercise B8a, and preview it:

```bash
OLDV=$(date -u -d '20 days ago' +%Y%m%dT%H%M%S)_0badc0de
cp -r "$(ls -d data/demo/warehouse/reports/* | head -1)" "data/demo/warehouse/reports/$OLDV"
find "data/demo/warehouse/reports/$OLDV" -exec touch -d '20 days ago' {} +
$PY -m ridequeues.cli --data-dir data/demo cleanup-preview
```

```text
{
  "directory": "…\\data\\demo\\cleanup\\20261022T185702Z-619ff0",
  "manifest": "…\\data\\demo\\cleanup\\20261022T185702Z-619ff0\\manifest.json",
  "digest": "54afb38ee80d8f06a44b6b08154e99a6af68a7780148bb7713e1234549a8a869",
  "targets": 1,
  "bytes": 2151056
}
```

Now stand in for a running build: a one-line Python program that holds
`writer.lock` for 30 seconds, in the background. Keep the `lock =`. Without a
name, Python frees the lock object as soon as `acquire()` returns, and freeing it
releases the lock: a first try at this exercise did exactly that, and cleanup
never waited.

```bash
M=data/demo/cleanup/20261022T185702Z-619ff0/manifest.json   # use your own
D=54afb38ee80d8f06a44b6b08154e99a6af68a7780148bb7713e1234549a8a869   # and your digest
HOLD="import time; from filelock import FileLock; lock = FileLock('data/demo/warehouse/writer.lock'); lock.acquire(); time.sleep(30)"
$PY -c "$HOLD" &
sleep 2
$PY -m ridequeues.cli --data-dir data/demo cleanup-apply --manifest $M --confirm $D
```

```text
… INFO Automatic builds are paused by cleanup-apply pid 47076 until 2026-10-22 19:12 UTC: cleanup-apply of manifest 54afb38ee80d
… INFO A build is running (version 20261022T185508_25ccacf7, stage published, started 2026-10-22T18:55:08.844090+00:00). Automatic builds are paused, so no new one will start. Waiting up to 90 minutes (until 2026-10-22 20:27 UTC) for it to finish; Ctrl-C stops cleanup safely and nothing is deleted while waiting.
… INFO The build finished after 28 seconds; cleanup continues
… INFO Cleanup removed its build pause; automatic builds may start again
{
  "deleted": 1,
  "partial": 0,
  "skipped": 0,
  "failed": 0,
  "deleted_bytes": 2151056,
  "result": "data\\demo\\cleanup\\20261022T185702Z-619ff0\\result.json",
  "run": "complete",
  "lock_wait_seconds": 27.6
}
```

The start of `result.json` records the same wait and how builds were paused:

```bash
head -6 "${M%manifest.json}result.json"
```

```text
{
  "digest": "54afb38e…",
  "applied_at": "2026-10-22T18:57:11.741480+00:00",
  "status": "complete",
  "lock_wait_seconds": 27.6,
  "build_pause": "held",
```

Repeat with `--wait-minutes 0`. The copy is gone, so make a new one first (the
same `OLDV`, `cp` and `find` lines), preview it, set `M` and `D` from the new
preview, and start the holder again:

```bash
$PY -c "$HOLD" &
sleep 2
$PY -m ridequeues.cli --data-dir data/demo cleanup-apply --manifest $M --confirm $D --wait-minutes 0
```

```text
… INFO Automatic builds are paused by cleanup-apply pid 59208 until 2026-10-22 19:12 UTC: cleanup-apply of manifest b19d8626bd31
… INFO Cleanup removed its build pause; automatic builds may start again
{
  "deleted": 0,
  "partial": 0,
  "skipped": 1,
  "failed": 0,
  "deleted_bytes": 0,
  "result": "…\\result.json",
  "run": "stopped",
  "lock_wait_seconds": 0.0,
  "reason": "a build holds the writer lock; cleanup stopped"
}
```

It exits 1 at once, as cleanup did before this change. The copy is still there:
once the holder has finished, preview again and apply the new manifest to
remove it (`"deleted": 1`, `"run": "complete"`, `"lock_wait_seconds": 0.0`).

Questions: the wait message named build `20261022T185508_25ccacf7` at stage
`published`, which had finished minutes earlier. Where did cleanup read that,
and what told it a build was running? With `--wait-minutes 0`, `result.json`
still says `"build_pause": "held"`: when did cleanup take that pause, and when
did it remove it? If cleanup were killed while waiting, what would keep builds
paused, and for how long?

**e) A restart rehearsal without a service.**

With the same 30-second holder standing in for a build (`HOLD` as in exercise
d), rehearse step 1 of the safe restart:

```bash
$PY -c "$HOLD" &
sleep 2
$PY -m ridequeues.cli --data-dir data/demo pause-builds --minutes 5 --reason rehearsal --wait
$PY -m ridequeues.cli --data-dir data/demo resume-builds
```

```text
… INFO A build is running (version 20261022T185508_25ccacf7, stage published, started 2026-10-22T18:55:08.844090+00:00); builds are paused, so no new one will start. Waiting until it finishes or the pause ends at 2026-10-22 19:03 UTC
… INFO No build is running; you can stop the service now
{
  "paused": {
    "id": "db09b7cf…",
    "reason": "rehearsal",
    "created_by": "pause-builds",
    "created_at": "2026-10-22T18:58:39.207597+00:00",
    "expires_at": "2026-10-22T19:03:39.207597+00:00"
  },
  "replaced": null,
  "build_running": false,
  "waited_seconds": 27.6
}
{
  "resumed": true,
  "removed": {
    "id": "db09b7cf…",
    "reason": "rehearsal",
    …
  }
}
```

Questions: why does `--wait` give up when the pause ends instead of waiting
longer? The status file said `succeeded` the whole time: had `--wait` read it
instead of the lock, what would it have printed here, and what would it do after
a killed build? In the real procedure, if step 1 exits 1 and you stop the
service anyway, what is lost and what cleans up afterwards?
