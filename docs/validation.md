# Validation record

Validated September 10, 2026 on Windows with Python 3.12.14, DuckDB 1.5.5,
and Java 17/PySpark 3.5.9. The app is running locally under the installed
current-user Windows sign-in task; no cloud account has been provisioned.
Later sections carry their own dates: module 1 (Azure backups, 2026-09-24 to
2026-09-27), [module 2](#module-2-repository-hygiene) (2026-09-29),
[module 3a](#module-3a-pyspark-lakehouse-built-2026-10-22-not-rolled-out)
(2026-10-22, not rolled out),
[module 3b](#module-3b-pyspark-lakehouse-built-2026-10-23-not-rolled-out)
(2026-10-23, not rolled out) and
[module 3c-B](#module-3c-b-json-evidence-in-bronze-built-2026-10-23-not-rolled-out)
(2026-10-23, not rolled out).

**Update, 2026-10-24:** the module 2 follow-ups were
[rolled out](#rollout-newly-verified-2026-10-24), and module 3's live rollout
began: see module 3b's [live pilot](#the-live-pilot-newly-verified-2026-10-24)
and [live backfill](#the-live-backfill-newly-verified-2026-10-24).

| Check | Result |
| --- | --- |
| Full integration suite | 225 passed, no failures or skips, in 225.75 seconds. Two dependency deprecation warnings. |
| Backend coverage | 93% across 2,883 statements; dashboard rendering code excluded from this percentage. |
| Final targeted verification | 56 backup/dashboard/product tests passed after the last fixes. Together with the full run, 228 distinct tests passed; three new regression cases were added afterward. Browser checks cover actual downloads and rendered charts. |
| Static checks | Ruff lint/format and mypy pass; service typing checked for Windows and Linux. |
| Lockfile | Frozen dependency resolution checked offline; Spark extra installed. |
| Real PySpark | Java-backed transform and raw-to-silver-to-DuckDB roundtrip pass, including nullable values, conflicts, and immutable raw bytes. |
| Windows process recovery | Five real tests cover normal shutdown, worker exit with live descendants, supervisor crashes before/after assignment, and assignment failure. File locks release and unrelated processes remain alive. |
| Managed service | Dashboard 8501 and API 8502 respond; Windows task is Running, with five failure restarts at one-minute intervals. Launcher propagates nonzero child exit codes. |
| Browser | Edge desktop and 390px mobile checks pass with no application/JavaScript errors or horizontal overflow. Comprehensive preview checks covered maps and actual weekly-report downloads; managed 8501 checks covered live/unknown/empty feeds, the 141-park directory, planner, and final scheduled-job outcomes. |
| Read-only API | Live endpoints return 141 parks, 69 North American parks, unknown values, observations/metrics, current horizons and evaluation; authentication/filter/bounds tests pass. |
| Source evidence | All nine original discovery response hashes still match. No configured private contact was found in publishable source/docs/tests. |

## Live collection and publication

Global cycle `3d0e3c1ed66d459296ba5c600b651692` completed at 07:50 UTC with
**141 expected, 141 attempted, 141 successful, zero failures**. Two feeds supply
unknown values; 15 successfully return no rides. Neither case is mislabeled as a
request failure or fabricated queue measurement. Subsequent managed cycles are
collecting the same global registry.

After the final managed restart, cycle `682b5cefad4f42d98df962194d8b9f9f`
completed at 08:28 UTC with all 141 parks successful and zero failures. Dashboard
and API health checks passed; the latest enrichment refresh cleared the earlier
transient SQLite lock error. Two geography-inconsistent schedule matches remain
explicitly unverified. See `artifacts/final-service-health.json`.

Validated publication `20260910T075055_6f462516` completed in 43.3 seconds with
83 successful dbt tasks, zero warnings/errors. Its warm successor
`20260910T075259_08cf965e` published in 27.6 seconds, processing 123 new source files
and 2,135 new rows without rebuilding hourly historical marts. All 43 compiled
quality queries also passed against that immutable successor. The earlier warm
baseline was 166 seconds; this measured refresh is about six times faster. This is
a local workload comparison, not a hosting SLA.

The managed model worker then independently passed its quality gate and published
`20260910T080649_ab9da394`: 479,401 raw poll/ride rows, 446,497 distinct facts,
4,590 current ride entries, and 141 parks. Every live fact is non-demo. Publication
counts continue increasing as the worker runs.

Enrichment includes **917,064 weather rows across 141 parks**: 839,232 ERA5 hourly
records from January 1 through September 5, plus 77,832 forecast/recent-hour rows.
A reviewed Epic Universe longitude sign correction is recorded in the registry
audit, retaining the original value and supporting provider evidence. Published
schedules are matched conservatively; inconsistent dates remain flagged and do
not constrain a plan. Unsupported holidays and unmatched/geographically
inconsistent schedules remain explicit.

Live history currently supports persistence forecasts. Seasonal/adaptive estimates
require more comparable historical days; the pipeline does not manufacture that
support from weather or daily park summaries. The attributed historical import
contains 210 daily park summaries across seven parks, August 10 through September 9.
See [historical data](historical_data.md) for source and coverage boundaries.

## Backup and recovery evidence

The initial archive restored all 55,005 files to a separate directory and rebuilt a
queryable warehouse containing 440,243 raw observations and 410,323 distinct readings.
The restored database is separate from the live service.

The newer managed backup `ridequeues-20260910T080612_daa3cbf5.zip` completed and
verified in 246.4 seconds. It contains 61,034 files, 677 MiB uncompressed and 156.7 MiB
compressed. Its mutable state was snapshotted before the immutable manifest. A
separate coherence check verified SQLite integrity and all 282 park/weather-kind
cache groups against the archived raw files, including 839,232 reanalysis rows.
See `artifacts/backup-coherence-check.json`.

Two concurrency regressions cover state/cursor advancement after the manifest
cutoff and enrichment writes while an online SQLite snapshot is still copying.
The final small-page SQLite backup fix passed the 38-test backup/enrichment/registry
suite. Original raw files are never replaced by backup or restore. `.env` is
excluded.

### Incremental Azure backups (module 1, rolled out 2026-09-24 to 2026-09-27)

Terraform created 11 resources in the `RideLens` subscription (storage account
`ridequeues<suffix>`, westus2, LRS; service principal `ridequeues-backup`; $5
budget). CI passed `test`, `azure` (Azurite) and `terraform`; `spark` has its
known pre-existing failure.

| Step | Result |
| --- | --- |
| Base import (`ridequeues-20260924T203143_f9d200a3.zip`) | 4,775,774,305 bytes, 2,404,345 evidence files; verify, upload and confirm in 7.5 min; Azure size identical. Its manifest blob is 628 MB |
| Old full archives | 15 archives (30.2 GB) deleted locally after the base was confirmed |
| First incremental (manual) | 69,773 new files; evidence 130.5 MB, state 38.9 MB; 82.2 min, mostly one-time hashing of the base's files |
| Second incremental (manual) | 9,210 new files; 34.6 min; nothing pending |
| Unattended daily runs (`backup-watch`, service principal) | 2026-09-26: 109,669 files, 85 min; 2026-09-27: 102 min. Both overlapped the restore check below; `pending_uploads` 0 |
| Faster scan (2026-09-27) | Directory-listing scan of 2,718,264 files in 2.0 min, down from ~25 min; sizes and times identical to the ledger for all 2,592,997 recorded files |
| Azure contents (2026-09-26) | 5.95 GB: evidence 5.15 GB, manifests 0.68 GB, state 0.12 GB |

**Recovery test.** `ridequeues restore-remote` into an empty directory took
207 min: every archive downloaded (about 3 min) and verified, then ~2.5 million
files written. Building the warehouse from the restored copy succeeded in
1,592 min (26.5 h), almost all of it compacting every raw file at once; the dbt
seed and run took about 7 min. Up to the restored data's last reading
(2026-09-25 08:01:01 UTC), `raw_wait_times` matched the live warehouse exactly:
19,499,623 rows, 4,936 rides, 126 parks. The only differences were 23 polls
(855 readings) from the final 52 seconds whose audit-log rows postdated the
backup's scan, so the complete-poll models excluded them; they are in the next
day's archive.

## Module 2: repository hygiene

Built on branch `module-2-hygiene` from 2026-09-28 to 2026-09-29; see the
[walkthrough](hygiene_walkthrough.md). Results below are labelled:

- **Newly verified**: checked on the date and commit given.
- **Historical**: an earlier read-only observation of the live checkout, kept
  for context and not re-measured.

### CI runs (newly verified, 2026-09-29)

| Stage | Run | Commit | Result |
| --- | --- | --- | --- |
| A, before the Spark fix | `36605215385` | `44cc016` | Failed as intended. `test`, `azure` (Azurite tests passed) and `terraform` succeeded. `spark` failed the two export tests: `test_spark_export_roundtrip` (timestamp read back without a time zone) and `test_spark_export_writes_utc_microsecond_instants` (INT96, read as `timestamp[ns]`). `test_spark_dedup_scrubbing_and_flags` passed |
| A, after the fix | `36630379005` | `dba1759` | All four jobs succeeded; `spark` ran and passed all 3 Spark tests |
| B | `36665167885` | `1d21de9` | All four jobs succeeded; `test` job 314 passed, 8 skipped |
| C (branch head) | `36667370399` | `9785d20` | All four jobs succeeded. `test` 317 passed, 8 skipped, including the page-structure test against the Linux demo. `spark` on Java 17.0.20.1: 3 passed. `azure`: 6 passed against Azurite |

The `test` job's 8 skips at `9785d20` are expected: the Azure and Spark
imports (each runs in its own job), the Windows 8.3 short-name cleanup test, and
five Windows kernel-job service tests. The `spark` and `azure` jobs set
`RQ_REQUIRE`, so a missing requirement there fails instead of skipping. The
fix writes Spark Parquet timestamps as `TIMESTAMP_MICROS` (`553abb3`).

### Local Windows checks (newly verified, 2026-09-29, `9785d20`)

Run in the worktree with Python 3.12.14, DuckDB 1.5.5, PySpark 3.5.9 and
Java 17 (Temurin JRE 17.0.18). The temp directory is on C: and the worktree
on D:.

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 114 files formatted, no mypy issues in 58 source files |
| Full suite (`pytest -rs`) | 328 passed, 3 skipped, 1 failed, in 206 seconds |
| Skips | The three Azurite tests in `tests/test_backup_azure.py`: Azurite was not running locally. The `azure` CI job runs them |
| Failure | `test_spark_dedup_scrubbing_and_flags`: a known Windows-only Spark failure, below |
| Demo dbt tests (`ridequeues --data-dir data/demo test`) | 83 tasks: 81 passed, 2 intentional warnings (`warn_collection_gaps` 6 rows, `warn_source_anomalies` 8 rows), no errors |
| Cleanup and logging tests | All 38 in `tests/test_cleanup.py`, both in `tests/test_logging_setup.py`, and the three collector log-level tests in `tests/test_ingestion.py` passed |

**Windows Arrow path on Java 17.** On Windows the Spark export writes through
Arrow on the driver instead of Spark's file writer. Both export tests passed
there: first at `553abb3` with a portable Temurin 17.0.20.1, and again in the
suite above.

**Windows-only Spark caveat.** `test_spark_dedup_scrubbing_and_flags` fails on
this PC with `java.net.SocketException: Connection reset` between the JVM and
its Python worker during a shuffle. It reproduced twice at `553abb3` and again
at `9785d20`. The same stack appears in the Java 25 baseline taken before any
change, and the test does not use the export code, so this module did not cause
it. It passes on Linux in every CI run above, which is the authoritative check.

**Cross-drive dashboard fixtures.** Before stage A, two dashboard workflow tests
errored when the temp directory and the worktree were on different drives (a
hard link cannot cross drives). From `a8bfa9e` the fixture copies instead, and
both tests pass with the temp directory on C:, without `--basetemp`. Baseline at
`5129b71`: 271 passed, 3 skipped, 1 failed (Spark on Java 25), 2 errors.

### Cleanup safety review (newly verified, 2026-09-29)

A review of the first working cleanup (`8220fcd` to `892d73c`) found a critical
bug before cleanup ever ran against live data: a case-variant or 8.3 short-name
nomination such as `--path data/BACKUPS` passed the protected-dataset check and
would have listed every local backup archive as a target. Fixed in `757ff24`
and `b9aadf2` (case-insensitive comparison; a nominated path must be its own
canonical form). The same review made cleanup yield the writer lock so a
waiting build wins (`b927307`), revalidated every target against its rule
during apply (`a356f81`), recorded apply progress from the start (`4e4bd98`),
and deleted only verified entries (`a306d37`). Each fix has a regression test
among the 38 above. Details are in walkthrough part B7.

### Dashboard structure (newly verified, 2026-09-29)

The ten pages moved from `dashboard/app.py` and `dashboard/workspaces.py` into
one module per page plus shared panel modules. The page-structure test, whose
record (`tests/fixtures/dashboard_structure.json`) was captured before the first
move in `451ca1c`, passes at `9785d20` locally and in CI. All 30 moved functions
are byte-identical to their text at `451ca1c`. The user clicked through all ten
pages on the worktree demo and approved the result.

### Historical observations (2026-09-28)

These come from read-only scans of the main checkout and are not re-measured
here:

- **Disk inventory:** `data/live` held 94.41 GB of logical file sizes. Cleanup
  candidates were six older build files (17.34 GB), reports older than 14 days
  (about 3.1 GB of 6.70 GB), and twelve `.before-*` restart log copies (371 MB).
  Walkthrough part B1 has the full table.
- **Log volume:** the active `service.stderr.log` grew 31.2 MB in about 1.3 days,
  roughly 24 MB a day. Per-park success results (74.3%) and httpx request lines
  (24.3%) duplicated records already kept elsewhere. The estimate after the
  change is 0.3 to 0.5 MB a day.

### Rollout

Newly verified on 2026-09-30. PR #1 merged as `333a0ac` (head `cefd921`, all
checks green). The rollback point is `b897649`.

- **Service restart.** The restart waited for the running build to finish, then
  stopped the service at 06:49:38Z, fast-forwarded the main checkout from
  `b897649` to `333a0ac` (no dependency changes, so no sync), and started the
  scheduled task at 06:49:47Z.
- **Checks after restart:**
  - The dashboard health endpoint answered after about 10 seconds.
  - The service, Streamlit, collector, model, enrichment, backup and API
    processes were all running.
  - All ten pages rendered with no exceptions or errors. This was checked
    against a hard-linked copy of the live publication, so the live data was
    not written to.
  - The first `cycle_complete` came at 06:55:19Z with 141 of 141 parks, and the
    next publication, `20260930T064947_dd08159c`, came at 07:22:55Z.
- **Build interrupted by the restart.** The model worker started build
  `20260930T064939_dcb1d67a` one second after the status check, and the stop
  killed it. That left a 7.9 GB unpublished file in `builds/`. No published
  version was affected, and cleanup lists the file as a leftover.
- **Build that failed just before the restart.** The daily fully tested build
  `20260930T062439_43a9f004` failed on the known `assert_forecast_valid`
  issue: dbt reported 75 passes, 2 warnings and 1 error. The fast builds kept
  publishing, and the separate forecast repair owns this failure.
- **Early log growth.** `service.stderr.log` grew 1,085 bytes in the first 33
  minutes, about 47 KB a day, compared with about 24 MB a day before. It
  contained 0 per-park result lines, 0 `HTTP Request:` lines, and no warnings or
  errors. A 24-hour measurement is still to be recorded.
- **First live cleanup.**
  - Holds were added for the forecast failure reports `20260928T211942_e975d733`
    and `20260930T062439_43a9f004`.
  - D: had 415,256,780,800 bytes free at 06:52:38Z.
  - Preview `20260930T065238Z-476f26` has digest
    `6698f11b4731f0b308f77a57d03a36e09637392b07c4c48204e4d9d4a085e339` and
    lists 1,700 targets totalling 28.9 GB of logical bytes:
    - 6 build leftovers, 25.3 GB;
    - 1,688 reports older than 14 days, 3.5 GB (one of them records dbt
      failures);
    - 6 restart log copies, 0.11 GB.
  - The preview found 9 protected versions and took about 50 seconds.
  - **Not applied yet.** Deletion waits for the user to approve this exact
    digest. The result counts and free space after deletion will be recorded
    then.

#### Update, 2026-10-03

- **Measured log growth.** From the restart on 2026-09-30 at 06:49:47Z until
  the PC shut down at 02:49Z on 2026-10-01 (20.0 hours), `service.stderr.log`
  grew 249,347 bytes, about 0.3 MB a day. That is inside the 0.3 to 0.5 MB
  estimate and about 80 times below the earlier 24 MB a day.
  - It contained 0 `HTTP Request:` lines.
  - Its 8 per-park lines were all WARNING records for failed parks, as designed.
  - Most of the bytes are the traceback from the fully tested build's known
    `assert_forecast_valid` failure, which repeats about every 90 minutes.
- **First live cleanup: partly applied.** The earlier previews expired
  unapplied. On 2026-10-03 the user approved applying the cleanup rules.
  - Preview `20261003T071028Z-50c5a6` (digest `699658b1…`) was applied at
    08:19:53Z in the gap between two build cycles.
  - It deleted **8 build leftovers (42,100,933,694 bytes)** and 13 reports
    (25,868,653 bytes). It then stopped as designed when the next build
    requested `writer.lock`, with `result.json` status `stopped` and 2,255
    targets skipped.
  - D: free space went from 298.7 GB to 340.5 GB.
- **Still not applied:** 2,256 reports older than 14 days (about 4.8 GB) and 6
  restart log copies (0.1 GB).
- **Why the cleanup could not finish against the running service.** The model
  worker waits only about one second between build cycles, and each cycle takes
  60 to 90 minutes. Verifying and deleting one report takes about 200 ms (88
  small files), so a five-second batch removes about 25 reports. At one batch
  per cycle the remaining reports would take days.
- **Service outage caused by the cleanup driver (2026-10-03, 09:18:51Z to
  09:55:31Z, 37 minutes).**
  - To time the gap, a scratch driver script read `state/job-models.json` every
    20 ms. It was not part of the repository.
  - On Windows, `os.replace` fails while another process has the destination
    open. The model worker's `_save` raised `PermissionError`, the worker exited
    with code 1, and the supervisor stopped the whole service.
  - The driver was stopped and the service restarted through the scheduled
    task. The dashboard answered at 09:56:21Z with all workers running and a new
    build started.
  - No published data was affected. Collection missed about seven five-minute
    cycles.
  - A later attempt to run the remaining cleanup while the service was down was
    blocked by the session's safety check and was not pursued.
- **Earlier interruptions.** Two PC shutdowns (2026-10-01 02:49Z and about
  17:44Z) each interrupted a build and left a leftover file, like the restart on
  2026-09-30. All were removed by the cleanup above.

#### Cleanup completed, 2026-10-03

- The owner stopped the service, ran `cleanup-preview`
  (`20261003T190834Z-8175e2`, digest `a8f6d2c1…`), reviewed the summary, and ran
  `cleanup-apply` at 20:34:00Z.
- The run finished `complete`: **2,327 reports (4,866,690,830 bytes) and 8
  restart log copies (197,278,900 bytes) deleted**, with 0 skipped, 0 partial
  and 0 failed.
- Reports on disk went from about 3,370 to 1,071.
- Together with the 08:19Z batch, the first cleanup removed 8 build leftovers,
  2,340 reports and 8 log copies, about 47.2 GB in total.
- The service was restarted through the scheduled task. At 02:10Z on 2026-10-04
  the dashboard answered, all seven processes were running, and 62 collection
  cycles had completed.
- One new leftover remains: stopping the service interrupted build
  `20261003T182855_39e5cb0b` (about 8 GB). The preview protected it because its
  stale build status still said "running". A later cleanup will list it.

### Module 2 follow-ups (built 2026-10-22, not rolled out)

Built on branch `module-2-followups` on 2026-10-22, from `main` at `e4483a9`, to
fix the four problems the rollout found: status writes that a reader can make
fail (F1), interrupted-build leftovers (F2), cleanup starved by back-to-back
builds (F3) and the restart race (F4). See
[walkthrough part D](hygiene_walkthrough.md#part-d-rollout-follow-ups). Nothing
has been merged or rolled out, and nothing in `data/live` was changed.

**Update, 2026-10-24:** merged as PR #6 on 2026-10-23 and rolled out on
2026-10-24: see [Rollout](#rollout-newly-verified-2026-10-24) and
[Cleanup of the older leftovers](#cleanup-of-the-older-leftovers-newly-verified-2026-10-24)
below. The sections dated 2026-10-22 are kept as they were.

#### Local Windows checks (newly verified, 2026-10-22, `d75e8b1`)

`d75e8b1` is the branch's last code commit; the documentation commit follows it.
Run in the worktree with Python 3.12.14, DuckDB 1.5.5, filelock 3.32.6, PySpark
3.5.9 and Java 17 (Temurin JRE 17.0.18), with `PYSPARK_PYTHON` and
`PYSPARK_DRIVER_PYTHON` set to the worktree's Python.

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 122 files formatted, no mypy issues in 61 source files |
| Full suite (`pytest -rs`) | 395 passed, 3 skipped, 0 failed, in 269 seconds |
| Skips | The three Azurite tests in `tests/test_backup_azure.py`: Azurite was not running locally. The `azure` CI job runs them |
| Spark | All 3 Spark tests passed, including `test_spark_dedup_scrubbing_and_flags`, the Windows-only failure recorded on 2026-09-29. Diagnostics on 2026-10-22 found that without `PYSPARK_PYTHON` the Python workers can start the Windows Store `python` stub; this run did not retest without it |
| New tests | 64: 48 in the new `tests/test_atomic_files.py`, `tests/test_build_resilience.py` and `tests/test_build_pause.py`, and 16 added to `tests/test_operations.py` (5), `tests/test_cleanup.py` (8), `tests/test_cli.py` (2) and `tests/test_dashboard.py` (1). All passed |
| Demo dbt tests (`ridequeues --data-dir data/demo test`) | 83 tasks: 81 passed, 2 intentional warnings (`warn_collection_gaps` 6 rows, `warn_source_anomalies` 8 rows), no errors: the same as the 2026-09-29 baseline |
| Walkthrough exercise D6a (sharing violation) | Plain `os.replace` over an open file raised `PermissionError: [WinError 5] Access is denied`. `write_text_atomic` succeeded after 0.75 s when the reader closed at 0.5 s (its next scheduled attempt), and gave up after 5.00 s against a 10-second reader, leaving no temporary file |
| D6b (interrupted build) | The next demo build removed the fake candidate (1,048,576 bytes) and pointer (3 bytes), logged the WARNING, and recorded `interrupted_build` with `removed_bytes` 1,048,579. With an uppercase version it logged "is not a build version; nothing was removed", removed nothing and recorded no `interrupted_build` |
| D6c (pause, defer, resume) | `model-watch --once` recorded `"deferred"` in 0.016 s, with no `last_success_at`. The manual `build` logged "started by hand and runs anyway" and published. `resume-builds` removed the pause; `status` then showed `"build_pause": null` |
| D6d (cleanup waits) | With a 30-second `writer.lock` holder, `cleanup-apply` announced the wait, waited 27.6 s, deleted the old report copy and finished `complete`, with `"build_pause": "held"` in `result.json`. With `--wait-minutes 0` it stopped at once (`run` `stopped`, exit 1, "a build holds the writer lock; cleanup stopped"); a new preview and apply then removed that copy |
| D6e (restart rehearsal) | `pause-builds --minutes 5 --wait` waited 27.6 s for the holder, then printed `"build_running": false` and exited 0; `resume-builds` removed the pause |
| Dashboard tests after the exercises | All 38 in `tests/test_dashboard.py` passed against the demo as the exercises left it |

The first attempt at D6d used a holder that did not keep a reference to its
`FileLock`. Python freed the lock object at once, which released the lock, so
cleanup found the lock free and recorded `lock_wait_seconds` 0.0. The
walkthrough's holder keeps the reference and explains why.

Commits on the branch (`git log --oneline e4483a9..d75e8b1`):

| Commit | Item | Change |
| --- | --- | --- |
| `8bc78d6` | All | Design and plan |
| `47aff31` | F1 | Retry Windows status replaces; a status write never stops a worker |
| `e332b81` | F2 | The next build removes an interrupted build's own candidate |
| `58aa264` | F3, F4 | An expiring build pause with `pause-builds` (including `--wait`) and `resume-builds` |
| `b3dcd4c` | F3 | Automatic builds defer while builds are paused |
| `d75e8b1` | F3 | `cleanup-apply` pauses automatic builds and waits for a running build |

#### Review fixes (newly verified, 2026-10-22, `f961e05`)

A code review of the branch after `ef4602c` reported five minor findings and no
safety problem. Four changed behavior and were fixed test-first; the fifth
asked for missing tests. Same environment as above.

| Commit | Item | Finding and fix |
| --- | --- | --- |
| `a75f540` | F3 | A wait for a running build that ran out recorded `lock_wait_seconds` 0.0. The wait is now recorded either way |
| `e260d2a` | F2, F3 | Tests for three fail-safe paths: an error in the self-clean still lets the build publish; cleanup carries on with `build_pause` "not paused: …" when the marker cannot be written; cleanup renews its pause and logs progress while it waits. Each test was checked by breaking its path and watching it fail |
| `f7670a7` | F1 | The model worker re-read `job-models.json` every cycle, so after a lost save it re-ran the tested build, and a deferred cycle copied the file's older quality time over the newer one. It now keeps its last result in memory (D4) |
| `cba051f` | F2 | A build killed during publication left `.<version>.canonical.tmp` (a partial copy of the database), because its database already sat in `versions/` and counted as retained. These two temporary files now ignore "retained publication" (D19). A new test kills a stub build during its mirror copy |
| `f961e05` | F3 | A pause that cleanup borrowed could run out mid-run. Cleanup now takes its own lease when a borrowed pause runs out, and leaves builds resumed when it is removed early (D14) |

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 122 files formatted, no mypy issues in 61 source files |
| Full suite (`pytest -rs`) | 407 passed, 3 skipped (the same Azurite tests), 0 failed, in 282 seconds |
| New tests | 12: 5 in `tests/test_build_resilience.py`, 4 in `tests/test_cleanup.py` and 3 in `tests/test_operations.py`; one existing assertion added to `test_apply_stops_when_a_build_outlasts_the_wait` |

The walkthrough exercises D6a to D6e were not repeated after these fixes.

#### Not verified

- **Linux CI.** The branch has not been pushed, so no CI run exists for it yet.
  The Windows-only file-sharing test skips there by design; every other new test
  must also pass on Linux.
- **The live rollout.** Merging, restarting the live service and the first safe
  restart all need the owner. Until the rollout, a process that reads
  `state/job-*.json` can still stop the live service.
- **Self-cleaning a real interrupted live build** (about 8 GB). Tested with a stub
  build killed by `Popen.kill` (a hard kill) during its model stage and during
  publication, and with exercise D6b's fake files.
- **The older live leftovers.** About 42 GB of interrupted-build files from
  2026-10-03, 2026-10-04 and 2026-10-19 were observed read-only in
  `data/live/warehouse/builds/` on 2026-10-22. They await a `cleanup-preview`,
  review and an approved `cleanup-apply` after rollout; the new self-clean only
  removes the most recent interrupted build's files.

#### Rollout (newly verified, 2026-10-24)

The follow-ups were merged as PR #6 on 2026-10-23. The rollout moved the main
checkout from `d5e5847` (the rollback point, PR #5's merge, so PR #5 was
already live) to `446e617`, which brought PR #6 live together with PRs #7 to
#12. It verifies the live items above; CI ran on each pull request.

- **Before the stop.** Builds had been paused since 00:01:50Z by suspending
  the model worker's processes, at the owner's request, because the running
  version had no `pause-builds` yet. The old workers do not honor a pause, so
  this restart accepted one interrupted build, as
  [safe restart](operations.md#safe-restart) allows for the first restart onto
  this version.
- **A `uv` outside the live `.venv`.** `uv 0.12.11` (with `uvx` and `uvw`) was
  copied from `.venv\Scripts` to `%USERPROFILE%\.local\bin`, which is on `PATH`.
- **Service restart.** The service was stopped with `deploy\stop-local.ps1` at
  06:22:51Z, and the checkout was fast-forwarded. `uv.lock` changed as expected
  for module 3a. A dry run first, then
  `uv sync --frozen --extra spark --extra azure`, installed the `spark` extra
  for the first time: `pyspark` 4.2.0, `py4j` 0.10.9.9, `delta-spark` 4.4.1,
  `chispa`, `prettytable` and `wcwidth`. It also moved `importlib-metadata` from
  9.0.1 to 8.7.1 and rebuilt the project. Nothing else changed. The scheduled
  task `RideQueues-04340012` was started, and the dashboard answered by
  06:23:47Z, about a minute after the stop.
- **Checks after restart:**
  - The service, Streamlit, collector, model, enrichment, backup and API
    processes were all running.
  - The dashboard's `/_stcore/health` returned `ok`, and the API's `/health`
    returned 200 on port 8502.
  - The first `cycle_complete` came at 06:28:23Z with 140 successes and 0
    failures.
  - `status` showed no pause, and build `20261024T062334_835d206d` running
    (compaction) from 06:23:34Z.
- **Self-cleaning a real interrupted build (F2).** The stop killed the
  suspended build `20261023T231011_8132d875` during its models stage. The new
  code's first build removed its unpublished database (13,961,277,440 bytes)
  and WAL (27,034,591 bytes). It recorded both under `interrupted_build` in
  `state/warehouse_status.json`, with nothing kept, and logged the WARNING.
- **Lakehouse setup (3a Section 11, step 2).** `ridequeues lakehouse setup`
  ran from the main checkout. It verified the three pinned jars (already in
  the per-user cache) and printed Java 17.0.18 (through `JAVA_HOME`), PySpark
  4.2.0, DuckDB 1.5.5 and `duckdb_delta` `45c4087`.

#### Cleanup of the older leftovers (newly verified, 2026-10-24)

- **Preview.** `cleanup-preview` ran at 06:24:17Z (`20261024T062417Z-003926`,
  digest `199f3b30…`). It listed 1,107 targets, 44,938,866,254 bytes in all:
  - 4 build leftovers (42,337,175,123 bytes): the interrupted builds of
    2026-10-03 and 2026-10-04, and two of 2026-10-19.
  - 14 restart log copies from 2026-09-25 to 2026-10-03 (232,574,356 bytes).
  - 1,089 reports from 2026-09-19 to 2026-10-04 (2,369,116,775 bytes).

  A parse of the manifest confirmed that every target lies under
  `warehouse/builds`, `warehouse/reports` or `artifacts`, and that none is the
  published or the running version.
- **Apply.** The owner approved the cleanup, and `cleanup-apply` started at
  06:26:04Z with `--wait-minutes 180` while the service ran. Its own build pause
  stopped the model worker from starting a new build. It found build
  `20261024T062334_835d206d` holding `writer.lock` and waited 5,401.5 seconds
  for it. That build published at 07:56:06Z (92 minutes, the first after about
  six paused hours). The deletion took about 9 minutes, and cleanup removed its
  pause at 08:05:17Z.
- **Result.** `run: complete`: 1,107 deleted (44,938,866,254 logical bytes),
  with 0 skipped, 0 partial and 0 failed. Free space on `D:` went from
  314.2 GB to 357.5 GB (43.3 GB, measured with the service running).
- **What remains.** `warehouse/builds/` holds no leftovers. New interrupted
  builds clean themselves up, and reports and restart log copies older than 14
  days wait for the next preview.

## Module 3a: PySpark lakehouse (built 2026-10-22, not rolled out)

Built test-first on branch `module-3-lakehouse` on 2026-10-22; see the
[walkthrough](lakehouse_walkthrough.md). Nothing is rolled out: the live
service runs none of it, no worker or schedule was added, and nothing below
read or wrote `data/live`. Every result here is newly verified on 2026-10-22.

**Update, 2026-10-24:** merged as PR #8 on 2026-10-23. Its live setup
(Section 11) ran on 2026-10-24, recorded with the module 2 follow-ups'
[rollout](#rollout-newly-verified-2026-10-24); its code runs on live data only
through part 3b's `--live` runs. The results below are unchanged.

### Local Windows checks (newly verified, 2026-10-22)

Run in the worktree at `8c9db7c` on the evening of 2026-10-22, Pacific time
(from 00:49 UTC on 2026-10-23, so run ids start `20261023T`); this record's
commit changes only documentation and the Dockerfile's default command.
Python 3.12.14, PySpark 4.2.0, delta-spark 4.4.1, DuckDB 1.5.5, chispa 0.12.0,
and Temurin JRE 17.0.18 through `JAVA_HOME` (the `java` on `PATH` is Java 25;
Spark starts `JAVA_HOME`'s). Spark ran at `local[2]` with a `2g` driver, with
`PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` set to the worktree's `.venv`
python, one Spark session at a time.

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 139 files formatted, no mypy issues in 68 source files |
| Whole suite, Spark included (`$PY -m pytest -rs`) | 441 passed, 3 skipped, 0 failed, in 574.9 seconds. Of the 444 tests, 69 carry the `spark` marker and 113 are lakehouse tests, including the comparisons of all five silver tables with dbt on the edge-case dataset and on a small generated demo (two days, two parks) |
| Skips | The three Azurite tests in `tests/test_backup_azure.py`: Azurite was not running locally. The `azure` CI job runs them |
| `lakehouse run` on the demo | Exit 0, `succeeded` in 181.5 seconds (bronze 128.7, silver 34.2); peak memory of the Spark process tree 2,789,842,944 bytes (2.6 GiB); no errors |
| `lakehouse status` | Exit 0 in 40 seconds; no lock holder; the newest run record is the run above |
| `lakehouse check` | Exit 0 in 34 seconds: `ok`, no problems; DuckDB read all eight tables with Spark's row counts |
| Branch | `git log --oneline main..HEAD`: 14 commits from `d36366a` to `8c9db7c`, then this record |

The demo was the worktree's own (`ridequeues demo --days 28`, seed 42, ending
2026-10-22 14:00 UTC): 1,742,492 raw rows in 44,864 polls, 4.4 MB of raw files.
The `run` produced:

| Table | Rows | Notes |
| --- | --- | --- |
| `bronze.wait_times` | 1,742,492 | 29 day queries, 2026-09-24 to 2026-10-22; 27 days sealed (to 2026-10-20) |
| `bronze.collection_log` | 44,864 | 29 day queries; 27 days sealed |
| `bronze.parks` | 8 | One query for the dataset |
| `bronze.park_registry` | none | No table: the demo has no registry files |
| `silver.parks` | 8 | |
| `silver.poll_log` | 44,864 | |
| `silver.wait_polls` | 1,742,492 | |
| `silver.complete_polls` | 44,822 | |
| `silver.wait_readings` | 871,380 | The demo's distinct-reading count in dbt (see the demonstration section below) |

On disk (from `status`): bronze 8.0 MB (6.3 MB of current table files), silver
46.5 MB (46.1 MB, of which `wait_readings` is 38.0 MB), checkpoints 0.8 MB,
seals and run records under 0.1 MB. Bronze stores `_source_row`, because Spark
4.2 offers `_metadata.row_index` for Parquet.

**Lockfile.** Against the branch's merge base with `main` (`e4483a9`),
`uv.lock` adds `delta-spark` 4.4.1, `chispa` 0.12.0, chispa's `prettytable`
3.18.0 and its `wcwidth` 0.9.3, and moves `pyspark` from 3.5.9 to 4.2.0 and
`importlib-metadata` from 9.0.1 to 8.7.1, because `delta-spark` requires at most
8.7.1 (`metricflow`, under dbt, also uses it). `py4j` does not change. The whole
suite above, which runs dbt builds, used 8.7.1. Spec Section 11's list of
expected lock changes was corrected to match.

**Dockerfile.** The optional `spark` target still ran the removed
`spark-export`; its default command is now `ridequeues lakehouse setup`. It was
not built.

### Final review fixes (newly verified, 2026-10-22)

A last review of the branch at `bf21725` reported ten findings (three major;
two pairs were the same problem). Each was checked against the code first, and
all were real: the tests written for them failed before their fix. They were
fixed test-first in eight commits, `b730a68` to `eb158ab`:

- Every lakehouse command but `setup` refuses a dataset without `demo.json`,
  because the default dataset (`RQ_DATA_DIR` or `data/live`) is the live one,
  and the hints `check` prints name the dataset with `--data-dir` (spec D21).
- Bronze gives Spark the raw folder as spelled on disk (`Path.resolve()`) and
  records it beside each table's checkpoints; a moved dataset is refused and
  `check` reports `raw_root_changed` (D22). Before the fix, a second run with
  the folder spelled in lower case ingested an open day's 3 rows and the small
  dataset's row again, and `check` saw nothing.
- Bronze refuses a day whose rows are in the table but whose checkpoint is gone,
  and `check` reports `duplicate_rows` on any day, sealed or not (D23). Before
  the fix, deleting a day's checkpoint and running bronze again exited 0 and
  doubled the day.
- A day is sealed only when every raw file with rows is in bronze, once: a file
  that lands while the day is being sealed keeps it open for the next run.
- `setup` installs DuckDB's `delta` extension and prints its version; `check`
  and the comparison only load it, with DuckDB's automatic installs off (D24).
- `status` marks a writer killed hard, and its `running` record, as stale.
- Every `check` problem code now fails a test when its branch is removed, and a
  day of 200 tiny files must land as exactly one data file: with Delta's
  optimized writes removed (a mutant run) it lands as two, and the test fails.
- The README's `uv sync` keeps the `azure` extra.

Run in the worktree at `eb158ab` on the evening of 2026-10-22, Pacific time (run
ids start `20261023T`), with the same versions and Spark settings as above; this
record's commit changes only documentation and a test's docstring. These results
replace the whole-suite count above.

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 140 files formatted, no mypy issues in 69 source files |
| Whole suite, Spark included (`$PY -m pytest -rs`) | 457 passed, 3 skipped, 0 failed, in 655.3 seconds. Of the 460 tests, 75 carry the `spark` marker and 129 are lakehouse tests |
| Skips | The same three Azurite tests in `tests/test_backup_azure.py` |
| `lakehouse setup` | Exit 0. The three jars and the extension were already present, so nothing was downloaded; it printed DuckDB 1.5.5 and `duckdb_delta` 45c4087 |
| `lakehouse bronze` on the demo, which had no lakehouse | Exit 0, `succeeded` in 142.2 seconds: 29 day queries for each busy dataset, 1,742,492 wait rows, 44,864 log rows and 8 parks; 27 days of each busy dataset sealed (to 2026-10-20) under the new ledger rule, none refused; peak memory 1,450,229,760 bytes (1.35 GiB). `_ckpt/b/wait_times/raw_root.json` holds `D:/Repos/RideQueues/.worktrees/module-3-lakehouse/data/demo/raw` |
| `lakehouse check` | Exit 0 in 27 seconds: `ok`, no problems; DuckDB, loading the installed extension only, counted each bronze table's rows as Spark did |
| `lakehouse status` | Exit 0 in 30 seconds: no writer, the last run not stale, one data file per day (29 for each busy table) |

The demo's lakehouse was then removed again, as the walkthrough starts without one.

### Not verified

- **Linux and Windows CI.** The branch has not been pushed, so neither the
  `spark` (Linux) and `spark-windows` jobs added in 3a nor the rest of CI has
  run on it.
- **Any live data.** Live durations, memory and disk are for 3b's pilot.
- WSL 2 (walkthrough appendix I was written but not run; WSL is not installed)
  and the Docker `spark` image (Docker is not installed).

## Module 3b: PySpark lakehouse (built 2026-10-23, not rolled out)

Built test-first on branch `module-3b-lakehouse`, stacked on
`module-3-lakehouse`, on 2026-10-23; see walkthrough
parts [F2](lakehouse_walkthrough.md#part-f2-ride-history),
[J](lakehouse_walkthrough.md#part-j-running-beside-the-live-service) and
[K](lakehouse_walkthrough.md#part-k-the-live-check). Nothing is rolled out: the
live service runs none of it, no worker or schedule was added, every `--live`
run refuses (PR #6 is not merged), and nothing below read or wrote `data/live`.
Every result here is newly verified on 2026-10-23.

**Update, 2026-10-24:** merged as PR #9 on 2026-10-23. PR #6 is merged and
live, so `--live` runs, and the live rollout began on 2026-10-24: the pilot,
the backfill and the first silver build are recorded at the end of this part.
The sections dated 2026-10-23 are kept as they were.

### Local Windows checks (newly verified, 2026-10-23)

Run in the worktree at `52aec1e` on 2026-10-23 from 09:05 to 10:25 UTC; this
record's commit changes only documentation and `.env.example`. Python 3.12.14,
PySpark 4.2.0, delta-spark 4.4.1, DuckDB 1.5.5, chispa 0.12.0, psutil 7.2.2,
and Temurin JRE 17.0.18 through `JAVA_HOME`. Spark ran at `local[2]` with a
`2g` driver, with `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` set to the
worktree's `.venv` python, one Spark session at a time. The live service ran
throughout, including its daily tested dbt build (09:12 to 09:33 UTC) and an
hourly `dbt run` (from 10:05 UTC).

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 152 files formatted, no mypy issues in 74 source files |
| Whole suite, Spark included (`$PY -m pytest -rs`) | 569 passed, 4 skipped, 0 failed, in 578.2 seconds, with two dependency deprecation warnings (Starlette's test client). Of the 573 tests, 146 carry the `spark` marker and 242 are lakehouse tests (before the review's fixes: see "Review fixes" for the run after them) |
| Skips | The three Azurite tests in `tests/test_backup_azure.py` (Azurite was not running; the `azure` CI job runs them) and `test_posix_fallback` in `tests/test_lakehouse_isolation.py`, which runs on Linux and macOS only |
| `lakehouse run --isolated --max-minutes 1`, on the demo with no lakehouse | Exit 3, `stopped`, in 63 seconds. The child landed three days of wait times, then stopped for memory pressure (exit 75): the live tested build had started at 09:12 UTC and available RAM fell below the 2 GB reserve. The parent waited 30 seconds, then `--max-minutes` ended the run |
| `lakehouse run --isolated`, 16 minutes later | Exit 0, `succeeded`, in 168.6 seconds: one child ran the other 62 units, peaking at 3,486 MB committed (cap 4,500 MB) and a 2,827 MB working set; no stops; page file 4,153 MB at the start and 3,931 MB at the end. The two sessions together landed the demo's 1,742,492 wait rows |
| `lakehouse check` | Exit 0 in 22 seconds: `ok`, no problems; DuckDB read all nine tables with Spark's row counts |
| `lakehouse check --against-warehouse --isolated` | Exit 0 in 48.4 seconds: every partition of the six tables matches version `20261023T032021_bb40c533`. Selection of 622 files; ledger ready (613 files with rows, all matched; the other 9 are the datasets' empty `_schema.parquet` files). The Spark child ran 7 units in 42.3 seconds at 3,369 MB committed and handed over; the DuckDB child compared in 5.3 seconds at 1,727 MB. Afterwards the hold link was gone |
| `lakehouse check --against-warehouse`, in one process | Exit 0 in 43.1 seconds, every partition matching; peak memory of the Spark tree 2,712,055,808 bytes (2.5 GiB) |
| `lakehouse pilot --isolated` | Exit 0 in 26.9 seconds: `wait_times` 2026-10-20, 11 files and 63,444 rows in 7.5 seconds (the JVM's warm-up included); `collection_log` 11 files in 1.3 seconds; `parks` 1 file; silver's six tables in 10.3 seconds. Peak 3,365 MB committed (cap 4,500 MB) and 2,477 MB resident; metaspace 192 of 256 MB; code cache 63 of 128 MB; no stops. Extrapolated full bronze backfill: about 4 minutes for 613 files |
| `lakehouse pilot`, in one process | Exit 0 in 26 seconds: peak resident 1,434 MB, no job and so no committed figure |
| The guards (walkthrough J10) | A 1,500 MB cap: the child's JVM failed at its start in 2.3 seconds, classified `memory cap reached` (peak 2,791 MB), run `failed`, exit 1, `hs_err_pid3644.log` in `_runs/`. A 64 GB reserve with a pause limit of 0: no child, `stopped` (`pause_limit`), exit 3. A stand-in tested build started during an isolated `silver`: the job ended within a second, after 4 of 6 tables; 60 seconds paused; a second child built the other 2; exit 0. `--live`: refused (no `ridequeues.atomic_files`), exit 1 |
| Isolation (walkthrough J10 b to e) | Every process of an isolated tree (gate, `conhost.exe`, launcher, interpreter, `cmd.exe`, `PING.EXE`) in the job at idle, very low and 1; a plain child at normal, normal and 5. The venv launcher assigned to a job after 0 or 5 ms kept its interpreter in the job, after 20, 50 or 200 ms not. A grandchild's 700 MB allocation under a 400 MB cap: `MemoryError`, peak 738 MB, `memory cap reached`. A JVM grown to 2,429 MB committed still held 2,417 MB after 30 idle seconds, and 499 MB after `System.gc()` |
| A planted difference (walkthrough K9 c) | A Delta `UPDATE` changed one bronze wait (park 4, ride 2703, 2026-09-26 07:30 UTC) from 30 to 35. The ledger stayed ready; the check flagged exactly the 2026-09-26 partitions of `wait_polls` and `wait_readings`, each with 1 row only in silver and 1 only in dbt, no drift; exit 1. After a `RESTORE` to version 28, every partition matched again; exit 0 |
| Branch | `git log --oneline module-3-lakehouse..HEAD`: 11 commits, `0a35bfd` to `52aec1e` (the spec, its revision and the plan, then T1 to T8), then this record |

The demo was the worktree's own (`ridequeues demo --days 28`, seed 42, ending
2026-10-23 14:00 UTC): 1,742,492 raw rows in 44,864 polls, 4.4 MB of raw files.

| Table | Rows | Notes |
| --- | --- | --- |
| `bronze.wait_times` | 1,742,492 | 29 day queries in two sessions (3 and 26), 2026-09-25 to 2026-10-23; 26 days sealed (to 2026-10-20) |
| `bronze.collection_log` | 44,864 | 29 day queries; 26 days sealed |
| `bronze.parks` | 8 | One query for the dataset |
| The other six bronze tables | none | The demo writes no registry, weather, holidays, published hours, cycle log or ride edits |
| `silver.parks`, `poll_log`, `wait_polls`, `complete_polls` | 8; 44,864; 1,742,492; 44,822 | As in 3a |
| `silver.ride_versions` | 319 | 311 rides; one ride per park renamed halfway (8 extra rows); no retired rows; equal to the published `dim_ride` |
| `silver.wait_readings` | 871,380 | Now with `ride_key`, equal to `fact_wait_observation` |

On disk at the end: `lakehouse/` 99 MB (bronze 9.0 MB, silver 90 MB with two
versions of each table, checkpoints 0.8 MB), `lakehouse-check/` 45 MB (its own
silver, kept for a look) and `lakehouse-pilot/` 2.0 MB. All three were left in
place for the owner's look; walkthrough J10 a starts by removing
`data/demo/lakehouse`. The planted bronze row of K9 c was restored, and the last
check matched every partition.

### Observations (2026-10-23)

- **The guards met the live service twice.** The daily tested build (from 09:12
  UTC, about 27 GB) wrote under `data/live/warehouse`, not the demo's, so the
  tested-build guard ignored it, and the memory guard stopped the first
  session's child at a unit boundary. Ignoring it was a gap, which the review
  found and which is fixed below ("Review fixes"): the guard now counts the
  live service's tested build for runs on any dataset. From 10:05 UTC the hourly `dbt run`
  committed about 20 GB for over ten minutes; the tested-build guard ignores
  `run` by design (spec E3: "fast" builds), and the memory guard held an
  isolated check back for 750 seconds in all before its two children, within
  the 30-minute pause limit; in the next check it stopped the first Spark child
  after two units, and a new child carried on from the journal. So a `run` can
  be as heavy as a build here, and the memory guard, not the build guard, is
  what covers it.
- **A JVM that dies at its start writes to the parent's standard output.**
  HotSpot's fatal-error banner went to the child's standard output, which the
  child shared with its parent, so the parent's standard output held the banner
  before the run record (walkthrough J10 f). Fixed after the review: children's
  standard output now goes to the parent's standard error ("Review fixes").
- **Numpy's OpenBLAS** commits about 600 MB of each child's cap at import (plan,
  Found in T8); setting `OPENBLAS_NUM_THREADS=1` for children is decision B8 in
  the walkthrough's list.

### Review fixes (2026-10-23)

The build's review reported nine findings, two of them the same gap; each was
checked against the code, then fixed test-first (the plan's "Review fixes"
notes have the details):

| Finding | Fix | Evidence |
| --- | --- | --- |
| The tested-build guard saw only the run's own dataset, so a run on the demo never yielded to the live service's tested build | It also counts the tested build of any dataset that is not a demo by its dbt variables (decision B11) | `test_a_run_yields_to_its_own_tested_build_and_to_any_but_another_demos` (command lines captured from `warehouse._run_dbt`); `test_a_tested_build_makes_the_parent_end_the_job` for the demo's own build and for a stand-in of the live service's, read through psutil. A read-only look at the process list at 11:35 UTC found the live service's tested build running, which the old guard would have missed |
| The live check pinned the newest version, which held files that landed in today's folder after bronze last listed it, so its ledger would almost never be ready beside a running service | A check runs the bronze queries `lakehouse bronze` would run now after it pins the version, before the ledger; the ledger's `reopen` names the sealed days among the missing files' (decision B12) | `test_the_check_ingests_a_file_that_landed_in_an_open_day_before_the_publish` reproduced the finding first ("2 files missing in bronze") and passes since; `test_an_isolated_check_runs_bronze_then_hands_its_comparison_to_a_second_child`; `test_a_check_plans_bronzes_open_queries_before_its_ledger`; `reopen` in the ledger test |
| Where the file system refused the hard link, the check went on with the version's own name, which nothing kept: the comparison would fail hours later, once the publisher had deleted the version | The check stops before it starts (`HoldRefused`, decision B13) | `test_pin_version_refuses_when_it_cannot_hold_the_version` (`os.link` refused) |
| An isolated check's parent pinned and streamed the selection before any guard ran, at the terminal's normal priorities, even with `--max-minutes 0` or during a tested build | It waits as before a child, then pins, selects and plans at a child's priorities (decision B14) | `test_an_isolated_check_pins_nothing_until_the_guards_allow_it` (`--max-minutes 0`; a tested build with a pause limit of 0); the isolated check test records the CPU class during the pin (idle) and after it (restored); `test_lowered_runs_this_process_at_a_childs_priorities_then_restores_them` |
| DuckDB progress bars could reach a check's standard output, and a child's whole tree shared the parent's standard output | The check's DuckDB connections turn the bar off; each child's standard output goes to the parent's standard error (decision B15) | Probed with DuckDB 1.5.5: a 21.6-second query drew its bar on a redirected standard output under `python -c`, not under `python -m`, a script or a zipapp (the `ridequeues` console script is a zip of `__main__.py`), because DuckDB decides at import whether it runs interactively, by whether `__main__` has a file. `test_the_checks_duckdb_never_draws_a_progress_bar` runs under `python -c`; `test_a_childs_standard_output_goes_to_the_parents_standard_error` |
| No test covered `check --against-warehouse --live` refusing without PR #6 | `test_the_live_comparison_refuses_without_the_module_2_follow_ups` | It fails under the review's mutation M7 (the gate skipped for the comparison) |
| `operations.md` said to repeat a `--max-days` session while it exits 3, but such a session exits 0 after its days | The backfill step says to repeat it until the plan lists only the days bronze keeps open | Read against `bronze.plan_queries` (`days[:max_days]`) and `supervisor.supervise` |
| The `--live` gate said the follow-ups were "deployed" but checks only that they are merged into the checkout | The refusal, the `--live` help and J8 say "merged, and the service restarted with them"; the restart stays the operator's step (decision B16) | The refusal, run again on the worktree's demo (walkthrough J10 h): exit 1, nothing run |

The whole suite after the fixes (`$PY -m pytest -rs` at `55fc765`, with
`PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` set, from 12:34 to 12:44 UTC):
**578 passed, 1 failed, 4 skipped**, in 605.8 seconds, with the same two
deprecation warnings. It waited for memory first: from 12:15 UTC the live
service's hourly `dbt run` held up to 22 GiB and available RAM fell to nothing,
so the run started only once 14.6 GiB was available again. The failure was
`tests/test_ingestion.py::test_pacing_shared_between_concurrent_collectors`, a
wall-clock assertion (three paced requests 0.0689 seconds apart against a 0.07
second floor) in code this branch does not touch; run alone straight after, it
passed five times out of five. The skips are the four above. Of the 583 tests,
150 carry the `spark` marker and 252 are lakehouse tests (10 new). Ruff, the
format check and mypy pass (152 files formatted, 74 source files).

### Not verified

- **Linux and Windows CI.** The branch has not been pushed, so CI has not run on
  it, including `test_posix_fallback` (Linux only) and the `spark-windows` job.
- **Any live data.** Every `--live` run refuses until PR #6 is merged. The live
  pilot, the backfill and the live check are rollout steps, each with the
  owner's go-ahead (3b spec Section 10); live durations, memory and disk are for
  that pilot.
- **The guards under `--live`.** They were shown on demo runs beside the live
  service, not on live runs.
- WSL 2 and the Docker `spark` image (neither is installed).

Decisions to confirm: the 3b spec's Section 9 (E1 to E12), and the walkthrough's
[list](lakehouse_walkthrough.md#decisions-to-confirm) (W6 to W10 for the new
parts, B1 to B10 from the build, B11 to B16 from the review's fixes). The owner
accepted them all as built on 2026-10-24.

### The live pilot (newly verified, 2026-10-24)

This is rollout step 2 (3b spec Section 10), run with the owner's go-ahead
after the [module 2 follow-ups' rollout](#rollout-newly-verified-2026-10-24).
`ridequeues --data-dir data/live lakehouse pilot --live` ran from the main
checkout (`446e617`) as run `20261024T080557Z-e033e977`, from 08:05:57Z to
08:21:59Z. It exited 0 with no errors. `RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES=240`
let it wait through a tested build, but it never had to wait. It wrote only
`data/live/lakehouse-pilot/`, its lock and run record included (the record is
`lakehouse-pilot/_runs/20261024T080557Z-e033e977.json`); the live lakehouse
was not touched. The service ran beside it: the model worker had just
published, and 11.2 GB (decimal; 10.5 GiB) was available when the one child
started at 08:07:43Z (planning from the compaction manifest took 1 min 46 s).
Memory below is in MiB, as the cap's `4500m` is.

| Measured | Result |
| --- | --- |
| `wait_times`, 2026-10-21 | 39,060 files, 1,299,376 rows in 348.0 s (112.2 files/s) |
| `collection_log`, 2026-10-21 | 39,061 files in 214.1 s (182.5 files/s) |
| `weather`, 2026-10-21 | 1,820 files, 930,720 rows in 24.0 s |
| `operating_hours`, `cycle_log` (2026-10-21) | 277 files in 4.1 s; 558 files in 5.6 s |
| `parks`, `park_registry`, `holidays` (every day) | 35, 6 and 80 files in 3.8, 1.8 and 1.9 s |
| `ride_overrides` | Not measured: no raw day folder |
| Silver from that day | Six tables in 57.8 s: `wait_polls` 17.8 s and `wait_readings` 21.4 s (1,216,015 rows); `ride_versions` 4,725 rows in 10.3 s |
| `ride_versions` in full | 10.0 s from 1,299,376 `wait_polls` rows (130,146 rows/s) |
| Refresh after 5 minutes of synthetic polls | Incremental: 4,655 synthetic wait-times rows landed in bronze, then 126 polls recomputed in 54.5 s (plan 8.7 s) |
| Refresh after 60 minutes of synthetic polls | Incremental: 55,860 synthetic wait-times rows landed in bronze, then 1,512 polls recomputed in 63.1 s (plan 8.2 s) |
| Memory | Peak committed 3,482 MiB of the 4,500 MiB cap; peak resident 2,776 MiB; metaspace 207 of 256 MiB; code cache 95 of 128 MiB |
| Guards | No stops, 0 seconds paused; page file 4,289 MiB at the start and 4,589 MiB at the end |
| Extrapolated backfill | About 5 h 38 min for 2,742,746 files (1,323,716 `wait_times` and 1,324,389 `collection_log` files from the compaction manifest, which lags the newest files) |

**Calibration.** Nothing was changed:

- The cap's peak was 77%, 1,018 MiB below it.
- The idle CPU class did not starve Spark. Load was low, and the child did its
  17 units in 850 s.
- Metaspace has the least headroom (49 MiB, 19%). Only a pilot records it
  (`counts.jvm`); bronze, silver and check runs record no JVM peaks, so on
  them it shows only if it runs out, when the run fails with
  `OutOfMemoryError: Metaspace`. No backfill session failed.

A refresh of one hour's polls (about 63 s on one day's history) fits decision
C1's hourly target with room to spare. The full history's `ride_versions` adds
seconds per day of history, which the hourly refreshes after the backfill will
measure.

### The live backfill (newly verified, 2026-10-24)

This is rollout step 3. `lakehouse bronze --live --max-minutes 60` ran again
for as long as it exited 3, with `RQ_LAKEHOUSE_PAUSE_LIMIT_MINUTES=240`. The
first plan had 185 units for eight of the nine Parquet datasets
(`ride_overrides` has no raw day folder, as in the pilot): 37 days each of
`wait_times` and `collection_log` (2026-09-09 to 2026-10-04 and 2026-10-14 to
2026-10-24; raw has no day folders between them), 36 days each of `weather`,
`operating_hours` and `cycle_log` (from 2026-09-10), and `parks`,
`park_registry` and `holidays` whole: about 2.74 million files.

| Session | Run | UTC | Units | Children's outcomes | Paused |
| --- | --- | --- | ---: | --- | ---: |
| 1 | `20261024T082301Z-40c73a74` | 08:23 to 09:28 | 12 | memory pressure, max minutes | 120 s |
| 2 | `20261024T092820Z-818b8e56` | 09:28 to 10:29 | 8 | tested dbt build, max minutes | 1,290 s |
| 3 | `20261024T102950Z-52bb42ee` | 10:29 to 11:44 | 13 | memory pressure (then max minutes) | 0 s |
| 4 | `20261024T114431Z-72cf883d` | 11:44 to 12:46 | 15 | memory pressure, max minutes | 270 s |
| 5 | `20261024T124643Z-b1c784b3` | 12:46 to 13:55 | 21 | memory pressure twice (then max minutes) | 180 s |
| 6 | `20261024T135556Z-821919ba` | 13:55 to 14:55 | 93 | memory pressure twice, max minutes | 330 s |
| 7 | `20261024T145559Z-5276b578` | 14:55 to 15:00 | 43 | succeeded: exit 0, caught up | 0 s |

- **Result.** Bronze caught up after 6 h 38 min, against the pilot's
  5 h 38 min estimate. Of the extra hour, 36.5 minutes (2,190 seconds) were the
  guards' waits. About 9 minutes went on work the first plan counted once: a
  day that is not sealed, or a small dataset, is planned again by every later
  session, which made 20 units beyond its 185. The remaining quarter of an hour
  is the 13 children's start-ups, the parents' planning and per-file costs
  that differ from the pilot's one day. A stop for memory pressure comes
  between units, so it redoes nothing; at most the unit that the tested build
  cut short in session 2 was done twice. No session recorded an error, and no
  query failed.
- **Guards.** All seven sessions exited 3 or 0 and never 1. Memory pressure
  stopped a child at a unit boundary seven times, and the next child carried
  on. The daily tested build stopped one child, and the parent waited 21.5
  minutes for it.
- **Memory.** The peak committed memory per session was 3,377 to 3,448 MiB,
  so the cap was never reached.
- **Rows the sessions reported.** These come from the parents' run records,
  which add up what each child reported. A child stopped between units, for
  memory pressure or `--max-minutes`, reports what it landed. The child that
  the tested build ended in session 2 reported nothing, so the seven
  `wait_times` days it landed (2026-09-21 to 2026-09-27) are missing below:
  `wait_times` is a lower bound, and the other counts are whole
  (`collection_log`'s equals silver `poll_log`'s exactly):
  - `wait_times`: 35,206,412 rows.
  - `collection_log`: 1,337,846 rows.
  - `weather`: 34,171,584 rows.
  - `operating_hours`: 273,657 rows.
  - `cycle_log`: 18,828 rows.
  - The small datasets, whole: `parks` 4,921, `park_registry` 846 and
    `holidays` 1,448.
- **Sealed days.** Every busy dataset is sealed through 2026-10-21. The last
  three days stay open while the collector writes them, and nothing was
  reopened.

**Silver.** `lakehouse silver --live` ran from 15:01:57Z to 15:39:11Z
(37.2 minutes, run `20261024T150157Z-d0b71123`). It finished with no stops and
no errors, and its one child peaked at 3,571 MiB.

| Table | Rows | Seconds |
| --- | ---: | ---: |
| `parks` | 141 | 3.8 |
| `poll_log` | 1,337,846 | 8.8 |
| `wait_polls` | 44,442,391 | 679.8 |
| `complete_polls` | 1,337,665 | 21.9 |
| `ride_versions` | 7,716 | 548.2 |
| `wait_readings` | 41,849,278 | 940.9 |

`wait_polls` has 44,442,391 rows against the 35,206,412 `wait_times` rows the
sessions reported. The difference, 9,235,979 rows, is about seven days at 1.3
million a day: the days session 2's first child landed without reporting them.
With 3c-A's code this was a full refresh: it wrote silver in day partitions
and recorded `_state/silver.json` (bronze `wait_times` at version 39 and
`collection_log` at version 37) and `silver/_release.json` (all six tables at
version 0). On disk, bronze takes 1.2 GB and silver 3.0 GB, against about 2.7
million raw files.

**`ride_versions` takes longer than estimated.** Its full build took 548
seconds on the whole history, against the review's 1.2 to 1.5 minutes. The
pilot's one-day rate (130,146 `wait_polls` rows a second) predicts about 340
seconds. Every refresh rebuilds it (decision C1), so it alone uses most of the
10-minute target, and the hourly refreshes will show whether a refresh stays
under it.

**The live check** (step 4) compares bronze with raw, file by file, in its
ledger, and silver with a pinned warehouse version. It ran on 2026-10-24 and
again on 2026-10-25, and failed both times; the live check's own section
(module 3b, 2026-10-27) records both runs.

### The live check's comparison memory (newly verified, 2026-10-27)

The second live check, run `20261025T023403Z-c6bd7b80` on 2026-10-25, stopped in
its comparison child. (The first, run `20261024T153939Z-8e5e27f5` on 2026-10-24,
failed in its silver rebuild when Windows paged the JVM out for a dbt build; PR
#14 fixed that.) The ledger matched all 2,798,904 raw files, and silver was
built from exactly the pinned version's inputs (`wait_polls` 44,878,530 rows,
`wait_readings` 42,262,005, `complete_polls` 1,350,806, `ride_versions` 7,719).
`parks` and `poll_log` then compared with 0 differences, but `wait_polls` failed
after 11 seconds with DuckDB's "Out of Memory Error: Allocation failure", raised
in `compare_table` by `equivalence.tied_groups`, while the job's peak committed
memory reached the 4,500 MB cap.

**The cause has two halves.**

- **DuckDB's share of the cap.** The cap counts everything the child commits,
  but DuckDB's `memory_limit` bounds only its buffer manager, which keeps the
  pages it has read cached up to the limit. The child commits about 700 MB
  before DuckDB holds any data, nearly all of it numpy's OpenBLAS buffers
  (walkthrough J9). The old rule, the cap less 512 MiB, gave DuckDB 3,988 MiB,
  so its pool could not fill without the job reaching the cap. "Allocation
  failure" is the allocation the cap refused, not DuckDB's own limit.
- **The tie step.** To find the groups whose first rows tie in dbt's order (one
  ride listed twice in one payload, which is rare), `wait_polls` ranked every
  row of `raw_wait_times`, about 45 million rows.

**The two changes** (decisions B17 and B18 in the walkthrough):

- `livecheck.duckdb_memory` sets aside 768 MiB of the cap for the process
  (`DUCKDB_PROCESS`) and gives DuckDB three quarters of what is left, never less
  than 256 MiB. At the default cap that is 2,799 MiB, which leaves 768 MiB for
  the process and 933 MiB for what DuckDB allocates outside its limit
  (walkthrough K8). `check --against-full`
  (`refresh._check_db`) calls the same function and gets the same rule. A lower
  limit only makes DuckDB spill sooner; no result changes.
- `equivalence._tied_groups` ranks only the rows whose `hash()` of the keys at
  least two raw rows share, which gives exactly the same groups (walkthrough
  G2). Its plan is a window over a semi hash join, and `payload_json` is never
  read.

Neither change touches `silver.py`, `rules.py`, `refresh.py` or
`silver_state.py`, so silver's fingerprint is the same and the live lakehouse
needs no full rebuild.

| Test (test-first, without Spark) | What it shows |
| --- | --- |
| `test_duckdb_gets_three_quarters_of_what_the_process_leaves` (6 cases) | The rule's values from `300m` to `8g`, the floor, a form that DuckDB and `open_version` accept, and 1,701 MiB beside DuckDB at the default cap. It failed first on the old rule (`'3988MiB' == '2799MiB'`); only the `300m` case passed, at the floor |
| `test_tied_groups_finds_each_kind_of_tie_and_no_other` | Each kind of tie and of non-tie, by hand, NULL key parts included |
| `test_ranking_only_repeated_keys_finds_what_ranking_every_row_found` (2 cases) | 100 random raw tables per table give the groups the old step gives (kept in the test). For `poll_log` and `wait_polls`, the trials held 170 and 42 tied keys with a NULL key part, 38 and 22 of two raw rows, and 590 and 181 of three or more |
| `test_the_edge_case_warehouse_has_one_tied_group_per_open_ordering` | The edge-case warehouse's two open orderings, `c090`/601 and `c065`/601/731, found in DuckDB alone |

The three tie tests passed on the old SQL before the rewrite and pass after it.
Three wrong rewrites each failed all three DuckDB-only cases: a semi join with
`=` (it drops the keys with a NULL part), and `count(*) > 2` or `count(*) = 2`
in place of `count(*) > 1`. The new SQL is the design's, byte for byte, for both
tables.

The test files of the live check, the comparison and silver, without Spark:
51 passed (36 Spark tests deselected) in 57.5 seconds. The whole suite without
Spark and Azure (`-m "not spark and not azure"`): 513 passed, 25 skipped (24
dashboard tests that need a demo, and one that needs 8.3 short names), 203
deselected, in 312.7 seconds, with two deprecation warnings from Starlette's
test client. Ruff, the format check and mypy pass (173 files formatted, 80
source files).

A reproduction script, outside the repository, runs the old and the new tie
step on a pinned warehouse version, read-only, each step in a child capped as a
comparison child is. On a small synthetic warehouse (60,037 wait rows and 2,003
log rows, with 6 and 3 planted tied groups), both forms found the planted
groups with equal digests under both rules, the new form's plan was a window
over a semi hash join, and every child's job peaked at 713 to 732 MiB while
DuckDB held under 1 MiB: the process that `DUCKDB_PROCESS` budgets for.

**After the review (2026-10-27).** The review reported eight nits, two of them
the same wording. Each was checked against the code, and the test changes were
made test-first:

| Finding | Fix | Evidence |
| --- | --- | --- |
| "Three quarters of the cap less 768 MiB" reads as three quarters of the cap, then less 768 MiB: 2,607 MiB at the default, not the 2,799 MiB beside it | Every place says the 768 MiB comes off first and DuckDB gets three quarters of what is left; the rule's test is now `test_duckdb_gets_three_quarters_of_what_the_process_leaves` | `duckdb_memory` computes (4,500 - 768) x 3/4 = 2,799 |
| `duckdb_memory`'s docstring suggested that what DuckDB allocates beside its limit grows with the cap | The docstring, K8 and B17 say the last quarter is sized for the default cap (the last known limit below) | The review's measurements, checked against its logs |
| No hand-written case had a key whose later rows tie with each other while its first row does not | One such key per table (`behind`, `ahead`); neither is tied | A rewrite that ranks repeated (key, first order column) instead of repeated keys passed the test before and fails it now (`5 == 4` for `wait_polls`); the old and the new SQL find neither key |
| Nothing failed if the tie step ranked every raw row again | `test_the_tie_step_ranks_only_the_rows_of_repeated_keys` (2 cases) profiles the tie step (`EXPLAIN (ANALYZE, FORMAT JSON)`): of 207 raw rows, its window gets the 7 of the 3 repeated keys, one of three rows and one with a NULL part | With origin/main's tie step it fails for both tables (`207 == 7`) |
| The random trials drew only one-letter cycle ids, which DuckDB keeps inline; live ids are 32 hex digits, which it stores apart | They also draw a 13- and a 32-character id (`CYCLES`), and count the tied keys with one | 283 and 88 such keys for `poll_log` and `wait_polls`; with one-letter ids only, the count is 0 and the test fails. The other counts are now 165 and 50 with a NULL key part, 74 and 40 of two raw rows, and 708 and 191 of three or more |
| K8 did not name the tie step, which the code and G2 cite it for | K8 says the failure came in `compare_table`'s tie step, which ranked all of `raw_wait_times` | Read in place |
| This section sat before the build's "Not verified" list, which then read as its own, and the 3b decisions paragraph left out B17 and B18 | The section moved to the end of the 3b part, after the build's lists, with its own decisions line | Read in place |

The test files of the live check, the comparison and silver, without Spark,
after the review: 53 passed (36 Spark tests deselected) in 43.2 seconds. Ruff,
the format check and mypy pass (173 files formatted, 80 source files). The whole
suite was not run again, because the source changed only in comments and
docstrings.

**Live check (newly verified, 2026-10-27).** With both fixes in place, the third
live check (`lakehouse check --live --against-warehouse`, run
`20261027T215526Z-2f0116cc`, `2026-10-27T21:55:26Z` to `2026-10-27T22:53:35Z`,
3,489.1 s / 58.2 min) succeeded with `ok: true`, `complete: true`,
`differing_partitions: 0` and no errors, against pinned warehouse version
`20261027T184338_f287a909` (built `2026-10-27T20:18:03Z`, incremental).

- **Bronze catch-up and ledger.** The plan had 41 units (`files_from: compaction
  manifest`). Bronze caught up across the five open days (`2026-10-23` to
  `2026-10-27`) and three small datasets in 598.3 s with 0 failed queries,
  sealing `2026-10-23` and `2026-10-24` across all five busy datasets (landing
  912,921 `wait_times`, 27,436 `collection_log`, 779,520 `weather`, 5,967
  `operating_hours`, 394 `cycle_log` and 280 `parks` rows). The ledger finished
  in 53.4 s with `ready: true`: `selected_files` was 2,856,971, and every one of
  the 2,712,736 non-empty files matched in bronze (`wait_times` 1,235,199;
  `collection_log` 1,379,290; `weather` 67,697; `cycle_log` 19,431;
  `operating_hours` 10,995; `holidays` 80; `parks` 38; `park_registry` 6;
  `ride_overrides` 0; the other 144,235 selected files are empty), with 0
  `missing_in_bronze`, `reopen`, `never_readable` or `row_count_mismatches`.
  Files written after the pinned version (4,900 `wait_times`, 4,959
  `collection_log`, 140 `weather`, 61 `cycle_log`) stayed out of the check's
  silver build as designed.
- **Silver parity against dbt.** Every partition of all six silver tables
  matched dbt row for row (`differing_partitions: 0`, `tied_groups: 0`,
  `differences: []`, `wait_readings` `drift.readings: 0`; 1,859.8 s to rebuild
  silver, 800.1 s to compare):

| Table | dbt relation | Rows (silver = dbt) | Partitions | Silver (s) | Compare (s) |
| --- | --- | ---: | ---: | ---: | ---: |
| `parks` | `stg_parks` | 141 | 141 parks | 5.2 | 0.2 |
| `poll_log` | `stg_collection_log` | 1,379,290 | 40 days | 19.6 | 3.0 |
| `wait_polls` | `stg_wait_times` | 45,805,869 | 40 days | 715.3 | 303.4 |
| `complete_polls` | `int_complete_polls` | 1,378,610 | 40 days | 18.3 | 1.8 |
| `ride_versions` | `dim_ride` | 7,767 | 39 days | 366.2 | 0.1 |
| `wait_readings` | `fact_wait_observation` | 43,120,891 | 40 days | 735.2 | 491.6 |

- **Isolation and memory (4,500 MiB / 4,719 MB cap, `2g` reserve, `idle` CPU,
  240 min pause limit).** Zero stops, 0.0 s paused; page file 3,665 MiB at start
  and 3,562 MiB at end.
  - Spark child (35 units, 2,549.5 s / 42.5 min, `handed over`, exit 0, 7.82 GiB
    / 8.40 GB available at start): peak committed job memory **3,496 MiB**
    (3,666 MB decimal; 3.41 GiB), peak working set 2,781 MiB (2,916 MB decimal).
  - DuckDB comparison child (6 units, 806.6 s / 13.4 min, `succeeded`, exit 0,
    7.50 GiB / 8.06 GB available at start): peak committed job memory **3,988
    MiB** (4,182 MB decimal; 3.89 GiB) — 512 MiB below the 4,500 MiB cap and
    within the 3.6 to 3.9 GiB range expected before the run; peak working set
    3,299 MiB (3,459 MB decimal).

**CI and isolation test fix.** Linux CI (`test`, `spark`, `azure`, `terraform`)
passed on PR #15 (run `40590713698`), including all Spark equivalence and
live-check tests. `spark-windows` (run `40590713658`) passed 194 Spark tests
(including every live-check, equivalence, silver and refresh test) and failed
only on two zero-grace-period psutil PID-reaping checks in
`tests/test_lakehouse_isolation.py`
(`test_terminate_ends_every_process_before_returning` and
`test_java_inherits_the_job`, where `java.exe` was already `status='terminated'`).
Both now use the same 10-second grace period as
`test_start_failure_leaves_no_process` (`23181d0`).

**Known limits, left as follow-ups:**

- The triage of `wait_readings` (`_DRIFT`) keeps lists per reading that DuckDB
  cannot spill. At 2,799 MiB its own out-of-memory error is expected once more
  than about 6 or 7 days differ; rerunning with `--since` or `--parks` narrows
  them.
- `EXCEPT ALL` buffers every row of both sides before it drops the partitions
  that match: tens of GiB spilled per big table, slow but not a failure.
- `DUCKDB_PROCESS` is calibrated on this 20-CPU PC (OpenBLAS commits about
  32 MiB per CPU). More CPUs, or a numpy or pyarrow upgrade, leave less beside
  DuckDB; decision B8 would free about 600 MiB.
- The last quarter is sized for the default cap. The review measured, on a
  full-size synthetic warehouse (44,466,414 raw wait rows and 41,806,778
  readings; DuckDB only, each run in a capped child with
  `OPENBLAS_NUM_THREADS=1`, a process of about 60 to 80 MiB), how far the job
  peaked above DuckDB's limit: 507 MiB at 474 MiB (all six tables), 431 MiB at
  700 MiB and 466 MiB at 900 MiB (`wait_readings`). DuckDB's own count of its
  memory ran 32 to 60 MiB over the limit, and at 256 MiB `wait_readings` could
  not be compared. So DuckDB needs about 0.4 GiB beside its limit whatever the
  limit: the default's 933 MiB covers it, a `2g` cap's 320 MiB would not, and
  any cap that fits the Spark child (3,558 MB measured) leaves about 650 MiB or
  more.

Decisions to confirm: B17 and B18 in the walkthrough's
[list](lakehouse_walkthrough.md#decisions-to-confirm).

## Module 3c-B: JSON evidence in bronze (built 2026-10-23, not rolled out)

Built test-first on branch `module-3c-evidence` on 2026-10-23, stacked on
`module-3b-lakehouse` at `389bc8c`; see walkthrough
[part E](lakehouse_walkthrough.md#part-e-the-json-evidence). Bronze lands every
file of `raw/evidence/` and `raw/enrichment_evidence/` as bytes, one row of
`evidence_bodies` or `evidence_metadata`, with its SHA-256; parses a park's wait
times with unknown top-level keys kept; and `lakehouse check` adds five
evidence problems. Nothing is rolled out: the live service runs none of it, no
worker or schedule was added, and nothing below read or wrote `data/live`.
Every result here is newly verified on 2026-10-23.

### Local Windows checks (newly verified, 2026-10-23)

Run in the worktree at `4b37c7b` on 2026-10-23 between 09:09 and 09:42 UTC;
this record's commit changes only documentation. Python 3.12.14, PySpark 4.2.0,
delta-spark 4.4.1, DuckDB 1.5.5, httpx 0.28.1, and Temurin JRE 17.0.18 through
`JAVA_HOME`. Spark ran at `local[2]` with a `2g` driver, with `PYSPARK_PYTHON`
and `PYSPARK_DRIVER_PYTHON` set to the worktree's `.venv` python, one Spark
session at a time, each started only once at least 4 GB of memory was
available (a dbt build on the PC held 7 to 8 GB for a while).

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 153 files formatted, no mypy issues in 73 source files |
| Whole suite, Spark included (`$PY -m pytest -rs -q`) | 526 passed, 4 skipped, 0 failed, in 483.6 seconds. Of the 530 tests, 139 carry the `spark` marker, 199 are lakehouse tests and 11 are the evidence tests (`tests/test_lakehouse_evidence.py`) |
| Skips | The three Azurite tests in `tests/test_backup_azure.py` (Azurite was not running; the `azure` CI job runs them) and `tests/test_lakehouse_isolation.py:277`, the Linux and macOS fallback |
| Walkthrough part E, exercise a: `lakehouse bronze` on a synthetic folder | Exit 0, `succeeded` in 20.7 seconds. Of the `evidence` folder's 18 files, the 17 with bytes landed in 2 day queries (the empty one, a 503's body, is accounted for by its metadata), and the older day was sealed; the enrichment folder's 2 files landed. Peak memory 1,020,469,248 bytes (0.95 GiB) |
| Exercise a: `lakehouse check` | Exit 0 in 15 seconds: `ok`, no problems |
| Exercise b: DuckDB reads both tables | The body that is not UTF-8 read back as text with U+FFFD and as its exact bytes; `_rescued_data` kept `300` and `"300"` apart; a raw file's SHA-256, bronze's and the one its metadata recorded were equal |
| Exercise c: a micro-batch stopped between its two appends | The rerun called the bodies' append again with the same `txnAppId` and `txnVersion`; Delta wrote no commit for it (still 4), the metadata's append committed, and each table held the new file once |
| Exercise d: damage, and two answers the service handles its own way | `check` exit 1 with exactly the four expected problems: `evidence_checksum_mismatch` (a body changed after it was saved), `evidence_ledger` (a landed body left raw), `evidence_count_mismatch` for 3 polls (a refused body, lost wait times, a key given twice) and `missing_evidence` (a lost answer). With the body back, the ledger problem went and the other three stayed |
| Exercise e: `reset --dry-run` of `enrichment_evidence` | Exit 0: both tables and both folders' checkpoints, and the `evidence` folder's seals (the enrichment folder had none) |
| Branch | `git log --oneline module-3b-lakehouse..HEAD`: 5 commits, `b809724` to `4b37c7b`, then this record |

**Found while writing part E.** A Queue-Times body with a key given twice is a
parse error in bronze, so it lists no rides, while the service's parser keeps
the last value and lands them: `check` reports the poll (walkthrough decision
W12, recorded and not changed). A raw file that changes after it landed goes
unnoticed, as for the Parquet datasets (part E7).

### After the code review (newly verified, 2026-10-23)

A code review of the branch at `7d35e53` found one major and seven minor
problems. The plan's "Review fixes" section lists what was fixed, in which
commit, and what was only recorded; 3c spec decisions C10 to C13 hold the
choices. Run in the worktree at `3d11b2c` (this record's commit changes only
documentation) on 2026-10-23 from 10:44 UTC, with the versions and Spark rules
above; every JVM started with at least 4 GB free, and 10.9 to 13.6 GB was.
Walkthrough part E's outputs now come from this run; the table above records
the first one.

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 153 files formatted, no mypy issues in 73 source files |
| Whole suite, Spark included (`$PY -m pytest -rs`) | 526 passed, 4 skipped, 0 failed, in 461.0 seconds, with two dependency deprecation warnings (starlette and fastapi). The same 530 tests and the same four skips: the fixes extended four evidence tests and added none |
| Each fix, test first | Each changed test failed before its fix: `bronze_tables` did not exist; `missing_evidence` missed a poll logged with a 503 whose answer was not saved; the seal marker had no `unaccounted_empty_files`, and `check` missed a sealed day's empty body without metadata; the ride count reported a poll whose wait times were still in raw ("In 2 polls"). Then the evidence tests passed, 11 in 48.1 seconds, and the other tests that run `check` (bronze, CLI, silver), 9 |
| Exercise a, run again | Plain `bronze`: exit 0 in 13.0 seconds, the nine Parquet datasets only, peak memory 933,183,488 bytes (0.87 GiB). `bronze --dataset evidence --dataset enrichment_evidence`: exit 0 in 15.6 seconds, the same 17 and 2 files as before, the older day sealed with `unaccounted_empty_files` 0, peak 1,364,295,680 bytes (1.27 GiB). `check`: exit 0, no problems |
| Exercise d, run again | `bronze --dataset wait_times --dataset collection_log --dataset evidence`: exit 0 in 14.5 seconds, peak 1,410,117,632 bytes (1.31 GiB). `check`: exit 1 with the same four problems as before; `missing_evidence` now names the status ("park 56, HTTP 200"), and `evidence_count_mismatch` still counts 3 polls, as park 51's wait times had left raw, so its poll was not waiting. With the body back, three problems |
| Exercises b, c and e, run again | As before, but for the random ids in names |
| Branch | `git log --oneline module-3b-lakehouse..HEAD`: 11 commits, `b809724` to `3d11b2c`, then this record |

### Not verified

- **CI.** The branch has not been pushed, so neither the `spark` (Linux) and
  `spark-windows` jobs nor the rest of CI has run on it.
- **The whole suite on the merged code.** After the results above,
  `module-3b-lakehouse`, which had gained its live check, pilot and
  documentation since `389bc8c`, was merged into this branch at its final
  commit, `d277ab0`. 3c-B's changes to `bronze.py`, `cli.py`,
  `maintenance.py`, `sources.py` and `supervisor.py` are small and local, and
  the code merged cleanly, `bronze.py`, `cli.py` and `supervisor.py` (which
  both branches changed) included, as a trial merge in memory
  (`git merge-tree --write-tree`) had found. The walkthrough,
  the roadmap and this record were merged by hand; 3c-B's walkthrough
  decisions W6 and W7 became W11 and W12, after 3b's W6 to W10. On the merged
  code (run from 13:05 UTC with the same Spark settings), Ruff, the format
  check and mypy pass (157 files formatted, no issues in 75 source files), and
  so do the evidence, bronze, CLI, guards and layout tests (115 passed in 156.8
  seconds) and the pilot, live-check and isolation tests (70 passed, and the
  Linux and macOS fallback skipped). The rest of the suite and part E's
  exercises were not run on it.
- **After the merge, `check` on live evidence.** Plain `check` stays demo-only
  (3b refuses `check --live` without `--against-warehouse`), so no command
  checks live evidence yet: 3c spec decision C13.
- **Live data.** No live evidence was read. The live tree's size (about 79,000
  Queue-Times files a day, from 141 parks and about 280 cycles; 1,259,688 files
  in `raw/evidence` on 2026-09-26, per the ingestion walkthrough), durations,
  memory and disk are for the evidence backfill, which runs last (3c spec
  Section 6). An earlier version of this record said about 15,000 a day: that
  came from review finding 12's 7,500 polls, about five times too few.
- **`status` and `maintain` on the evidence tables**, which leave them out
  (walkthrough part E7).

## Module 3c-A: fresh silver (built 2026-10-23, not rolled out)

Built test-first on branch `module-3c-fresh-silver`, stacked on
`module-3b-lakehouse`, on 2026-10-23; see walkthrough
[part F3](lakehouse_walkthrough.md#part-f3-incremental-silver).
Nothing is rolled out: the live service runs none of it, no worker or schedule
was added, every `--live` run refuses (PR #6 is not merged), and nothing below
read or wrote `data/live`. Every result here is newly verified on 2026-10-23.

**Update, 2026-10-24:** merged as PR #12 on 2026-10-24. The first live silver
build (in module 3b's [live backfill](#the-live-backfill-newly-verified-2026-10-24))
already ran this code: silver in day partitions, with its state and release
file. The hourly refreshes are not rolled out yet. The sections below are kept
as they were.

### Local Windows checks (newly verified, 2026-10-23)

Run in the worktree at `8abd1db` (the plan's T5) on 2026-10-23 from 18:29 to
21:12 UTC; this record's commit changes only documentation. Python 3.12.14,
PySpark 4.2.0, delta-spark 4.4.1, DuckDB 1.5.5 with its `delta` extension
45c4087, and Temurin JRE 17.0.18 through `JAVA_HOME`. Spark ran at `local[2]`
with a `2g` driver, with `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` set to
the worktree's `.venv` python, one Spark session at a time, each started only
once at least 4 GB of RAM was available. The live service ran throughout, and
the PC was busy otherwise: available RAM was under 4 GB for long stretches
(under 1 GB at times), so several runs waited.

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 159 files formatted, no mypy issues in 76 source files |
| Whole suite, Spark included (`$PY -m pytest -rs`) | 618 passed, 4 skipped, 0 failed, in 3,069.8 seconds (51 minutes), with the same two dependency deprecation warnings as 3b (Starlette's test client). Of the 622 tests, 179 carry the `spark` marker and 291 are lakehouse tests (39 new since 3b, 23 of them in `test_lakehouse_refresh.py` and `test_lakehouse_silver_state.py`); the property test ran seed 0. Run as `$PY -m pytest -rs -p no:cacheprovider` once 4 GB was available (it waited from 20:03 to 20:21 UTC). It took far longer than 3b's 606 seconds, both because 3c-A's tests make hundreds of Delta commits (about a second each on Windows) and because available RAM fell under 1 GB while it ran |
| Skips | The three Azurite tests in `tests/test_backup_azure.py` (Azurite was not running; the `azure` CI job runs them) and `test_posix_fallback` in `tests/test_lakehouse_isolation.py`, which runs on Linux and macOS only |
| The acceptance gate (plan T4) | Before T4's commit seeds 0 to 9 of the property test passed (`RQ_REFRESH_SEEDS=10`, about 45 minutes): 88 bronze changes, every one of the 21 kinds, all six tables equal to a full refresh after each. The whole suite runs seed 0 |
| A mutation check (walkthrough F3.11 e) | With B dropped from the dirty readings (one line of `_Work._reading_keys` commented out), `test_every_incremental_refresh_equals_a_full_refresh[0]` failed after its fourth bronze change and `test_a_reading_held_by_one_version_then_two_then_one` after its first refresh, both on `wait_readings` rows only the full refresh had (221.5 seconds). With the line restored both passed (634.6 seconds, with little RAM free); `git status` was clean afterwards |
| `lakehouse refresh` on a copy of the demo's raw files, with no lakehouse | Exit 0 in 142.1 seconds: bronze landed 1,742,492 wait rows, 44,864 log rows and 8 parks; then a full refresh, "no silver state", the six tables in 35.7 seconds; the state and the release written; peak memory of the Spark tree 2,793,791,488 bytes (2.6 GiB) |
| `lakehouse refresh` again | Exit 0 in 22.5 seconds: bronze landed nothing, and the refresh did nothing ("bronze has no commit since the last refresh"), after 9.6 seconds of checks |
| One new poll (park 1, 48 rides, each reading received again), then `lakehouse refresh` | Exit 0 in 62.6 seconds (bronze 13.4, plan 9.6, steps 33.8): 1 dirty poll. `poll_log` and `wait_polls` inserted 1 and 48 rows and rewrote no file; `wait_readings` deleted and inserted 48 rows, rewriting 2 of its 58 files (the newest day's) and copying 16,925; `complete_polls` (44,823 rows) and `ride_versions` (319) rewritten; the newest day of each partitioned table compacted; peak 2.05 GiB. Time travel to version 0: those 48 readings went from 1 receipt to 2, last received 14:00 then 14:05 |
| `lakehouse check --against-full` | Exit 0 in 154.0 seconds: every partition of the six tables matched the scratch full refresh (`parks` by park, the others by UTC day: 29 days, and 4 for `ride_versions`); peak 2.5 GiB |
| A time-zone correction of park 6, a guard-style stop after `parks`, then `lakehouse refresh --isolated` | The plan stored 5,545 dirty polls (400 KB) and park 6. After the stop, a fresh time-zone diff found no park; the plan's time-travel view found park 6. The isolated refresh took the plan up (`resumed`), exit 0 in 68.9 seconds: `wait_polls` replaced 243,980 rows and `wait_readings` 121,996, each rewriting 55 of 57 files; one child at 3,425 MiB committed (cap 4,500 MB) and a 2,816 MiB working set; park 6's first poll moved from 07:00-04:00 to 06:00-05:00 local |
| `lakehouse check --against-full --isolated` | Exit 0 in 586.4 seconds: the Spark child built the scratch tables in 68.5 seconds at 3,357 MiB committed and handed over; the parent waited 510 seconds for memory; the DuckDB child compared in 6.2 seconds; every partition matched |
| DuckDB time travel | `delta_scan(path, version => N)` and `ATTACH ... (TYPE delta, VERSION N)` read a pinned version: what module 4 needs to pin a silver release |
| Branch | `git log --oneline module-3b-lakehouse..HEAD`: 7 commits, `ebd8b00` to `8abd1db` (the spec, the plan, then T1 to T5), then this record |

The copy (`data/demo-f3`) held the worktree's demo raw files (`ridequeues demo
--days 28`, seed 42, ending 2026-10-23 14:00 UTC), and the exercises added one
poll and one catalogue row; it and the toy tables were removed afterwards.

### Observations (2026-10-23)

- **A time-zone correction costs about a full refresh's I/O.** Every poll of
  the park is dirty, and every day's file holds every park, so the merges
  rewrote 55 of 57 files of each day-split table. On live data a correction of
  one of about 140 parks would rewrite all of silver's day folders.
- **A full refresh writes each day as two files** (`local[2]`), and the first
  merge into a day rewrites both; compaction then leaves one.
- **The checks before a plan cost about 10 seconds** even with nothing to do:
  each reads several Delta logs (the fingerprint's inputs, six silver histories,
  four bronze tables), about a second each on Windows.

### Not verified

- **Linux and Windows CI.** The branch has not been pushed.
- **Any live data**, so neither the hourly cadence nor its 10-minute budget:
  the pilot's new timings (`counts.pilot.refresh`) and an hourly `refresh
  --live` by hand for a day are rollout steps (3c spec Section 6), each with
  the owner's go-ahead.
- **More seeds of the property test** than seed 0 in this session (T4 ran 0 to
  9). After the review fixes, seeds 0 to 2 of the new generator (6 to 10
  changes) and the new default (0 and 1, 4 to 7 changes) ran; ten seeds of the
  new generator have not.

### Review fixes (newly verified, 2026-10-24 UTC)

A review of the branch reported six findings. Each was checked against the code
first, then fixed test-first: a failing test seen to fail, the fix, the test
and its neighbours passing, lint, format and mypy, one commit each (`ba0eeea` to
`541fabd`, 00:20 to 01:37 UTC on 2026-10-24). Same machine and versions as
above (Python 3.12.14, PySpark 4.2.0, delta-spark 4.4.1, DuckDB 1.5.5), Spark at
`local[2]` with a `2g` driver, one session at a time, each started once 4 GB of
RAM was available. All six findings were real; none was dismissed.

| Finding | Checked | Fix | Evidence |
| --- | --- | --- | --- |
| 1 (major). A resumed isolated refresh skipped the steps its journal listed by name, so a fresh plan could inherit another plan's finished steps | The reviewer's probe replayed the sequence (an earlier run's plan finished by the next run's first child, the job ended before the journal recorded `release`, a fresh plan stopped after `parks`, then a child that ran only `release`): four tables lacked rows a full refresh had, and the next refresh did nothing | The stored plan records its own finished steps (`done`, plan format 2); `apply_plan` skips exactly those; the CLI journals them instead of passing a skip list (`ba0eeea`) | `test_a_fresh_plan_never_inherits_another_plans_finished_steps` (CLI, children in-process) failed before the fix (`check --against-full`: 4 differing partitions) and passes after; the stop test resumes from the plan's own progress |
| 2. An isolated full refresh finished by a later child after a code change mixed two versions' tables and recorded the state | `run_silver` recorded the state whenever the sixth table was written, under the finishing child's fingerprint | Every silver commit keeps `{"fingerprint": ...}` in Delta's `userMetadata`; the finishing child compares the tables an earlier child wrote and, on a mismatch, removes the state, keeps the old release and fails (`038de50`) | `test_a_full_refresh_finished_under_other_code_records_no_state` failed against the old `silver.py` (no fingerprint on the commit) and passes; every table of an incremental refresh carries the state's fingerprint |
| 3. A run that took up an earlier run's plan left the bronze it had just landed for the next run | `_refresh_silver` applied the resumed plan and stopped | Such a plan is finished inside the run's `plan` unit, with the guards asked between its steps (`Child.must_stop`), then the refresh decides again (`c36968c`) | `test_a_refresh_finishes_an_earlier_runs_plan_then_plans_its_own_bronze` failed before (the `plan` unit was journaled at once) and passes, isolated (a child stopped inside the unit) and in one process; two decisions and `counts.refresh.earlier` in the record |
| 4. The fingerprint hashed only `silver.py` and `rules.py` | `silver_state.CODE` | `refresh.py` and `silver_state.py` added (`195f97d`); each edit of the four costs one full refresh | The fingerprint tests failed without the two inputs and pass |
| 5. Days the compaction budget left were compacted only if a later refresh wrote to them | The optimize step read only the days this run's commits added | The days left go into the plan's progress and then the state (`uncompacted`); the next refresh compacts them first (`541fabd`) | `test_days_the_compaction_budget_left_are_compacted_first_by_the_next_refresh` failed before (no `uncompacted` in the state) and passes |
| 6. The property test ran one seed | `NEW_SEEDS` defaulted to 1 | Two seeds of four to seven changes by default; the generator gains the review probe's inputs as kinds (`4ff52cb`) | See below |

**The property test.** A change cost 45 to 50 seconds here today (T4 measured
about 25 on a quieter PC), so one seed of the old 6 to 10 changes took 300 to
443 seconds. With the new generator (23 kinds: the 21 before, `new_park` and
`stuck_late_poll`, and changes landed as two bronze runs with `OPTIMIZE` and
`VACUUM` between), seeds 0 to 2 of 6 to 10 changes passed (25 changes, 21 of the
23 kinds, 8 of them as two bronze runs; 1,192 seconds). The new default, seeds 0
and 1 of 4 to 7 changes, passed in 210 and 248 seconds (9 changes, 14 kinds
including both new ones, 2 as two bronze runs). The reviewer's own probe script
(a new park through the catalogue, a late poll two days back on a stuck reading,
bronze `OPTIMIZE` and `VACUUM` between two bronze runs, NULL park and ride ids,
silver `OPTIMIZE` and `VACUUM` between refreshes, stops resumed from scratch)
had found every table equal before the fixes. The mutation check (walkthrough
F3.11 e) still bites with the new generator: with B dropped,
`test_every_incremental_refresh_equals_a_full_refresh[0]` failed after its fourth
change (a replay and a `stuck_late_poll`) and the one-two-one reading test after
its first refresh, both on `wait_readings` rows only the full refresh had (307.4
seconds); restored, both passed (335.7 seconds), and `git status` showed no
change to the code.

**Safety checks** (a second reviewer could not run them). `refresh` and `check
--against-full` refuse a dataset without `demo.json` unless `--live` is given
(exit 1 before the lock, Spark or any record; `test_a_dataset_that_is_not_a_demo_is_refused`
covers both), and `--live` refuses in this checkout, which lacks the module 2
follow-ups (`ridequeues.atomic_files`). A probe ran `refresh` (full), landed one
poll, ran `refresh` (incremental, 1 dirty poll) and `check --against-full` in
one process on a scratch 2-day demo holding a `state/` and a `warehouse/` with
sentinel JSON files, with Python audit hooks on every file open and directory
listing: all exit 0, silver matched the full refresh, nothing under `state/` or
`warehouse/` was opened or listed, and the only folders listed were the raw
datasets and their park folders, the lakehouse's checkpoint folders and three
silver `_delta_log` folders (at most 13 entries each). Without `demo.json`,
`refresh`, `check --against-full` and `refresh --isolated` all exited 1. The
guards read only psutil. The JVM's own reads are outside the hooks; the Python
code gives it only raw globs and lakehouse paths. The first probe, from a deeper
scratch folder, failed in DuckDB on a 262-character scratch path: the long-path
limit the build already met (plan, "Found in T5"), not a new problem.

**Walkthrough exercises c and d, again** (01:45 to 01:57 UTC, on a fresh copy
of the demo's raw files, removed afterwards). Every row count, table version,
file count and check matched the first run, but for three changes the fixes
made. The plan's records carry `done` (exercise c's: `[]`). The state carries
`uncompacted` (`{}` after the first, full refresh; F3.9 shows it). And exercise
d's isolated refresh, finding the plan of `lab-f3-stop` (stopped after `parks`),
finished it inside its `plan` unit from `poll_log` on (the plan records `parks`
as done), then decided again ("bronze has no commit since the last refresh"):
exit 0 in 98.8 seconds, one child at 3,393 MiB committed (cap 4,500 MB), two
decisions and `counts.refresh.earlier` in the record, and `parks` one version
lower in the release than in the first run (2, not 3), since it was not rebuilt
twice. `check --against-full`, plain and isolated, matched every partition.

**The lakehouse test files, once, at `541fabd`** (`$PY -m pytest
tests/test_lakehouse_*.py -rs -p no:cacheprovider`, 01:58 to 02:46 UTC): 297
passed, 1 skipped (`test_posix_fallback`, Linux and macOS only), in 2,888.5
seconds. That is 298 lakehouse tests, 7 more than the build's 291: six new
tests (the four the table names, `test_a_plan_keeps_its_own_finished_steps` and
`test_a_child_asks_the_guards_inside_a_unit_without_finishing_it`) and the
property test's second seed (seeds 0 and 1 took 198 and 287 seconds here).
Ruff lint and format and mypy passed (159 files formatted, no issues in 76
source files). The whole suite was not run again; CI has not run the branch (it
is not pushed).

### Merged with main (newly verified, 2026-10-24 UTC)

`origin/main` at `e6bbb70` was merged into this branch: 3a, 3b and 3c-B (PRs
#8, #9 and #10), the module 2 follow-ups (PR #6), the research notes (PR #7)
and the dbt freshness fix (PR #11). Git merged the code by itself except
`reset_paths` in `maintenance.py`, where both sides added pieces; the merge
keeps both: 3c-B's two evidence tables, with both folders' checkpoints and
seals, when either folder is named, and 3c-A's silver state, stored plan and
`_ckpt/s` on every reset, so an evidence reset also makes the next refresh a
full one (decision R4). `cli.py` and `supervisor.py` merged cleanly, and plain
`bronze`, `run` and `refresh` land the nine Parquet datasets, never the
evidence (3c decision C12). The 3c spec keeps this branch's Section 2 and
3c-B's Section 3 and decisions C10 to C13. In the walkthrough, part F3's
decisions W11 to W15 became W13 to W17, after 3c-B's W11 and W12. With PR #6
merged, `--live` no longer refuses on this branch; no live run was made.

Run in the worktree on the merge, with the next commit's change to
`test_start_failure_leaves_no_process` (it gives the killed gate the 10 seconds
`IsolatedChild.start` waits, as psutil's `wait` polls until Windows stops
listing the gate's id: with no time left it failed once in CI), on 2026-10-24
from 03:11 to 04:07 UTC, with the versions and Spark rules above, once 4 GB
was available:

| Check | Result |
| --- | --- |
| Ruff lint and format, mypy | Pass: 173 files formatted, no mypy issues in 80 source files |
| Whole suite, Spark included (`$PY -m pytest -rs -p no:cacheprovider`) | 723 passed, 4 skipped, 0 failed, in 3,357.9 seconds (56 minutes), with the same two dependency deprecation warnings. Of the 727 tests, 193 carry the `spark` marker and 310 are lakehouse tests. The skips are the three Azurite tests and `test_posix_fallback` (Linux and macOS only) |

Decisions to confirm: the 3c spec's Section 7 (C1 to C9), and the walkthrough's
[list](lakehouse_walkthrough.md#decisions-to-confirm) (W13 to W17 for part F3,
W11 to W15 until 3c-B's W11 and W12 were merged before them; R1 to R17
from the build and its review).

## Demonstration and report artifacts

The separate 28-day demo has 1,742,492 raw rows and 871,380 distinct readings across
eight parks and 311 recorded entries. Its queue values are explicitly synthetic.
The updated models include 196,511 chronological held-out forecast points and all
three model families/horizons. The demo quality run passed 81 dbt tasks with two
intentional gap/outlier warnings. Synthetic errors demonstrate the machinery,
not real-world predictive skill. The module 2 worktree demo, generated on 2026-09-29
(manifest `data/demo/demo.json`), reported the same 28 days, eight parks, 311
entries and 1,742,492 raw rows, and its dbt tests again gave 81 passes and the
same two warnings. The distinct-reading and forecast-point counts above were not
re-measured.

A real browser download produced the Efteling weekly HTML/CSV ZIP with its
`is_demo=true` manifest and five expected files. Current screenshots are
`docs/images/overview.png`, `planner.png`, and `directory.png`.

Machine-readable full-suite reports are `artifacts/test-results-final.xml` and
`artifacts/coverage-final.xml`. The final targeted run is
`artifacts/test-results-latefixes.xml`; `artifacts/test-verification-summary.json`
records the distinct test count across both runs. Runtime/dbt reports are under each dataset's
`warehouse/reports`. Generated databases, archives, and test artifacts are ignored
by version control. README commands reproduce the checks; install the Spark extra
and Java 17 for the real Spark tests.

## Deployment boundaries

Docker is unavailable here, so the supplied image/Compose configurations have
been parsed/reviewed but not built or run in Docker. Railway configuration and
persistent-volume instructions are prepared; no remote service, billing resource,
or public domain has been created. Snowflake SQL profiles/macros are supplied,
but loading and serving against a real Snowflake account are not implemented
by changing the profile alone.

The Windows task starts after this user signs in. Its configuration and launch
were checked; the PC was not deliberately rebooted. Collection cannot run while
this PC is off. Follow [deployment](deployment.md) for a persistent external host.

## Practice track (module 3P): scaffolding verified (2026-12-02 UTC)

The scaffolding of the [practice track](../practice/README.md) on branch
`pyspark-practice-track`, checked on this PC
(Windows, Python 3.12.14, PySpark 4.2.0, Delta Lake 4.4.1, Temurin JRE 17.0.18)
one JVM at a time after merging `origin/main` (including PRs #15 and #17):

| Check | Result |
| --- | --- |
| Every grader against the answer key (`pytest practice --answer-key`) | 142 passed, 0 failed, in 146.01 s (0:02:26) |
| Owner mode on the untouched stubs (`pytest practice`) | 32 passed, 110 skipped in 58.45 s: every exercise test "not started", none passed |
| RED per exercise (`--strict-stubs`) | 110 failed in 56.53 s: ex1 21 failed, ex2 43, ex3 22, ex4 13, ex5 11; none passed |
| Grading inside a running session (`grade("1a", answer_key=True)`) | 12 passed in 10.46 s, exit code 0; the Spark UI on `127.0.0.1:4040` only (`TCP 127.0.0.1:4040 0.0.0.0:0 LISTENING`) |
| Ruff, mypy, meta-tests | clean (`ruff check`, `ruff format --check` 232 files, `mypy` 80 source files; 29 pure meta + kit tests passed) |

Notes recorded during build and verification:

- **Found in T2 (`4127b97`):** `StructType.add("_source_row", "bigint")` raises
  `CANNOT_PARSE_DATATYPE` in PySpark 4.2 because `add` parses JSON type names,
  not SQL DDL aliases; `practice/ex1_dataframes/test_1a_read_raw.py` uses
  `"long"`.
- **Found in T10 (`4a62a5c`):** `grade()` passed `--basetemp=<root>/.test-tmp/grade/<ts>`
  without creating `.test-tmp/grade` first, so pytest's `TempPathFactory` raised
  `FileNotFoundError` on a fresh worktree; fixed `practice/_kit/grade.py` and
  `practice/conftest.py` to create the parent directory, covered by
  `test_grade_creates_missing_basetemp_parent` in `practice/_kit/test_kit.py`.
