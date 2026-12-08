# Ingestion: where the data comes from

This explains how RideQueues collects its data: what starts it, what it asks
for, and what lands on disk. It is the starting point for the
[PySpark lakehouse](lakehouse_walkthrough.md)
module, which will read these files, and it explains why backups and rebuilds
deal with millions of small files. Backups themselves are covered in the
[backup walkthrough](backup_walkthrough.md).

The exercises in §8 only **read** the live dataset. Never edit or delete files
under `data/live/raw/`: they are the evidence, and the backup stops if one
changes.

**Numbers as of 2026-09-26:** 141 parks, polled every 5 minutes since
2026-09-10; 20.7 million wait-time readings for 4,937 rides; about 2.7 million
files under `raw/` and `enrichment/`.

---

## 1. The sources

| Source | What it provides | How often | Where it lands |
| --- | --- | --- | --- |
| [Queue-Times](https://queue-times.com) public API | The **current** posted wait and open/closed status of every ride in a park, and the list of parks | Every 5 minutes per park; park list daily | `raw/evidence`, `raw/wait_times`, `raw/collection_log`, `raw/parks` |
| [Open-Meteo](https://open-meteo.com) | Weather at each park's coordinates, including reanalysis back to January 1 | Hourly | `raw/weather` |
| [Nager.Date](https://date.nager.at) | Public holidays per country and year | Enrichment job | `raw/holidays` |
| [ThemeParks.wiki](https://themeparks.github.io) | Published park operating hours, matched to parks by name and location | Schedules every 6 hours | `raw/operating_hours` |
| A one-off attributed import | 210 daily park summaries from before collection began | Once | `enrichment/history` |

The enrichment sources also keep their original responses in
`raw/enrichment_evidence`. [Enrichment sources](enrichment_sources.md) explains
the matching rules and attribution.

**Queue-Times is the one that matters.** It only ever says what the waits are
*now*: there is no way to ask later what a ride's wait was on Sept 12 at 3 pm.
Every poll this PC saves is the only record of that moment, which is why the
raw files are backed up forever and everything built from them is not.

## 2. What starts it (and why VS Code does not matter)

VS Code is only an editor. Collection is started by Windows:

```text
You sign in to Windows
  → scheduled task RideQueues-04340012            (deploy/install-startup.ps1)
    → deploy/run-local.ps1, hidden window
      → python -m ridequeues.service              supervisor (service.py)
         ├─ ridequeues.cli watch --raw-only       collector, every 5 minutes
         ├─ ridequeues.cli enrichment-watch       weather, holidays, hours
         ├─ ridequeues.cli model-watch            compaction + warehouse build
         ├─ ridequeues.cli backup-watch           daily backup
         ├─ ridequeues.cli api                    local read-only API
         └─ streamlit run app.py                  dashboard, localhost:8501
```

- The task runs **at sign-in**. The supervisor does not restart workers: if any
  worker exits, the supervisor stops everything and exits too. Started by the
  task, `run-local.ps1` waits for it, so the task sees a failure and Task
  Scheduler starts it again, up to five times, a minute apart.
- Started by hand with `.\deploy\run-local.ps1 -Detached`, nothing watches the
  service: a crash stops collection until the next sign-in. To restart it with
  crash recovery, use `Start-ScheduledTask -TaskName RideQueues-04340012`
  instead.
- The supervisor puts all children in a Windows *job object*, so stopping it
  (`deploy/stop-local.ps1`) stops every worker with it.
- Collection stops when the PC is shut down, asleep or signed out, and resumes at
  the next sign-in. Sept 15 shows this: only 13 of 24 hours were collected.
- Each worker holds a lock file in `state/` (`worker-collector.lock` …) so two
  copies can never run at once, for example the service plus a manual
  `ridequeues watch`.

## 3. One collection cycle

`src/ridequeues/ingestion/collector.py`, `collect_cycle`:

```mermaid
sequenceDiagram
    participant C as Collector
    participant Q as queue-times.com
    participant D as data/live
    C->>D: read state/catalogue.json (refresh daily)
    opt catalogue older than 24 h
        C->>Q: GET /parks.json
        C->>D: raw/parks/…parquet, state/catalogue.json
    end
    loop each of 141 parks, ≥ 2 s apart
        C->>Q: GET /parks/{id}/queue_times.json
        Q-->>C: JSON: lands → rides (wait_time, is_open, last_updated)
        C->>D: raw/evidence/…json + …metadata.json  (exact bytes, first)
        C->>D: raw/wait_times/…parquet               (parsed rows)
        C->>D: raw/collection_log/…parquet           (audit row)
    end
    C->>D: raw/cycle_log (heartbeats as it goes)
```

1. **Which parks.** `RQ_PARK_SELECTION_MODE=all` in `.env` means every park in
   the Queue-Times catalogue that is enabled in the local registry
   (`state/registry.sqlite`). The Park directory page can disable one.
2. **Politeness.** Every request, from any process, waits until 2 seconds after
   the previous one started (`pace_request`, using `state/request_pacing.json`
   and a lock). Requests carry a User-Agent with your contact email. A 429 or
   5xx is retried with exponential backoff, or after the server's `Retry-After`
   if it sends one, within a 60-second budget per request.
3. **Evidence first.** The response bytes are saved *before* parsing, with a
   metadata file (URL, attempt, request and receipt times, HTTP status,
   response headers, SHA-256). Even a response the parser rejects is kept.
4. **Parsing.** `parsing.py` validates the known fields with pydantic and turns
   each ride into one row: `ride_id`, `ride_name`, `land_id`, `land_name`,
   `wait_minutes`, `is_open`, `source_updated_at` (when Queue-Times last
   updated that ride) and `observed_at` (when we received it). Unusual values
   (stale readings, 300-minute outliers) are kept, not cleaned; cleaning is the
   warehouse's job. The ride's full JSON is kept in `payload_json`.
5. **Audit.** One `collection_log` row per park per cycle records success or
   the error, HTTP status, ride count and duration, so gaps are explainable.
6. **Isolation.** A failing park is logged and the cycle moves on.

**Timing.** 141 parks at 2 seconds each is about 4.7 minutes, so a cycle nearly
fills its 5-minute slot. The loop waits only for what remains of the 5 minutes
(`cli.py`, `_watch`); when a cycle runs long, the next starts late. That is why
recent days show about 280 cycles instead of the theoretical 288.

## 4. What lands on disk

Every file is written **once and never changed**: written to a temporary name,
flushed to disk, then published with a hard link that fails if the name already
exists (`storage.py`, `atomic_bytes`). File names start with the receipt time,
then the cycle ID, then a random ID:

```text
data/live/raw/
  evidence/park_id=6/dt=2026-09-26/174711884216_89b9002f…_9d6c8406….json            5.9 KB
  evidence/park_id=6/dt=2026-09-26/174711884216_89b9002f…_9d6c8406….metadata.json   1.7 KB
  wait_times/park_id=6/dt=2026-09-26/174711884216_89b9002f…_d688c52b….parquet       7.0 KB
  collection_log/park_id=6/dt=2026-09-26/174711884216_89b9002f…_74b2ad27….parquet   2.6 KB
           │         │            │            │          │
       dataset    park       UTC date    17:47:11.884216   cycle ID
```

The `park_id=` and `dt=` folder names are *Hive-style partitions*: tools like
DuckDB and Spark read them as columns and can skip folders a query does not
need.

| Folder | Files (2026-09-26) | Written by |
| --- | --- | --- |
| `raw/evidence` | 1,259,688 | Collector: response + metadata per park per cycle |
| `raw/wait_times` | 629,837 | Collector |
| `raw/collection_log` | 629,969 | Collector |
| `raw/cycle_log` | 8,735 | Collector heartbeats |
| `raw/enrichment_evidence` | 72,486 | Enrichment worker |
| `raw/weather` | 30,388 | Enrichment worker |
| `raw/operating_hours` | 5,306 | Enrichment worker |
| `raw/parks`, `holidays`, `park_registry`, `ride_overrides` | small | Collector, enrichment, your curation |
| `enrichment/history` | 4,163 | One-off import |
| `state/` | ~15 | Mutable: registry, preferences, pacing, job status, `enrichment.sqlite` |

**Why millions of files.** 141 parks × ~280 cycles × 4 files is about
**160,000 new files a day**, averaging about 7 KB. Tiny immutable files are the
simplest way to make every poll durable and independent, but every tool that
walks them pays a per-file cost: the backup scan, compaction, a restore
(3½ hours to write 2.5 million files) and a rebuild from scratch (12+ hours).

## 5. From raw files to the dashboard

```text
raw/ (tiny immutable files)
  → compaction (compaction.py): new raw files are appended into larger Parquet
    batches under compacted/, recorded in compacted/manifest.sqlite
    (9,407 files, 1.2 GB; the parsed datasets only, not the JSON evidence)
  → warehouse build (warehouse.py + dbt): new batches are loaded into a fresh
    DuckDB database, models run, and it is published as
    warehouse/versions/<version>.duckdb, pointed to by warehouse/current.json
  → dashboard and API read the published database only
```

`model-watch` runs this every few minutes. It is incremental: each run only
compacts and loads what is new, which is why it is quick day to day but takes
hours after a restore, when everything is new at once.

## 6. How this connects to later modules

- **Backups (module 1)** copy `raw/`, `enrichment/` and `state/` only; everything
  in §5 is rebuildable.
- **Repository hygiene (module 2)** is where local retention of tiny raw files
  gets decided, once remote copies are guaranteed.
- **PySpark (module 3)** replaces compaction and the silver-layer dbt models
  with Spark Structured Streaming over these folders. It is the local version of
  Databricks Auto Loader: each run picks up only new files, tracked by a
  checkpoint. The collector itself stays in Python, because Spark is not an
  HTTP client.

## 7. Glossary

| Term | Meaning |
| --- | --- |
| Poll | One request for one park's current waits |
| Cycle | One pass over all selected parks, sharing a `cycle_id` |
| Evidence | The exact response bytes plus receipt metadata |
| Catalogue | Queue-Times' list of parks (`/parks.json`), cached for a day |
| Registry | Local park settings: enabled or disabled, overrides |
| Hive partition | A `name=value` folder that tools read as a column |
| Compaction | Merging many small files into fewer large ones without changing rows |
| Supervisor | `ridequeues.service`, which starts and restarts the workers |

## 8. Exercises

Run these in PowerShell from `D:\Repos\RideQueues`. They only read files.
Python snippets are piped in with `@' … '@ | .\.venv\Scripts\python.exe -`
because PowerShell 5.1 mangles quotes inside `python -c`.

1. **What is running right now?**
   ```powershell
   Get-ScheduledTask -TaskName 'RideQueues-*' | Get-ScheduledTaskInfo | Select-Object TaskName, LastRunTime
   Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object CommandLine -match 'ridequeues|streamlit' | Select-Object ProcessId, CommandLine
   ```
   Each worker appears twice: the `.venv` launcher and the Python it starts. Match
   them to the tree in §2.

2. **Take one poll apart.**
   ```powershell
   $day = (Get-Date).ToUniversalTime().ToString('yyyy-MM-dd')
   $poll = Get-ChildItem "data\live\raw\wait_times\park_id=6\dt=$day" | Sort-Object Name | Select-Object -Last 1
   $cycle = $poll.Name.Split('_')[1]
   foreach ($d in 'evidence', 'wait_times', 'collection_log') {
     Get-ChildItem "data\live\raw\$d\park_id=6\dt=$day" -Filter "*$cycle*" | ForEach-Object { "{0,-15} {1,6} bytes  {2}" -f $d, $_.Length, $_.Name }
   }
   ```
   Open the `.json` and `.metadata.json` in VS Code (read only). Then read the
   Parquet file:
   ```powershell
   $env:POLL = $poll.FullName
   @'
   import os, duckdb
   print(duckdb.sql(f"select ride_name, wait_minutes, is_open, source_updated_at, observed_at from read_parquet('{os.environ['POLL']}') order by wait_minutes desc limit 5"))
   '@ | .\.venv\Scripts\python.exe -
   ```
   Which park is 6? How far apart are `source_updated_at` and `observed_at`, and
   what does that say about how fresh Queue-Times' data is?

3. **Find the gaps.** Collection per day from the published warehouse:
   ```powershell
   @'
   import json, duckdb
   db = "data/live/warehouse/versions/" + json.load(open("data/live/warehouse/current.json"))["database"]
   con = duckdb.connect(db, read_only=True)
   print(con.sql("""
     select cast(timezone('UTC', observed_at) as date) as day, count(distinct cycle_id) as cycles,
            count(distinct date_part('hour', timezone('UTC', observed_at))) as active_hours,
            round(avg(case when error is null then 1 else 0 end) * 100, 1) as ok_pct
     from raw_collection_log group by 1 order by 1"""))
   '@ | .\.venv\Scripts\python.exe -
   ```
   Find Sept 15. What was the PC doing? (Windows Event Viewer → System log,
   filtered for Kernel-Power, shows sleeps and shutdowns.)

4. **Watch the pacing.**
   ```powershell
   1..5 | ForEach-Object { Get-Content data\live\state\request_pacing.json; Start-Sleep -Milliseconds 1500 }
   ```
   The number is the Unix time the last request started. How far apart are
   consecutive values? If it does not change, you caught the pause between
   cycles; try again in a minute. `Get-Content artifacts\service.stderr.log -Tail 3`
   shows the end of each cycle (`cycle_complete successes=141 …`).

5. **Count a day.** How many files did park 6 produce today, per dataset?
   ```powershell
   Get-ChildItem "data\live\raw\*\park_id=6\dt=$day" -File | Group-Object { $_.Directory.Parent.Parent.Name } | Select-Object Name, Count
   ```
   Multiply by 141 parks and compare with the ~160,000 files a day in §4.

6. **Raw versus compacted.** Compare `(Get-ChildItem data\live\compacted\wait_times -Recurse -File).Count`
   with the 629,837 raw `wait_times` files. Same rows, far fewer files: this is
   the problem module 3 addresses at ingestion time.
