# PySpark practice track (module 3P)

You write the PySpark; a grader says when it is right; a review says whether it
is good. Module 3 (the lakehouse) serves as the reference implementation. Here
you rebuild its core in twelve small steps, each a dbt model you already know,
then build one feature of your own. Module 3 is the answer key: open an
exercise's `answer_key.py`, and module 3's code, only after you pass.

## One step, start to finish

1. Read the step in the exercise's `BRIEF.md`.
2. Explore in the exercise's notebook: `show()` the trap rows, run dbt's SQL
   beside them, predict a plan, then read `explain()` and the Spark UI.
3. Write the step's functions in the exercise's module (`windows.py`, say).
   The notebook picks up your edits without a restart.
4. Grade in the notebook: `grade("2a")`. A failure names the rule, shows your
   rows against the expected ones, and points to the brief's hint.
5. Shut the kernel down, then run the grader once in a terminal (below).
6. `uv run ruff format practice` and `uv run ruff check --fix practice`; clear
   the notebook's outputs; commit; open a pull request with the `owner-task.md`
   template (the review workflow says how).
7. After the review, merge, read the brief's "After you pass", and mark the
   step Reviewed in the table below.

## Set up once

- Open `.worktrees/pyspark-practice` in its own VS Code window (File, Open
  Folder). Never the main checkout: the live service runs from it.
- `uv sync --frozen --extra spark --extra azure --group notebook`. A sync
  without `--group notebook` removes the notebook kernel, as one without
  `--extra spark` removes PySpark.
- Java 17 (`JAVA_HOME`), and once per PC `uv run ridequeues lakehouse setup`
  (the Delta jars and DuckDB's delta extension).
- Install VS Code's Jupyter and Ruff extensions (the workspace recommends both).
  Open `ex1_dataframes/ex1_explore.ipynb`, choose Select Kernel, Python
  Environments, `.venv`, and run the setup cell: it prints the Spark UI's
  address, http://127.0.0.1:4040.

## Grading

In a notebook, on the kernel's own Spark session:

```python
grade("1a")  # one step, without the dbt comparison
grade("1a", exam=True)  # with it (builds dbt's warehouse once, about 20 s)
grade("1", answer_key=True)  # watch module 3 pass a whole exercise
```

In a terminal, with the notebook's kernel shut down (one JVM at a time):

```bash
uv run --extra spark pytest practice/ex1_dataframes/test_1a_read_raw.py -rs
uv run --extra spark pytest practice/ex1_dataframes -rs -m "not exam"   # the fast loop
uv run --extra spark pytest practice/ex1_dataframes -rs -k rule_2       # one rule
```

A step you have not started reports "not started" (a skip). A failure reads like
this: the rule's name and its dbt line, your rows beside the expected ones (times
as UTC text), and "Stuck? BRIEF.md, Rule 2, Hint 1". Open hints one at a time.

## Sharing this PC

- **One JVM at a time.** A notebook kernel holds one until you shut it down
  (`spark.stop()` does not end it). `grade()` uses the kernel's; a terminal run
  starts its own, so shut the kernel down first. The grader refuses to start a
  second one.
- Never while a lakehouse command or the live service's tested dbt build is
  running: the grader refuses those too, and less than 3 GiB of free memory.
- Small data only: hand-made rows, the edge-case dataset, a 3-day demo. Never
  `data/live`.

## House rules

- Never edit a grader, `_kit/` or `conftest.py` to make a test pass. If you
  think a grader is wrong, say so in your pull request.
- Your code imports nothing from `ridequeues.lakehouse` (from exercise 4,
  `ridequeues.lakehouse.sources` is allowed) and no answer key.
- Plain DataFrame code: no Python UDFs, RDDs, `sparkContext`, `cache`,
  `persist` or `spark.conf.set`. It then runs unchanged on Databricks.
- Never edit `silver.py`, `rules.py`, `refresh.py` or `silver_state.py`, not
  even a comment: they are silver's fingerprint, and one edit forces a full
  rebuild of the live lakehouse.

## Progress

The single source of truth for each step's status: Not started, In progress,
Passed, Reviewed.

| Step | Exercise | The dbt you know | The Spark you learn | Time | Status | Pull request | Date |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1a | Read the raw files | `raw_table()` | declared schemas, `_metadata`, laziness, `explain()` | 2 h | Not started | | |
| 1b | Quality flags | `stg_wait_times`' flags | column expressions, `when`, `coalesce`, NULL logic | 2 h | Not started | | |
| 2a | First rows | `stg_*`'s `row_number()` | `Window`, NULL ordering, one shuffle for two windows | 2.5 h | Not started | | |
| 2b | Complete polls | `int_complete_polls` | `groupBy`, joins on names, broadcast joins | 2 h | Not started | | |
| 2c | Readings | `fact_wait_observation` | ordered and unordered windows on one partition | 3 h | Not started | | |
| 3a | Islands | `dim_ride`'s first CTEs | `lag`, a running `sum`, raw-value groups | 2.5 h | Not started | | |
| 3b | Versions | `dim_ride`'s SCD2 | `lead`, retired rows, `md5` keys | 3 h | Not started | | |
| 3c | Prove it | `dim_ride` | Delta writes, time travel, your chain equals dbt | 2 h | Not started | | |
| 4a | Land the parks | the loaded-batch ledger | Structured Streaming, checkpoints, `availableNow` | 3 h | Not started | | |
| 4b | Recovery | the ledger, when it disagrees | `txn`, lost checkpoints, path spelling | 2.5 h | Not started | | |
| 5a | Replace polls | `delete+insert` | Delta `MERGE`, pruning, metrics | 3 h | Not started | | |
| 5b | Keep it current | dirty polls | time travel, incremental equals full | 4 h | Not started | | |
| C | Capstone: park sessions | `int_park_polls`, `int_park_sessions` | a feature from design note to proof | 15-20 h | Not started | | |

## After you pass

Each brief's "Read after you pass" names the module-3 function your step
rebuilds, with its lines. Compare: where does module 3 differ from yours, and
why? The review's closing note points at one or two differences worth
understanding.

## How CI keeps the graders honest

On every pull request and push to main, CI runs every grader against the answer
key (module 3), so a change to module 3 or to a grader that breaks the track
fails its own pull request. On your pull requests (branches named `practice/...`)
it then grades your code on Linux, so a review rarely needs a JVM on this PC.
