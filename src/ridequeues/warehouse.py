"""Build isolated dbt databases and atomically publish immutable reader snapshots."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import subprocess
import sys
import time
import uuid
from collections.abc import Collection
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
from filelock import FileLock

from ridequeues.atomic_files import write_text_atomic
from ridequeues.build_pause import BuildsPaused, read_pause
from ridequeues.cleanup.interrupted import remove_interrupted_candidate
from ridequeues.cleanup.protections import read_holds
from ridequeues.compaction import RAW_DATASETS, compact_raw, compacted_batches, verify_batch
from ridequeues.config import Settings
from ridequeues.forecasting import refresh_forecasts
from ridequeues.ingestion.contracts import OPTIONAL_SCHEMAS, initialize_optional_raw

LOGGER = logging.getLogger(__name__)
RAW_TABLES = RAW_DATASETS
STORAGE_VERSION = 3
COMPACT_MIN_FREE_BYTES = 256 * 1024 * 1024
SCRATCH_TABLES = (
    "warehouse_dirty_sources",
    "warehouse_dirty_polls",
    "warehouse_dirty_parks",
    "warehouse_timezone_changes",
    "warehouse_ingestion_stats",
    *(f"raw_{name}_delta" for name in RAW_TABLES),
)


def read_build_status(settings: Settings) -> dict[str, object]:
    try:
        value = json.loads(
            (settings.state_dir / "warehouse_status.json").read_text(encoding="utf-8")
        )
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def _write_build_status(settings: Settings, status: dict[str, object]) -> None:
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    target = settings.state_dir / "warehouse_status.json"
    write_text_atomic(target, json.dumps(status, indent=2, default=str))


def _record_build_status(settings: Settings, status: dict[str, object]) -> None:
    """Write the build status, but never let a failed write fail or stop a build."""
    try:
        _write_build_status(settings, status)
    except OSError as error:
        LOGGER.warning(
            "Could not record the warehouse build status (%s); "
            "current.json remains the record of what is published",
            error,
        )


def _project_dir() -> Path:
    override = os.environ.get("RQ_DBT_PROJECT_DIR")
    candidates = (
        [Path(override)]
        if override
        else [Path(__file__).resolve().parents[2] / "dbt", Path.cwd() / "dbt"]
    )
    for candidate in candidates:
        if (candidate / "dbt_project.yml").is_file():
            return candidate.resolve()
    raise FileNotFoundError(
        "dbt project not found; deploy the dbt directory or set RQ_DBT_PROJECT_DIR"
    )


def published_database(settings: Settings) -> Path:
    """Resolve the published immutable database; never connect readers to a writer."""
    pointer = settings.warehouse_dir / "current.json"
    if not pointer.is_file():
        raise FileNotFoundError(
            "No published warehouse. Run `ridequeues demo` or `ridequeues build`."
        )
    document = json.loads(pointer.read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise ValueError("Published database pointer must be a JSON object")
    name = document.get("database")
    if not isinstance(name, str):
        raise ValueError("Published database pointer requires a string database name")
    versions = (settings.warehouse_dir / "versions").resolve()
    database: Path = (versions / name).resolve()
    if database.parent != versions or database.suffix != ".duckdb":
        raise ValueError("Invalid published database pointer")
    if not database.is_file():
        raise FileNotFoundError(f"Published database missing: {database}")
    return database


def _register_raw(candidate: Path, settings: Settings) -> dict[str, int]:
    """Append each committed compacted batch once to candidate-local raw tables."""
    initialize_optional_raw(settings)
    compact_raw(settings)
    batches = compacted_batches(settings)
    counts = {
        name: sum(b["source_count"] for b in batches if b["dataset"] == name) for name in RAW_TABLES
    }
    missing = [name for name, count in counts.items() if not count]
    if missing:
        raise FileNotFoundError(f"Raw schemas missing for {', '.join(missing)}")
    with duckdb.connect(str(candidate)) as connection:
        connection.execute("SET TimeZone='UTC'")
        staging_result = connection.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_name='stg_collection_log'"
        ).fetchone()
        assert staging_result is not None
        prior_staging = staging_result[0]
        connection.execute(
            "CREATE TABLE IF NOT EXISTS warehouse_loaded_batches (batch_id VARCHAR PRIMARY KEY,dataset VARCHAR,sha256 VARCHAR,row_count BIGINT,source_count BIGINT)"
        )
        known = {
            row[0]
            for row in connection.execute(
                "SELECT batch_id FROM warehouse_loaded_batches"
            ).fetchall()
        }
        new_rows = new_files = 0
        for name in RAW_TABLES:
            selected = [b for b in batches if b["dataset"] == name and b["batch_id"] not in known]
            existence_result = connection.execute(
                "SELECT count(*) FROM information_schema.tables WHERE table_name=?", [f"raw_{name}"]
            ).fetchone()
            assert existence_result is not None
            exists = existence_result[0]
            if selected:
                for batch in selected:
                    verify_batch(batch)
                paths = [b["absolute_path"] for b in selected]
                relation = connection.read_parquet(
                    paths, union_by_name=True, hive_partitioning=False
                )
                relation.create_view(f"incoming_{name}", replace=True)
                connection.execute(
                    f"CREATE OR REPLACE TABLE raw_{name}_delta AS SELECT * FROM incoming_{name}"
                )
                if exists:
                    old_columns = {
                        row[0] for row in connection.execute(f"DESCRIBE raw_{name}").fetchall()
                    }
                    for column, data_type, *_ in connection.execute(
                        f"DESCRIBE raw_{name}_delta"
                    ).fetchall():
                        if column not in old_columns:
                            escaped = column.replace('"', '""')
                            connection.execute(
                                f'ALTER TABLE raw_{name} ADD COLUMN "{escaped}" {data_type}'
                            )
                    connection.execute(
                        f"INSERT INTO raw_{name} BY NAME SELECT * FROM raw_{name}_delta"
                    )
                else:
                    connection.execute(f"CREATE TABLE raw_{name} AS SELECT * FROM raw_{name}_delta")
                connection.executemany(
                    "INSERT INTO warehouse_loaded_batches VALUES (?,?,?,?,?)",
                    [
                        (b["batch_id"], name, b["sha256"], b["row_count"], b["source_count"])
                        for b in selected
                    ],
                )
                connection.execute(f"DROP VIEW incoming_{name}")
                new_rows += sum(b["row_count"] for b in selected)
                new_files += sum(b["source_count"] for b in selected)
            else:
                connection.execute(
                    f"CREATE OR REPLACE TABLE raw_{name}_delta AS SELECT * FROM raw_{name} WHERE false"
                )
        hot_days = getattr(settings, "warehouse_hot_days", 0)
        if hot_days > 0:
            _apply_hot_window(connection, hot_days)
        connection.execute("""CREATE OR REPLACE TABLE warehouse_timezone_changes AS
            WITH catalogue AS (SELECT park_id,timezone FROM raw_parks QUALIFY row_number() OVER(PARTITION BY park_id ORDER BY observed_at DESC)=1),
            registry AS (SELECT park_id,timezone FROM raw_park_registry QUALIFY row_number() OVER(PARTITION BY park_id ORDER BY observed_at DESC)=1)
            SELECT coalesce(r.park_id,p.park_id) AS park_id,coalesce(r.timezone,p.timezone) AS timezone
            FROM catalogue p FULL OUTER JOIN registry r USING(park_id)""")
        if prior_staging:
            connection.execute("""DELETE FROM warehouse_timezone_changes c WHERE EXISTS
                (SELECT 1 FROM dim_park p WHERE p.park_id=c.park_id AND p.timezone=c.timezone)""")
        connection.execute("""CREATE OR REPLACE TABLE warehouse_dirty_parks AS
            SELECT DISTINCT park_id FROM (
                SELECT park_id FROM raw_wait_times_delta UNION ALL SELECT park_id FROM raw_collection_log_delta
                UNION ALL SELECT park_id FROM raw_parks_delta UNION ALL SELECT park_id FROM raw_ride_overrides_delta
                UNION ALL SELECT park_id FROM raw_park_registry_delta)""")
        connection.execute("""CREATE OR REPLACE TABLE warehouse_dirty_polls AS
            SELECT DISTINCT cycle_id,park_id FROM (
                SELECT cycle_id,park_id FROM raw_wait_times_delta UNION ALL SELECT cycle_id,park_id FROM raw_collection_log_delta
                UNION ALL SELECT cycle_id,park_id FROM raw_wait_times WHERE park_id IN (SELECT park_id FROM warehouse_timezone_changes)
            )""")
        connection.execute("""CREATE OR REPLACE TABLE warehouse_dirty_sources AS
            SELECT DISTINCT w.ride_id,w.source_updated_at FROM raw_wait_times w
            JOIN warehouse_dirty_polls p USING(cycle_id,park_id)""")
        if prior_staging:
            connection.execute("""INSERT INTO warehouse_dirty_sources
                SELECT DISTINCT w.ride_id,w.source_updated_at FROM raw_wait_times w
                WHERE w.park_id IN (
                    SELECT d.park_id FROM (
                        SELECT park_id,observed_at FROM raw_wait_times_delta
                        UNION ALL SELECT park_id,observed_at FROM raw_collection_log_delta
                    ) d JOIN (SELECT park_id,max(observed_at) AS latest_at FROM stg_collection_log GROUP BY 1) p USING(park_id)
                    WHERE d.observed_at<p.latest_at
                ) AND NOT EXISTS (
                    SELECT 1 FROM warehouse_dirty_sources s WHERE s.ride_id=w.ride_id AND s.source_updated_at=w.source_updated_at
                )""")
        connection.execute(
            "CREATE OR REPLACE TABLE warehouse_ingestion_stats AS SELECT ?::BIGINT AS files_loaded, ?::BIGINT AS raw_rows_loaded",
            [new_files, new_rows],
        )
    return counts


def _apply_hot_window(connection: duckdb.DuckDBPyConnection, hot_days: int) -> int:
    """Prune high-volume raw tables inside the candidate DB to the newest ``hot_days``.

    Raw files on disk are never modified. Dimension/reference tables (``raw_parks``,
    ``raw_park_registry``, ``raw_ride_overrides``, ``raw_holidays``) are retained whole.
    """
    anchor_row = connection.execute(
        "SELECT COALESCE((SELECT max(observed_at) FROM raw_wait_times), (SELECT max(observed_at) FROM raw_collection_log))"
    ).fetchone()
    if anchor_row is None or anchor_row[0] is None:
        return 0
    anchor: datetime = anchor_row[0]
    cutoff_ts = anchor - timedelta(days=hot_days)
    cutoff_date = cutoff_ts.date()
    pruned = 0
    for table, column, cutoff in (
        ("raw_wait_times", "observed_at", cutoff_ts),
        ("raw_wait_times_delta", "observed_at", cutoff_ts),
        ("raw_collection_log", "observed_at", cutoff_ts),
        ("raw_collection_log_delta", "observed_at", cutoff_ts),
        ("raw_cycle_log", "observed_at", cutoff_ts),
        ("raw_cycle_log_delta", "observed_at", cutoff_ts),
        ("raw_weather", "valid_at", cutoff_ts),
        ("raw_weather_delta", "valid_at", cutoff_ts),
        ("raw_operating_hours", "local_date", cutoff_date),
        ("raw_operating_hours_delta", "local_date", cutoff_date),
    ):
        before = connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()
        connection.execute(f'DELETE FROM "{table}" WHERE "{column}" < ?', [cutoff])
        after = connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()
        if before is not None and after is not None:
            pruned += int(before[0]) - int(after[0])
    if pruned:
        LOGGER.info(
            "Applied %d-day rolling hot window (cutoff %s): pruned %d raw rows from candidate DB",
            hot_days,
            cutoff_ts.isoformat(),
            pruned,
        )
    return pruned


def _build_fingerprint(settings: Settings) -> str:
    digest = hashlib.sha256()
    for path in sorted(_project_dir().rglob("*")):
        if (
            path.is_file()
            and path.suffix in {".sql", ".yml", ".csv"}
            and not any(part in {"target", "logs", "dbt_packages"} for part in path.parts)
        ):
            digest.update(path.relative_to(_project_dir()).as_posix().encode())
            digest.update(path.read_bytes())
    fingerprint_config: dict[str, object] = {
        "storage": STORAGE_VERSION,
        "stale": settings.stale_after_minutes,
        "gap": settings.gap_threshold_minutes,
        "threshold": settings.park_open_threshold,
        "is_demo": settings.is_demo,
        "origin": str(settings.raw_dir.resolve()),
        "forecast_training_days": settings.forecast_training_days,
        "forecast_min_days": settings.forecast_min_days,
    }
    hot_days = getattr(settings, "warehouse_hot_days", 0)
    if hot_days > 0:
        fingerprint_config["warehouse_hot_days"] = hot_days
    digest.update(json.dumps(fingerprint_config, sort_keys=True).encode())
    digest.update(Path(__file__).with_name("forecasting.py").read_bytes())
    for name, schema in OPTIONAL_SCHEMAS.items():
        digest.update(name.encode())
        digest.update(schema.serialize().to_pybytes())
    return digest.hexdigest()


def _run_dbt(
    candidate: Path, settings: Settings, report_dir: Path, run_tests: bool, history_due: bool = True
) -> None:
    variables = {
        "raw_dir": settings.raw_dir.resolve().as_posix(),
        "registered_raw": True,
        "stale_after_minutes": settings.stale_after_minutes,
        "gap_threshold_minutes": settings.gap_threshold_minutes,
        "park_open_threshold": settings.park_open_threshold,
        "is_demo": settings.is_demo,
        "forecast_training_days": getattr(settings, "forecast_training_days", 56),
        "forecast_min_days": getattr(settings, "forecast_min_days", 3),
    }
    project = _project_dir()
    environment = dict(
        os.environ,
        RIDEQUEUES_DBT_PATH=str(candidate),
        DBT_TARGET="duckdb",
        PYTHONIOENCODING="utf-8",
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        DO_NOT_TRACK="1",
    )
    base = [
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--target-path",
        str(report_dir / "target"),
        "--log-path",
        str(report_dir / "logs"),
        "--vars",
        json.dumps(variables),
        "--no-use-colors",
        "--no-partial-parse",
    ]
    # A fresh process isolates dbt's process-global runtime from Dagster and Streamlit.
    runner = "from dbt.cli.main import dbtRunner; import sys; r=dbtRunner().invoke(sys.argv[1:]); sys.exit(0 if r.success else 1)"
    commands = ["build"] if run_tests else ["seed", "run"]
    report_dir.mkdir(parents=True, exist_ok=True)
    minutes = settings.dbt_timeout_minutes
    for command in commands:
        selection = ["--exclude", "tag:history"] if command == "run" and not history_due else []
        try:
            completed = subprocess.run(
                [sys.executable, "-c", runner, command, *base, *selection],
                env=environment,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=minutes * 60,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            # subprocess.run has already killed dbt. Keep what it printed, as for any
            # other failure, and say which setting to change, so a slow build is not
            # mistaken for a broken model.
            printed = [
                part.decode("utf-8", "replace") if isinstance(part, bytes) else part
                for part in (error.stdout, error.stderr)
                if part
            ]
            (report_dir / f"{command}.log").write_text("".join(printed), encoding="utf-8")
            raise RuntimeError(
                f"dbt {command} ran longer than {minutes} minutes and was stopped; "
                f"raise RQ_DBT_TIMEOUT_MINUTES if builds now need longer. "
                f"dbt's log: {report_dir / 'logs' / 'dbt.log'}"
            ) from error
        (report_dir / f"{command}.log").write_text(
            completed.stdout + completed.stderr, encoding="utf-8"
        )
        if completed.returncode:
            raise RuntimeError(
                f"dbt {command} failed. See {report_dir / (command + '.log')}\n{completed.stdout[-10000:]}\n{completed.stderr[-2000:]}"
            )
        LOGGER.info("dbt %s succeeded; artifacts: %s", command, report_dir)


def _free_block_stats(connection: duckdb.DuckDBPyConnection) -> tuple[float, int]:
    """Return (free_ratio, free_bytes) for the primary database attached to ``connection``."""
    row = connection.execute(
        "SELECT block_size, total_blocks, free_blocks FROM pragma_database_size() LIMIT 1"
    ).fetchone()
    if row is None:
        return 0.0, 0
    block_size, total_blocks, free_blocks = int(row[0]), int(row[1]), int(row[2])
    if total_blocks <= 0 or free_blocks <= 0:
        return 0.0, 0
    return free_blocks / total_blocks, free_blocks * block_size


def _drop_scratch_tables(connection: duckdb.DuckDBPyConnection) -> None:
    """Drop build-only incremental scratch tables before checkpointing the published DB."""
    for table in SCRATCH_TABLES:
        connection.execute(f'DROP TABLE IF EXISTS "{table}"')


def _stage_canonical_mirror(published: Path, destination: Path) -> None:
    """Hard-link the CLI mirror when possible; copy only when linking is unsupported."""
    try:
        os.link(published, destination)
    except OSError:
        shutil.copy2(published, destination)


def _prune_versions(
    versions: Path, current: Path, retain: int = 2, held: Collection[str] = ()
) -> None:
    """Keep ``retain`` recent snapshots, held versions, and an hour's grace for readers."""
    held_set = set(held)
    databases = sorted(
        versions.glob("*.duckdb"), key=lambda path: path.stat().st_mtime, reverse=True
    )
    for old in databases[retain:]:
        if old == current or old.stem in held_set or time.time() - old.stat().st_mtime < 3600:
            continue
        try:
            old.unlink()
        except OSError:
            LOGGER.debug("An active reader retained %s", old)


def _raise_if_paused(settings: Settings) -> None:
    pause = read_pause(settings)
    if pause is not None:
        raise BuildsPaused(pause)


def build_warehouse(
    settings: Settings,
    *,
    run_tests: bool = False,
    refresh_history: bool | None = None,
    honor_pause: bool = False,
) -> Path:
    """Build all models, optionally run dbt tests, and publish only after success.

    Existing readers continue using their immutable database. A failed model or
    test never replaces current.json. The canonical parks.duckdb is a CLI mirror.

    Automatic builders pass ``honor_pause=True``: while builds are paused (see
    ``ridequeues.build_pause``) the build raises ``BuildsPaused`` before it writes or
    deletes anything. Manual builds leave it False and run anyway.
    """
    if (settings.data_dir / ".restore-incomplete").exists():
        raise ValueError("Dataset restore is incomplete; finish restore before building")
    if honor_pause:
        # Before the lock, so a paused builder never touches writer.lock at all.
        _raise_if_paused(settings)
    directory = settings.warehouse_dir.resolve()
    directory.mkdir(parents=True, exist_ok=True)
    with FileLock(str(directory / "writer.lock"), timeout=30):
        if honor_pause:
            # Again under the lock: a pause may have begun while this build waited for it.
            _raise_if_paused(settings)
        # Under the lock, a "running" status belongs to a build that was killed. Read it
        # before this build's own status replaces the only record of which version died.
        previous_status = read_build_status(settings)
        try:
            interrupted = remove_interrupted_candidate(settings, previous_status)
        except Exception:
            LOGGER.exception("Could not clean up after an interrupted build; continuing")
            interrupted = None
        version = datetime.now(UTC).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:8]
        builds, versions = directory / "builds", directory / "versions"
        builds.mkdir(exist_ok=True)
        versions.mkdir(exist_ok=True)
        candidate = builds / f"{version}.duckdb"
        report_dir = directory / "reports" / version
        started = time.monotonic()
        status: dict[str, object] = {
            "status": "running",
            "stage": "compaction",
            "version": version,
            "started_at": datetime.now(UTC).isoformat(),
        }
        if interrupted is not None:
            status["interrupted_build"] = interrupted
        _record_build_status(settings, status)
        try:
            fingerprint = _build_fingerprint(settings)
            previous_history: datetime | None = None
            incremental = False
            try:
                previous = published_database(settings)
                with duckdb.connect(str(previous), read_only=True) as reader:
                    state = reader.execute(
                        "SELECT fingerprint,history_refreshed_at FROM warehouse_build_state"
                    ).fetchone()
                    free_ratio, free_bytes = _free_block_stats(reader)
                    hot_span_exceeded = False
                    hot_days = getattr(settings, "warehouse_hot_days", 0)
                    if hot_days > 0:
                        span_row = reader.execute(
                            "SELECT min(observed_at), max(observed_at) FROM fact_wait_observation"
                        ).fetchone()
                        if span_row and span_row[0] is not None and span_row[1] is not None:
                            hot_span_exceeded = (span_row[1] - span_row[0]) > timedelta(
                                days=hot_days + 1
                            )
                if state and state[0] == fingerprint:
                    previous_history = state[1]
                    age_minutes_prev = (
                        (datetime.now(UTC) - previous_history).total_seconds() / 60
                        if previous_history
                        else float("inf")
                    )
                    history_due_if_incremental = run_tests or (
                        refresh_history
                        if refresh_history is not None
                        else age_minutes_prev >= getattr(settings, "analytics_refresh_minutes", 60)
                    )
                    compact_ratio = getattr(settings, "warehouse_compact_free_ratio", 0.25)
                    if history_due_if_incremental and hot_span_exceeded:
                        LOGGER.info(
                            "Refreshing warehouse with a fresh build to enforce %d-day rolling hot window",
                            hot_days,
                        )
                    elif (
                        history_due_if_incremental
                        and compact_ratio > 0
                        and free_ratio >= compact_ratio
                        and free_bytes >= COMPACT_MIN_FREE_BYTES
                    ):
                        LOGGER.info(
                            "Compacting warehouse with a fresh build: previous publication has "
                            "%.1f%% free blocks (%.1f MiB)",
                            free_ratio * 100,
                            free_bytes / (1024 * 1024),
                        )
                    else:
                        shutil.copy2(previous, candidate)
                        incremental = True
            except (FileNotFoundError, duckdb.CatalogException):
                pass
            age_minutes = (
                (datetime.now(UTC) - previous_history).total_seconds() / 60
                if previous_history
                else float("inf")
            )
            history_due = (
                run_tests
                or not incremental
                or (
                    refresh_history
                    if refresh_history is not None
                    else age_minutes >= getattr(settings, "analytics_refresh_minutes", 60)
                )
            )
            manifest = _register_raw(candidate, settings)
            with duckdb.connect(str(candidate)) as connection:
                semantic_result = connection.execute(
                    "SELECT (SELECT count(*) FROM warehouse_timezone_changes)+(SELECT count(*) FROM raw_ride_overrides_delta)"
                ).fetchone()
                assert semantic_result is not None
                semantic_changes = semantic_result[0]
            history_due = history_due or bool(semantic_changes)
            status.update(stage="models", incremental=incremental, history_refreshed=history_due)
            _record_build_status(settings, status)
            _run_dbt(candidate, settings, report_dir, run_tests, history_due)
            status.update(stage="forecasts")
            _record_build_status(settings, status)
            with duckdb.connect(str(candidate)) as connection:
                refresh_forecasts(connection, settings, evaluate=history_due)
            built_at = datetime.now(UTC).isoformat()
            history_refreshed_at = datetime.now(UTC) if history_due else previous_history
            with duckdb.connect(str(candidate)) as connection:
                connection.execute("SET TimeZone='UTC'")
                connection.execute(
                    "CREATE OR REPLACE TABLE warehouse_metadata AS SELECT ?::VARCHAR AS version, ?::TIMESTAMPTZ AS built_at, ?::BOOLEAN AS is_demo, ?::BOOLEAN AS tests_run, ?::BOOLEAN AS incremental, ?::TIMESTAMPTZ AS history_refreshed_at, files_loaded,raw_rows_loaded FROM warehouse_ingestion_stats",
                    [
                        version,
                        built_at,
                        settings.is_demo,
                        run_tests,
                        incremental,
                        history_refreshed_at,
                    ],
                )
                connection.execute(
                    "CREATE OR REPLACE TABLE warehouse_build_state AS SELECT ?::VARCHAR AS fingerprint,?::TIMESTAMPTZ AS history_refreshed_at",
                    [fingerprint, history_refreshed_at],
                )
                _drop_scratch_tables(connection)
                connection.execute("CHECKPOINT")
            published = versions / candidate.name
            os.replace(candidate, published)
            canonical_temp = directory / f".{version}.canonical.tmp"
            _stage_canonical_mirror(published, canonical_temp)
            try:
                os.replace(canonical_temp, settings.warehouse_path.resolve())
            except PermissionError:
                canonical_temp.unlink(missing_ok=True)
                LOGGER.warning(
                    "Canonical CLI database is held open; immutable dashboard snapshot published successfully"
                )
            pointer = {
                "version": version,
                "database": published.name,
                "built_at": built_at,
                "is_demo": settings.is_demo,
                "tests_run": run_tests,
                "raw_file_counts": manifest,
                "incremental": incremental,
                "history_refreshed_at": history_refreshed_at.isoformat()
                if history_refreshed_at
                else None,
            }
            # Strict: if this replace still fails after the retries, the build fails and
            # readers keep the previous publication.
            write_text_atomic(
                directory / "current.json",
                json.dumps(pointer, indent=2),
                temporary=directory / f".{version}.pointer.tmp",
            )
            held_versions: set[str] | None
            try:
                held_versions = set(read_holds(settings))
            except (OSError, ValueError) as error:
                LOGGER.warning(
                    "Could not read retention holds (%s); skipping version pruning", error
                )
                held_versions = None
            if held_versions is not None:
                _prune_versions(
                    versions,
                    published,
                    retain=getattr(settings, "warehouse_retain_versions", 2),
                    held=held_versions,
                )
            status.update(
                status="succeeded",
                stage="published",
                database=str(published),
                completed_at=datetime.now(UTC).isoformat(),
                elapsed_seconds=round(time.monotonic() - started, 3),
            )
            _record_build_status(settings, status)
            return published
        except BaseException as error:
            try:
                status.update(
                    status="failed",
                    completed_at=datetime.now(UTC).isoformat(),
                    error=str(error)[-5000:],
                    elapsed_seconds=round(time.monotonic() - started, 3),
                )
                _record_build_status(settings, status)
            finally:
                # A lost status write must never leave the unpublished candidate behind.
                candidate.unlink(missing_ok=True)
                Path(str(candidate) + ".wal").unlink(missing_ok=True)
            raise
