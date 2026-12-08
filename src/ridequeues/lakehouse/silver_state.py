"""Silver's state: what a refresh read from bronze and wrote, and the release readers pin.

Part 3c keeps silver current incrementally: a refresh reads only the bronze rows
added since the last one and rewrites only the silver rows they change, and must
end with exactly the tables a full refresh would build (3c spec Section 2). For
that it needs a record of where the last refresh stopped, ``_state/silver.json``:

- ``bronze``: for each bronze table silver is built from (``silver.BRONZE_INPUTS``),
  the version silver read, that commit's time, and the table's Delta *table id*.
  Every Delta commit makes a new *version* of its table, numbered from 0, and
  reading ``versionAsOf`` a version (*time travel*) gives the table exactly as
  that commit left it. A full refresh reads each bronze table at the version it
  records, so the next refresh can read exactly the commits after it. A table
  deleted and created again (``lakehouse reset``) gets a new id and starts again
  at version 0, so a version means nothing without its table's id. A table
  bronze has not created yet is recorded as ``null``.
- ``silver``: each silver table's version after the refresh.
- ``fingerprint``: a SHA-256 over everything besides bronze's rows that decides
  silver's (``fingerprint_inputs``). The inputs are kept beside it, so a reason
  can name the one that changed.
- ``full_refresh_at``: when the last full refresh finished.
- ``uncompacted``: the days of each day-partitioned table that the last
  incremental refresh's compaction budget left, which the next refresh compacts
  first (``refresh._Work.optimize``).

A refresh, full or incremental (``refresh.apply_plan``), writes this record last,
then the *silver release*, ``silver/_release.json``: the six tables' versions
(``record``). Readers (module 4) read each
table at the version its release names, never the latest, so they never see a
refresh that has replaced some tables and not yet the others. Each file is
replaced in one step (``layout.write_json``): a reader sees the old file or the
new one, never half of either.

``needs_full_refresh`` says why the record cannot be trusted, when it cannot, so
that silver must be rebuilt from all of bronze.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

from ridequeues.config import Settings
from ridequeues.lakehouse.layout import Lakehouse, _absolute, write_json
from ridequeues.lakehouse.rules import dbt_var
from ridequeues.lakehouse.silver import BRONZE_INPUTS, TABLES
from ridequeues.lakehouse.sources import SOURCES

if TYPE_CHECKING:
    from delta.tables import DeltaTable
    from pyspark.sql import SparkSession

# The code that decides silver's rows, hashed by content; the files sit beside this one.
# The builders and dbt's rules, then the incremental refresh's dirty sets and merges and
# the state they trust (added after the 3c-A review): each edit, even of a comment,
# costs one full refresh, the price of never forgetting to raise a version number.
CODE = ("silver.py", "rules.py", "refresh.py", "silver_state.py")
# A bronze commit silver has not read that is older than this makes the next refresh a
# full one. VACUUM deletes a file a week after a commit removed it (Delta's default
# retention), and a stream that reaches a commit whose files are gone fails (part
# 3c's review, finding 3): 6 days leaves a day to spare.
UNREAD_LIMIT = timedelta(days=6)
# Commits that change no row: OPTIMIZE rewrites small files as larger ones holding
# the same rows, and VACUUM logs its start and its end as commits of their own.
KEEPS_ROWS = frozenset({"OPTIMIZE", "VACUUM START", "VACUUM END"})
# Delta's session setting whose text every commit made in the session keeps as its
# userMetadata, the free-text column of DESCRIBE HISTORY (``tagged``).
COMMIT_METADATA = "spark.databricks.delta.commitInfo.userMetadata"
# How many of a table's newest commits ``written_under`` looks through for the last
# one that changed rows: a refresh adds at most two that keep them (OPTIMIZE, and
# VACUUM's pair), so 20 is plenty, and DESCRIBE HISTORY of a few is fast.
HISTORY_LOOK = 20
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class BronzeInput:
    """One bronze table as silver read it: which table, at which version, committed when."""

    table_id: str  # Delta's id for the table, new each time it is created
    version: int
    commit_time: datetime  # in UTC

    def to_json(self) -> dict[str, Any]:
        return {
            "table_id": self.table_id,
            "version": self.version,
            "commit_time": self.commit_time.isoformat(),
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> BronzeInput:
        return cls(
            table_id=str(data["table_id"]),
            version=int(data["version"]),
            commit_time=datetime.fromisoformat(data["commit_time"]),
        )


@dataclass(frozen=True)
class Pin:
    """What a full refresh fixes as it starts: bronze's versions, and the fingerprint's inputs."""

    bronze: dict[str, BronzeInput | None]  # None: bronze has no such table yet
    inputs: dict[str, Any]

    @property
    def versions(self) -> dict[str, int]:
        """The version to read each bronze table at (``silver.read_bronze``)."""
        return {name: read.version for name, read in self.bronze.items() if read is not None}


@dataclass(frozen=True)
class SilverState:
    """``_state/silver.json``: what the last refresh read and wrote, and under what."""

    fingerprint: str
    inputs: dict[str, Any]  # what the fingerprint hashes (fingerprint_inputs)
    bronze: dict[str, BronzeInput | None]
    silver: dict[str, int]  # each silver table's version
    full_refresh_at: datetime
    # The days (ISO dates, "null" for NULL) of each partitioned table that the last
    # incremental refresh's compaction budget left: the next refresh compacts them first.
    uncompacted: dict[str, list[str]] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        return {
            "fingerprint": self.fingerprint,
            "fingerprint_inputs": self.inputs,
            "bronze": {
                name: None if read is None else read.to_json() for name, read in self.bronze.items()
            },
            "silver": self.silver,
            "full_refresh_at": self.full_refresh_at.isoformat(),
            "uncompacted": self.uncompacted,
        }

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> SilverState:
        return cls(
            fingerprint=str(data["fingerprint"]),
            inputs=dict(data["fingerprint_inputs"]),
            bronze={
                name: None if read is None else BronzeInput.from_json(read)
                for name, read in data["bronze"].items()
            },
            silver={table: int(version) for table, version in data["silver"].items()},
            full_refresh_at=datetime.fromisoformat(data["full_refresh_at"]),
            uncompacted={
                str(table): [str(day) for day in days]
                for table, days in data.get("uncompacted", {}).items()
            },
        )


class _Latest(NamedTuple):
    """A Delta table, with its latest version and when that version was committed."""

    table: DeltaTable
    version: int
    committed: datetime


def pin(settings: Settings, spark: SparkSession) -> Pin:
    """Each bronze table silver reads, at its latest version now, and the fingerprint's inputs."""
    lakehouse = Lakehouse(settings)
    bronze = {name: _bronze_input(spark, lakehouse.bronze(name)) for name in BRONZE_INPUTS}
    return Pin(bronze, fingerprint_inputs(settings, spark))


def record_full_refresh(settings: Settings, spark: SparkSession, pinned: Pin) -> SilverState:
    """Record a full refresh that has written all six tables: the state, then the release.

    Both come last, so a refresh stopped before the end leaves them as they were:
    the state then names versions some tables have moved past, which makes the
    next refresh a full one (``needs_full_refresh``), and readers keep the old
    release.
    """
    now = datetime.now(UTC)
    return record(
        Lakehouse(settings),
        spark,
        bronze=pinned.bronze,
        inputs=pinned.inputs,
        full_refresh_at=now,
        released_at=now,
    )


def record(
    lakehouse: Lakehouse,
    spark: SparkSession,
    *,
    bronze: Mapping[str, BronzeInput | None],
    inputs: Mapping[str, Any],
    full_refresh_at: datetime,
    released_at: datetime,
    uncompacted: Mapping[str, Sequence[str]] | None = None,
) -> SilverState:
    """Record the end of a refresh: the state with each table's latest version, then the release.

    ``bronze`` is what the refresh read and ``inputs`` the fingerprint's inputs it
    ran under. An incremental refresh (``refresh.apply_plan``) keeps the
    ``full_refresh_at`` of the last full one, and passes the days its compaction
    left (``uncompacted``); a full refresh leaves none. A stop between the two
    files leaves a release behind the state, which the next refresh publishes
    again (``republish_release``).
    """
    versions = {}
    for table in TABLES:
        latest = _latest(spark, lakehouse.silver(table))
        assert latest is not None, f"silver {table} was just written"
        versions[table] = latest.version
    state = SilverState(
        fingerprint=fingerprint(inputs),
        inputs=dict(inputs),
        bronze=dict(bronze),
        silver=versions,
        full_refresh_at=full_refresh_at,
        uncompacted={table: list(days) for table, days in (uncompacted or {}).items() if days},
    )
    save_state(lakehouse, state)
    write_release(lakehouse, versions, released_at)
    return state


def needs_full_refresh(
    settings: Settings, spark: SparkSession, *, now: datetime | None = None
) -> str | None:
    """Why silver must be rebuilt from all of bronze, or None when its state can be trusted.

    The reasons, in the order they are looked for (3c spec Section 2):

    - there is no state: no full refresh has finished, or a reset removed it
    - the fingerprint differs: code, a schema, the JVM's time-zone database,
      Spark, Delta or a threshold changed, any of which can change past rows
    - a silver table is missing, or not at the version the state records.
      Compaction and VACUUM commits change no row, so a table they alone moved
      on still holds its recorded rows (``maintain`` vacuums silver)
    - a bronze table is not the one silver read: its table id changed
    - a bronze commit silver has not read is over 6 days old (``now`` is the
      present by default), so VACUUM may soon delete files it added
    """
    lakehouse = Lakehouse(settings)
    state = load_state(lakehouse)
    if state is None:
        return "no silver state (no full refresh has finished since silver was built or reset)"
    inputs = fingerprint_inputs(settings, spark)
    if fingerprint(inputs) != state.fingerprint:
        names = inputs.keys() | state.inputs.keys()
        changed = sorted(name for name in names if inputs.get(name) != state.inputs.get(name))
        return f"the fingerprint changed ({', '.join(changed)})"
    for table in TABLES:
        reason = _silver_changed(spark, lakehouse.silver(table), table, state.silver[table])
        if reason is not None:
            return reason
    present = datetime.now(UTC) if now is None else now
    for name in BRONZE_INPUTS:
        read = state.bronze[name]
        current = _bronze_input(spark, lakehouse.bronze(name))
        read_id = None if read is None else read.table_id
        if read_id != (None if current is None else current.table_id):
            return f"bronze {name} is not the table silver read (its Delta table id changed)"
        if read is None or current is None or current.version == read.version:
            continue
        oldest = _oldest_after(spark, lakehouse.bronze(name), read.version, current.version)
        if present - oldest > UNREAD_LIMIT:
            return (
                f"bronze {name} has a commit silver has not read from {oldest:%Y-%m-%d %H:%M} UTC, "
                f"over {UNREAD_LIMIT.days} days ago, so VACUUM may delete files it added"
            )
    return None


def fingerprint_inputs(settings: Settings, spark: SparkSession) -> dict[str, Any]:
    """Everything besides bronze's rows that decides silver's, by name (3c spec, "Fingerprint").

    - ``silver.py``, ``rules.py``, ``refresh.py`` and ``silver_state.py``
      (``CODE``): each file's SHA-256 (``code_digest``), so every edit counts,
      with no version number to forget to raise, and each costs a full refresh
    - ``source_schemas``: the SHA-256 of the raw contracts of the bronze tables
      silver reads (``schema_digest``)
    - ``tzdb``: the version of the JVM's time-zone database, such as ``2025b``.
      Silver's local times come from it, and a new release can move a zone's
      past offsets
    - ``spark`` and ``delta``: the versions the JVM runs
    - ``stale_after_minutes`` (Settings) and ``max_wait_minutes`` (dbt's var):
      the thresholds of silver's ``is_stale`` and ``is_outlier`` flags
    """
    jvm = spark.sparkContext._jvm  # PySpark's bridge into the JVM (through Py4J)
    if jvm is None:
        raise RuntimeError("This SparkSession has no JVM bridge")
    inputs: dict[str, Any] = {name: code_digest(Path(__file__).with_name(name)) for name in CODE}
    inputs["source_schemas"] = schema_digest()
    # Java's own time-zone rules, through its public API: one database for all zones.
    inputs["tzdb"] = str(jvm.java.time.zone.ZoneRulesProvider.getVersions("UTC").lastKey())
    inputs["spark"] = spark.version
    inputs["delta"] = str(jvm.io.delta.package.VERSION())
    inputs["stale_after_minutes"] = settings.stale_after_minutes
    inputs["max_wait_minutes"] = dbt_var("max_wait_minutes")
    return inputs


def fingerprint(inputs: Mapping[str, Any]) -> str:
    """The SHA-256 of ``inputs`` as JSON with sorted keys: equal inputs, equal fingerprints."""
    return _sha256(json.dumps(inputs, sort_keys=True))


@contextmanager
def tagged(spark: SparkSession, fingerprint: str) -> Iterator[None]:
    """Every Delta commit made inside keeps ``{"fingerprint": ...}`` as its ``userMetadata``.

    Delta stores a free-text field with each commit, its *user metadata*, which
    ``DESCRIBE HISTORY`` shows beside the operation and its metrics. Silver's
    writes put the fingerprint they ran under there (``COMMIT_METADATA``, a
    session setting, so it reaches ``MERGE`` and ``OPTIMIZE`` commits too), so a
    later child of an isolated run can tell whether a table an earlier child wrote
    came from the same code (``written_under``). The setting is put back after.
    """
    previous = spark.conf.get(COMMIT_METADATA, None)
    spark.conf.set(COMMIT_METADATA, json.dumps({"fingerprint": fingerprint}))
    try:
        yield
    finally:
        if previous is None:
            spark.conf.unset(COMMIT_METADATA)
        else:
            spark.conf.set(COMMIT_METADATA, previous)


def written_under(spark: SparkSession, path: Path) -> str | None:
    """The fingerprint the newest commit that changed a silver table's rows recorded.

    Commits that keep every row (``KEEPS_ROWS``) are passed over. None when there
    is no table, or that commit recorded no fingerprint (``tagged``): a table
    written some other way, or before 3c-A's review.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not (path / "_delta_log").is_dir():
        return None
    history = DeltaTable.forPath(spark, _absolute(str(path))).history(HISTORY_LOOK)
    commits = history.select("operation", "userMetadata").orderBy(F.desc("version")).collect()
    for commit in commits:
        if commit["operation"] in KEEPS_ROWS:
            continue
        try:
            return str(json.loads(commit["userMetadata"])["fingerprint"])
        except (TypeError, ValueError, KeyError):
            return None
    return None


def code_digest(path: Path) -> str:
    """The SHA-256 of a source file, reading Windows line ends (CRLF) as Unix ones (LF).

    Git checks a file out with either, depending on the machine's settings, and
    only an edit should change the fingerprint.
    """
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def schema_digest() -> str:
    """The SHA-256 of the raw contracts silver reads: each column's name, type and nullability."""
    columns = {
        name: [[column.name, str(column.type), column.nullable] for column in SOURCES[name].schema]
        for name in BRONZE_INPUTS
    }
    return _sha256(json.dumps(columns, sort_keys=True))


def load_state(lakehouse: Lakehouse) -> SilverState | None:
    """The state the last refresh recorded, or None when there is none."""
    try:
        text = lakehouse.silver_state.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    return SilverState.from_json(json.loads(text))


def save_state(lakehouse: Lakehouse, state: SilverState) -> None:
    """Replace ``_state/silver.json`` with ``state``, in one step."""
    write_json(lakehouse.silver_state, state.to_json())


def write_release(lakehouse: Lakehouse, versions: Mapping[str, int], released_at: datetime) -> None:
    """Publish the six tables' versions as the silver release, ``silver/_release.json``."""
    write_json(
        lakehouse.silver_release,
        {"released_at": released_at.isoformat(), "tables": dict(versions)},
    )


def read_release(lakehouse: Lakehouse) -> dict[str, int] | None:
    """The table versions the silver release names, or None: no release, or none readable."""
    try:
        data = json.loads(lakehouse.silver_release.read_text(encoding="utf-8"))
        return {str(table): int(version) for table, version in data["tables"].items()}
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def republish_release(lakehouse: Lakehouse, now: datetime) -> bool:
    """Publish the state's versions as the release when the release names others.

    A refresh records the state, then the release; one stopped between the two
    leaves readers on the release before it. Returns whether it published.
    """
    state = load_state(lakehouse)
    if state is None or read_release(lakehouse) == state.silver:
        return False
    write_release(lakehouse, state.silver, now)
    return True


def _silver_changed(spark: SparkSession, path: Path, table: str, recorded: int) -> str | None:
    """Why a silver table no longer holds the rows the state recorded, or None when it does."""
    latest = _latest(spark, path)
    if latest is None:
        return f"silver {table} is missing"
    if latest.version == recorded:
        return None
    if latest.version > recorded and _keep_rows(latest.table, latest.version - recorded):
        return None
    return f"silver {table} is at version {latest.version}, not the recorded {recorded}"


def _keep_rows(table: DeltaTable, commits: int) -> bool:
    """Whether a table's latest ``commits`` commits all keep its rows, as compaction does."""
    operations = [row["operation"] for row in table.history(commits).select("operation").collect()]
    return len(operations) == commits and all(name in KEEPS_ROWS for name in operations)


def _bronze_input(spark: SparkSession, path: Path) -> BronzeInput | None:
    """A bronze table's id and latest version as silver would read it, or None: no table."""
    latest = _latest(spark, path)
    if latest is None:
        return None
    detail = latest.table.detail().select("id").first()
    if detail is None:
        raise RuntimeError(f"DESCRIBE DETAIL of the Delta table at {path} returned nothing")
    return BronzeInput(str(detail["id"]), latest.version, latest.committed)


def _oldest_after(spark: SparkSession, path: Path, version: int, latest: int) -> datetime:
    """When the first commit after ``version`` was made; Delta keeps commit times increasing."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    newer = DeltaTable.forPath(spark, _absolute(str(path))).history(latest - version)
    oldest = newer.select(F.min(F.unix_millis("timestamp")).alias("ms")).first()
    if oldest is None or oldest["ms"] is None:
        raise RuntimeError(f"The Delta table at {path} has no commit after version {version}")
    return _EPOCH + timedelta(milliseconds=oldest["ms"])


def _latest(spark: SparkSession, path: Path) -> _Latest | None:
    """A Delta table with its latest version and that commit's time, or None: no table.

    The commit time is read as milliseconds since 1970 (``unix_millis``): PySpark
    turns a timestamp it collects into the local time of the Python process,
    without a zone.
    """
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    if not (path / "_delta_log").is_dir():
        return None
    table = DeltaTable.forPath(spark, _absolute(str(path)))
    commit = table.history(1).select("version", F.unix_millis("timestamp").alias("ms")).first()
    if commit is None:
        raise RuntimeError(f"The Delta table at {path} has no commit")
    return _Latest(table, int(commit["version"]), _EPOCH + timedelta(milliseconds=commit["ms"]))


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
