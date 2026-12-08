"""Bronze for the JSON evidence: every HTTP response the service saved, as exact bytes.

Part 3c-B (spec Section 3). For each HTTP request it makes, the collector saves
the response body exactly as it arrived, beside a ``.metadata.json`` file saying
what was asked, when, and what came back (``ingestion/storage.py::write_evidence``);
the enrichment jobs do the same for the weather, holiday and published-hours APIs
(``enrichment.py::_fetch``)::

    raw/evidence/park_id=<N>/dt=<day>/<time>_<cycle>_<uuid>.json   a park's wait times
    raw/evidence/park_id=<N>/dt=<day>/<...>.metadata.json          what was asked, and when
    raw/evidence/dt=<day>/...                                      the park catalogue
    raw/enrichment_evidence/<host>/dt=<day>/<uuid>.json            (and its .metadata.json)

Bronze lands each of those files as one row of one of two Delta tables, which both
folders share: ``evidence_bodies`` holds the response bodies, ``evidence_metadata``
their metadata, with its JSON parsed into ``parsed``. A body and its metadata are
paired when they are checked, never here: they are two files, written one after
the other, and can land in different runs.

**Bytes, not text.** Spark's ``binaryFile`` source reads each file whole, as bytes
(``content``), with its path, size (``length``) and modification time. ``sha256``
is the checksum of those bytes, so a body can be compared with the checksum its
metadata recorded when it arrived. For SQL and DuckDB the bytes are also stored as
text (``body``; ``text`` for metadata). A Parquet text column must be valid UTF-8,
the encoding JSON uses, or DuckDB refuses to read the table, so bytes that are not
UTF-8 become U+FFFD, the replacement character. When that changed anything,
``body_is_exact`` (``text_is_exact``) is false and the original bytes stay in
``content``; otherwise ``content`` is NULL, as the text holds the very same bytes.
Spark reads no empty file, so an empty body (an error response without content,
say) lands no row; its metadata does.

**A park's wait times, parsed.** A body in a park folder lists the park's rides.
Bronze also reads it into ``parsed``, with the fields and types the service
reads, keeps the top-level keys it does not know in ``_rescued_data``, as JSON,
and sets ``_parse_error`` when the body is not one JSON object (``_parse_waits``).
The three are NULL for the other bodies, which are kept as text only.

**One query per folder and day**, with its own checkpoint, and sealed once it is
old enough, as a busy Parquet dataset's day is (``bronze.py``, whose runs start
these queries).

**Checked** by ``lakehouse check`` (``check``): each body against the checksum its
metadata recorded, each body beside its metadata, the files on disk against bronze,
and each Queue-Times poll against bronze ``wait_times`` and ``collection_log``.

**Two tables from one stream.** A streaming query has one sink, so this one hands
each micro-batch to a Python function (``foreachBatch``), which appends the bodies
to one table and the metadata to the other. If the run stops after the first
append, Spark runs the whole batch again next time, and the first append must not
land twice. Delta's *idempotent writes* see to that: each append names its writer
(``txnAppId``: the query's id, which the query's checkpoint keeps across restarts)
and a number (``txnVersion``: the batch's id), and Delta skips an append that a
commit of the table already holds for that writer and number.

The caller holds the writer lock, as for every bronze run.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import os
import time
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ridequeues.config import Settings
from ridequeues.lakehouse import bronze
from ridequeues.lakehouse.bronze import (
    PARTITION_COLUMN,
    BronzeReport,
    CheckpointLost,
    QueryResult,
    RawRootChanged,
    SealRefused,
    _describe,
    _raw_files,
    _remember_root,
    _rows_added,
    _spark_path,
    raw_root,
    root_change,
    source_file_column,
)
from ridequeues.lakehouse.layout import Lakehouse, command_hint, write_json
from ridequeues.lakehouse.sources import (
    EVIDENCE,
    EVIDENCE_TABLES,
    METADATA_SUFFIX,
    SOURCES,
    EvidenceSource,
    evidence_day_glob,
    evidence_days,
    evidence_files,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, Row, SparkSession
    from pyspark.sql.streaming.query import StreamingQuery

LOGGER = logging.getLogger(__name__)

# Each micro-batch is kept while both tables take it, its files' bytes included,
# so it holds at most this many files. A live day of Queue-Times evidence is about
# 79,000 (a body and its metadata for each of some 39,500 polls: 141 parks, about
# 280 cycles), more with retries: about eight batches.
MAX_FILES_PER_TRIGGER = 10_000
# The binaryFile source's own columns, declared: Spark never guesses a stream's schema.
FILE_SCHEMA = "path STRING, modificationTime TIMESTAMP, length BIGINT, content BINARY"
SOURCE_OPTIONS = {
    "pathGlobFilter": "*.json",  # the bodies and their .metadata.json
    "maxFileAge": bronze.SOURCE_OPTIONS["maxFileAge"],  # never skip a late file
}
# The keys the collector's metadata has; the enrichment client writes url,
# observed_at, http_status and sha256, and the others are NULL.
METADATA_SCHEMA = (
    "url STRING, cycle_id STRING, park_id BIGINT, attempt BIGINT, requested_at TIMESTAMP, "
    "observed_at TIMESTAMP, http_status BIGINT, sha256 STRING, headers MAP<STRING, STRING>"
)
# What Spark sets, on the thread that runs a query's micro-batches, to the query's id.
QUERY_ID = "sql.streaming.queryId"
# Both tables' columns around the text: what the file is, then where it came from.
FILE_COLUMNS = ("park_id", "host", "sha256", "length")
SOURCE_COLUMNS = ("_source_file", "_source_modified_at", "_ingested_at", PARTITION_COLUMN)
# A park's wait times, as Queue-Times lists them: its lands, each with its rides, then
# the rides in no land. The fields the service reads, typed as it checks them
# (ingestion/parsing.py); from_json puts a body that does not fit them in _corrupt_record.
CORRUPT_RECORD = "_corrupt_record"
RIDE_SCHEMA = (
    "STRUCT<id: BIGINT, name: STRING, is_open: BOOLEAN, wait_time: BIGINT, last_updated: TIMESTAMP>"
)
WAITS_SCHEMA = (
    f"lands ARRAY<STRUCT<id: BIGINT, name: STRING, rides: ARRAY<{RIDE_SCHEMA}>>>, "
    f"rides ARRAY<{RIDE_SCHEMA}>, {CORRUPT_RECORD} STRING"
)
WAITS_KEYS = ("lands", "rides")  # the top-level keys WAITS_SCHEMA declares
# What evidence_bodies says of a park's wait times, after the text; NULL for other bodies.
PARSE_COLUMNS = ("_parse_error", "parsed", "_rescued_data")
# What the metadata of an empty body records: the sha256 of no bytes at all.
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()
QUEUE_TIMES = "evidence"  # the folder of the collector's polls
EXAMPLES = 5  # the files or polls a problem quotes
# How check hands over a problem, as maintenance.CheckReport.add takes one: its
# table, its day, its code and what was found.
AddProblem = Callable[[str, date | None, str, str], None]
# Seal markers, as maintenance.seals reads them: by folder (or dataset), then by day.
Seals = Mapping[str, Mapping[date, Mapping[str, Any]]]


def ingest(
    settings: Settings,
    spark: SparkSession,
    source: EvidenceSource,
    day: date | None,
    report: BronzeReport,
    *,
    seal: bool,
    max_files: int,
) -> None:
    """Run one evidence folder's query for one day to its end, and seal the day if asked.

    The outcome goes into ``report``, as ``bronze.run_bronze`` records every
    query's: its rows are the files it landed. ``day`` is never None, as an
    evidence folder runs a query per day. A micro-batch takes at most
    ``max_files`` files, and never more than ``MAX_FILES_PER_TRIGGER``.
    """
    if day is None:
        raise ValueError(f"Bronze {source.dataset} runs a query per day, so it needs a day")
    started = time.monotonic()
    query: StreamingQuery | None = None
    failed: list[BaseException] = []  # what the batch function raised, if it did
    try:
        query = _start(settings, spark, source, day, min(max_files, MAX_FILES_PER_TRIGGER), failed)
        query.awaitTermination()  # raises the query's error if it failed
        if seal:
            _seal(spark, settings, source, day)
            report.sealed.append((source.table, day))
    except Exception as error:  # one failing query must not stop the others
        seconds = round(time.monotonic() - started, 3)
        # A batch function's error reaches the query's as a Python traceback, after "An
        # exception was raised by the Python Proxy", and a run record keeps first lines
        # only: describe the function's own error instead.
        reason = _describe(failed[-1] if failed else error)
        LOGGER.error("Bronze %s, %s failed after %.1f s: %s", source.dataset, day, seconds, reason)
        files = 0
        with contextlib.suppress(Exception):  # the batches it committed before failing
            files = _rows_added(query)
        report.queries.append(QueryResult(source.table, day, files, seconds, reason))
        return
    files, seconds = _rows_added(query), round(time.monotonic() - started, 3)
    LOGGER.info("Bronze %s, %s: %d new files in %.1f s", source.dataset, day, files, seconds)
    report.queries.append(QueryResult(source.table, day, files, seconds))


def _start(
    settings: Settings,
    spark: SparkSession,
    source: EvidenceSource,
    day: date,
    max_files: int,
    failed: list[BaseException],
) -> StreamingQuery:
    """Start one folder's query for one day, after bronze's checks, and return it.

    The batch function adds any error it raises to ``failed``.
    """
    lakehouse = Lakehouse(settings)
    changed = root_change(settings, source)
    if changed is not None:
        raise RawRootChanged(changed)
    lost = _lost_checkpoint(spark, settings, source, day)
    if lost is not None:
        raise CheckpointLost(lost)
    root = raw_root(settings)
    _remember_root(lakehouse, source.table, root)
    files = _described(_read(spark, root, source, day, max_files), Path(root), source, day)
    return (
        files.writeStream.foreachBatch(_writer(lakehouse, failed))
        .option("checkpointLocation", _spark_path(lakehouse.checkpoint(source.table, day)))
        .queryName(f"bronze_{source.table}_{day:%Y%m%d}")
        .trigger(availableNow=True)
        .start()
    )


def _read(
    spark: SparkSession, root: str, source: EvidenceSource, day: date, max_files: int
) -> DataFrame:
    """A stream of one day's files of an evidence folder, each read whole, as bytes.

    ``root`` is the raw folder as ``bronze.raw_root`` spells it: Spark's
    checkpoint remembers each file by its full path, as text.
    """
    reader = spark.readStream.format("binaryFile").schema(FILE_SCHEMA)
    for key, value in SOURCE_OPTIONS.items():
        reader = reader.option(key, value)
    reader = reader.option("maxFilesPerTrigger", max_files)
    return reader.load(f"{root}/{evidence_day_glob(source, day)}")


def _described(files: DataFrame, raw_dir: Path, source: EvidenceSource, day: date) -> DataFrame:
    """Each file as the stream hands it to ``foreachBatch``: what it is, its bytes, its origin.

    Computed on the stream, so the batch function only splits and converts.
    ``_source_file`` comes from the file's URI in ``_metadata``, as in every
    bronze table: ``bronze.source_file_column`` undoes a URI's percent-encoding,
    and the source's own ``path`` column has none (a ``%`` in a folder's name
    would fail the query). ``park_id`` comes from a ``park_id=`` folder (NULL for
    the catalogue and the enrichment APIs), ``host`` from an enrichment file's
    host folder.
    """
    from pyspark.sql import functions as F

    source_file = source_file_column(F.col("_metadata.file_path"), raw_dir)
    if source.by_host:
        park = F.lit(None).cast("bigint")
        host = F.regexp_extract(source_file, r"^[^/]+/([^/]+)/", 1)
    else:
        found = F.regexp_extract(source_file, r"/park_id=(\d+)/", 1)
        park = F.when(found != "", found.cast("bigint"))
        host = F.lit(None).cast("string")
    return files.select(
        park.alias("park_id"),
        host.alias("host"),
        F.sha2(F.col("content"), 256).alias("sha256"),
        F.col("length"),
        F.col("content"),
        source_file.endswith(METADATA_SUFFIX).alias("is_metadata"),
        source_file.alias("_source_file"),
        F.col("modificationTime").alias("_source_modified_at"),
        F.current_timestamp().alias("_ingested_at"),  # the micro-batch's start
        F.lit(day).alias(PARTITION_COLUMN),
    )


def _writer(lakehouse: Lakehouse, failed: list[BaseException]) -> Callable[[DataFrame, int], None]:
    """The function the query hands each micro-batch to: bodies first, then metadata.

    An error it raises fails the query, and is also added to ``failed``.
    """
    bodies, metadata = (lakehouse.bronze(name) for name in EVIDENCE_TABLES)

    def write(batch: DataFrame, batch_id: int) -> None:
        from pyspark import StorageLevel

        try:
            # Spark calls this on the query's own thread, where it set the query's id.
            app = batch.sparkSession.sparkContext.getLocalProperty(QUERY_ID)
            if not app:
                raise RuntimeError(f"A micro-batch without {QUERY_ID}: its appends need it")
            # Both appends read the batch: keep it, so its files are read once.
            batch.persist(StorageLevel.MEMORY_AND_DISK)
            try:
                _append(_bodies(batch), bodies, app, batch_id)
                _append(_metadata(batch), metadata, app, batch_id)
            finally:
                batch.unpersist()
        except Exception as error:
            failed.append(error)
            raise

    return write


def _bodies(batch: DataFrame) -> DataFrame:
    """A micro-batch's response bodies, as ``evidence_bodies`` holds them: wait times parsed."""
    from pyspark.sql import functions as F

    bodies = batch.where(~F.col("is_metadata")).select(
        *FILE_COLUMNS, *_as_text("body"), *SOURCE_COLUMNS
    )
    return _parse_waits(bodies).select(
        *FILE_COLUMNS, "body", "body_is_exact", "content", *PARSE_COLUMNS, *SOURCE_COLUMNS
    )


def _parse_waits(bodies: DataFrame) -> DataFrame:
    """``bodies`` with a park's wait times parsed: ``_parse_error``, ``parsed``, ``_rescued_data``.

    A park's wait times are the bodies in a park folder. The catalogue sits in
    none and the enrichment APIs' bodies in host folders, so for them all three
    are NULL. Each reads ``body``, the text.

    - ``_parse_error``: the body is not one JSON object. ``try_parse_json``
      parses strictly: it refuses what is not JSON (an HTML error page, a body
      cut short) and a key given twice, which ``from_json`` would take. But it
      takes an array or ``null``, which ``from_json`` reads as a struct of
      NULLs (probed), so the body's top-level keys must parse too.
    - ``parsed``: the body read with ``WAITS_SCHEMA``, NULL on a parse error. A
      field whose value does not fit its type (``"wait_time": "five"``) reads
      as NULL, and the whole body goes into ``parsed._corrupt_record``. Not
      caught, though the service refuses them: any value in a STRING field (it
      reads as its JSON text), and a number or a time without a zone in a
      TIMESTAMP one (seconds since 1970; a time in UTC, the session's zone). A
      ride field the schema does not declare is dropped, and nothing says so:
      the known limit, as bronze ``wait_times`` keeps each ride's fields in
      ``payload_json``.
    - ``_rescued_data``: the top-level keys the schema does not declare, as one
      JSON object; NULL when there are none, or on a parse error. Each value is
      read as a VARIANT, Spark's type for any JSON value, so it keeps its JSON
      type: ``5`` stays a number and ``"5"`` a string.

    The top-level keys are a column of their own, so the two columns reading
    them parse the body once (Spark keeps the steps apart, probed).
    """
    from pyspark.sql import functions as F

    waits = F.col("park_id").isNotNull()
    body, keys = F.col("body"), F.col("_keys")
    # Each top-level key with its value as a VARIANT; NULL unless the body is one JSON object.
    keyed = bodies.withColumn("_keys", F.when(waits, F.from_json(body, "map<string, variant>")))
    checked = keyed.withColumn(
        "_parse_error", F.when(waits, F.try_parse_json(body).isNull() | keys.isNull())
    )
    parses = ~F.col("_parse_error")  # NULL, so never true, for other bodies
    extra = F.map_filter(keys, lambda key, _: ~key.isin(*WAITS_KEYS))
    options = {"columnNameOfCorruptRecord": CORRUPT_RECORD}
    return checked.select(
        "*",
        F.when(parses, F.from_json(body, WAITS_SCHEMA, options)).alias("parsed"),
        F.when(parses & (F.size(extra) > 0), F.to_json(extra)).alias("_rescued_data"),
    ).drop("_keys")


def _metadata(batch: DataFrame) -> DataFrame:
    """A micro-batch's metadata files, as ``evidence_metadata`` holds them, parsed too."""
    from pyspark.sql import functions as F

    text = F.make_valid_utf8(F.col("content").cast("string"))
    return batch.where(F.col("is_metadata")).select(
        *FILE_COLUMNS,
        *_as_text("text"),
        F.from_json(text, METADATA_SCHEMA).alias("parsed"),
        *SOURCE_COLUMNS,
    )


def _as_text(name: str) -> list[Column]:
    """``content`` as valid UTF-8 text, whether that is exact, and the bytes when it is not.

    Casting bytes to a string keeps them as they are, valid or not;
    ``make_valid_utf8`` then replaces each invalid sequence with U+FFFD.
    """
    from pyspark.sql import functions as F

    raw = F.col("content").cast("string")
    exact = F.is_valid_utf8(raw)
    return [
        F.make_valid_utf8(raw).alias(name),
        exact.alias(f"{name}_is_exact"),
        F.when(~exact, F.col("content")).alias("content"),
    ]


def _append(rows: DataFrame, table: Path, app: str, batch_id: int) -> None:
    """Append one micro-batch's rows to a table, once: Delta skips an append it committed.

    ``txnAppId`` and ``txnVersion`` go into the commit; a later append with the
    same writer and a number no higher writes nothing. A new table is created
    by its first append.
    """
    (
        rows.write.format("delta")
        .mode("append")
        .partitionBy(PARTITION_COLUMN)
        .option("txnAppId", app)
        .option("txnVersion", batch_id)
        .save(_spark_path(table))
    )


def _landed(
    spark: SparkSession, lakehouse: Lakehouse, source: EvidenceSource, day: date
) -> DataFrame | None:
    """The ``_source_file`` of every row of one folder's day, in both tables.

    None when neither table has that day's partition folder, which costs no Spark job.
    """
    from pyspark.sql import functions as F

    landed: DataFrame | None = None
    for name in EVIDENCE_TABLES:
        table = lakehouse.bronze(name)
        partition = table / f"{PARTITION_COLUMN}={day:%Y-%m-%d}"
        if not (table / "_delta_log").is_dir() or not partition.is_dir():
            continue
        rows = (
            spark.read.format("delta")
            .load(_spark_path(table))
            .where(F.col(PARTITION_COLUMN) == F.lit(day))
            .where(F.col("_source_file").startswith(f"{source.dataset}/"))
            .select("_source_file")
        )
        landed = rows if landed is None else landed.unionAll(rows)
    return landed


def _lost_checkpoint(
    spark: SparkSession, settings: Settings, source: EvidenceSource, day: date
) -> str | None:
    """Why a query must not start: bronze holds files of its day, but no checkpoint.

    A query without its checkpoint remembers no file, so it would land them all
    again, as duplicates (``bronze._lost_checkpoint``).
    """
    lakehouse = Lakehouse(settings)
    if lakehouse.checkpoint(source.table, day).exists():
        return None
    landed = _landed(spark, lakehouse, source, day)
    if landed is None or landed.isEmpty():
        return None
    reset = command_hint(settings, f"reset --layer bronze --dataset {source.table}")
    return (
        f"Bronze holds {source.dataset} files of {day} but the checkpoint that remembers them "
        f"is gone, so a query would land every file again. Run {reset} (both evidence folders "
        "reset together, as they share their tables), then bronze again"
    )


def _seal(spark: SparkSession, settings: Settings, source: EvidenceSource, day: date) -> None:
    """Write a finished day's marker, so later runs skip the day without listing it.

    As for a Parquet day (``bronze._seal``), the marker is the day's ledger and
    is written only when it balances: every file with bytes is in bronze once,
    as one row. ``files`` counts those files, ``empty_files`` the empty ones,
    which land no row (their metadata does), and ``rows`` and
    ``distinct_source_files`` the folder's rows of the day in both tables.
    Otherwise ``SealRefused`` is raised and the day stays open.

    The empty files are reconciled through their metadata, as the open-day
    ledger does (``_unaccounted``). One that nothing accounts for, an empty body
    whose metadata was never saved, say, is no reason to keep the day open:
    bronze can land nothing more of it. So the day is sealed, and the marker
    counts those files in ``unaccounted_empty_files``, with the first few in
    ``unaccounted_examples``, for ``check`` to report without listing the day
    again.
    """
    lakehouse = Lakehouse(settings)
    on_disk = evidence_files(settings.raw_dir, source, day)
    landed: dict[str, int] = {}  # raw file: its rows in bronze
    rows = _landed(spark, lakehouse, source, day)
    if rows is not None:
        for row in rows.groupBy("_source_file").count().collect():
            landed[row["_source_file"]] = int(row["count"])
    with_bytes = [name for name, size in on_disk.items() if size]
    missing = [name for name in with_bytes if name not in landed]
    if missing:
        one = len(missing) == 1
        raise SealRefused(
            f"{_raw_files(len(missing))} with bytes {'is' if one else 'are'} not in bronze "
            f"({', '.join(missing[:5])}), so the day is not sealed: the next bronze run looks "
            "at it again"
        )
    twice = sum(count > 1 for count in landed.values())
    if twice:
        reset = command_hint(settings, f"reset --layer bronze --dataset {source.table}")
        raise SealRefused(
            f"{_raw_files(twice)} landed more than once, so the day is not sealed; run {reset}, "
            "then bronze again"
        )
    empty = [name for name, size in on_disk.items() if not size]
    unaccounted = _unaccounted(
        empty, _recorded_empty(spark, lakehouse, source, day) if empty else ()
    )
    if unaccounted:
        LOGGER.warning(
            "Bronze %s, %s: %s",
            source.dataset,
            day,
            _unaccounted_detail(len(unaccounted), unaccounted, sealed=True),
        )
    marker = {
        "files": len(with_bytes),
        "empty_files": len(empty),
        "unaccounted_empty_files": len(unaccounted),
        "unaccounted_examples": unaccounted[:EXAMPLES],
        "rows": sum(landed.values()),
        "distinct_source_files": len(landed),
        "sealed_at": datetime.now(UTC).isoformat(),
    }
    write_json(lakehouse.seal(source.table, day), marker)


def _recorded_empty(
    spark: SparkSession, lakehouse: Lakehouse, source: EvidenceSource, day: date
) -> set[str]:
    """The metadata files of one folder's day in bronze that record an empty body."""
    from pyspark.sql import functions as F

    table = lakehouse.bronze("evidence_metadata")
    partition = table / f"{PARTITION_COLUMN}={day:%Y-%m-%d}"
    if not (table / "_delta_log").is_dir() or not partition.is_dir():
        return set()
    rows = (
        spark.read.format("delta")
        .load(_spark_path(table))
        .where(F.col(PARTITION_COLUMN) == F.lit(day))
        .where(F.col("_source_file").startswith(f"{source.dataset}/"))
        .where(F.col("parsed.sha256") == F.lit(EMPTY_SHA256))
        .select("_source_file")
    )
    return {row["_source_file"] for row in rows.collect()}


def _unaccounted(empty: Iterable[str], accounted: Collection[str]) -> list[str]:
    """The empty raw files among ``empty`` that nothing accounts for, sorted.

    An empty body lands no row, so it is accounted for by its metadata in
    bronze recording the sha256 of no bytes (``accounted`` holds such metadata
    files). An empty ``.metadata.json`` never is.
    """
    return sorted(name for name in empty if _metadata_name(name) not in accounted)


def _unaccounted_detail(count: int, examples: Sequence[str], *, sealed: bool) -> str:
    """How a problem describes the empty files nothing accounts for."""
    found = f"; the day's seal found {'it' if count == 1 else 'them'}" if sealed else ""
    return (
        f"{_count(count, 'empty raw file', 'empty raw files')} that no metadata in bronze "
        f"accounts for: {_examples(examples, count)}. An empty body lands no row, and its "
        f"metadata records the sha256 of no bytes{found}"
    )


# --- check ------------------------------------------------------------------------------


def check(
    settings: Settings,
    spark: SparkSession,
    sealed: Seals,
    add: AddProblem,
) -> None:
    """What ``lakehouse check`` verifies of the evidence; each problem goes to ``add``.

    ``sealed`` holds the seal markers, by day, of each evidence folder and of
    ``wait_times``. A problem names the folder its files are in
    (``bronze.evidence`` or ``bronze.enrichment_evidence``, as ``--dataset``
    names them) and the day of their ``dt=`` folder, and quotes the first few
    of the files or polls it found. A body and its metadata are paired here, by
    name (``<stem>.json`` and ``<stem>.metadata.json``), never as they land:
    they are two files, saved one after the other, and can land in different
    runs.

    - ``evidence_checksum_mismatch``: a body whose ``sha256`` is not the one its
      metadata recorded, in either folder.
    - ``evidence_unpaired``, on a sealed day: a body without its metadata, or
      metadata without its body. An empty body lands no row, so metadata that
      records the sha256 of no bytes (``EMPTY_SHA256``) needs none.
    - ``evidence_ledger``, on a day that is not sealed: a raw file with bytes
      that is not in bronze, a file in bronze that is no longer in raw, or an
      empty file that is not a body whose metadata in bronze records an empty
      one. A sealed day's files were counted when it was sealed, and its
      marker's empty files that nothing accounted for are reported from the
      marker, without listing the day again.
    - ``evidence_count_mismatch``: a Queue-Times poll whose latest 2xx attempt
      lists another number of rides than bronze ``wait_times`` holds rows of its
      ``(cycle_id, park_id)``. The collector lands a row per listing: each
      land's rides, then those in no land. A list the body lacks lists none, and
      so does a body that does not parse; a body not in bronze is not counted,
      unless its metadata records an empty one. Nor is a poll whose rows have not
      landed yet: none in bronze, on a day not sealed for ``wait_times``, while
      its ``wait_times`` file is still in raw (the collector writes it after the
      evidence, and the ``wait_times`` ledger reports it as ``not_in_bronze``).
    - ``missing_evidence``: a poll the collection log records with an HTTP
      status that has no answer with that status in the evidence. The collector
      saves every answer it gets, whatever its status, before it retries or
      logs the poll, and logs the status of the last one. A poll logged with no
      status (a timeout) may have no evidence, and a demo poll was never made.

    Reads only.
    """
    from pyspark import StorageLevel

    lakehouse = Lakehouse(settings)
    bodies, metadata = (_existing(spark, lakehouse.bronze(name)) for name in EVIDENCE_TABLES)
    pairs = _pairs(spark, bodies, metadata)
    pairs.persist(StorageLevel.MEMORY_AND_DISK)  # each check below reads it
    try:
        in_bronze = _check_pairs(pairs, sealed, add)
        _check_ledger(settings, pairs, in_bronze, sealed, add)
        waits_sealed = sealed.get("wait_times", {})
        _check_polls(spark, lakehouse, settings.raw_dir, pairs, waits_sealed, add)
    finally:
        pairs.unpersist()


def _existing(spark: SparkSession, table: Path) -> DataFrame | None:
    """The Delta table at ``table``, or None while bronze has not made it."""
    if not (table / "_delta_log").is_dir():
        return None
    return spark.read.format("delta").load(_spark_path(table))


def _pairs(spark: SparkSession, bodies: DataFrame | None, metadata: DataFrame | None) -> DataFrame:
    """Every evidence file in bronze, a body beside its metadata: one row per file stem.

    Of the body: its file, ``sha256`` and ``listings``, the rides a park's wait
    times list. Of the metadata: its file, ``recorded`` (the body's sha256, as
    it recorded it) and the poll's ``cycle_id``, ``park_id``, ``attempt`` and
    ``http_status``. A side not in bronze is NULL; ``folder`` and
    ``_source_day`` come from either.
    """
    from pyspark.sql import functions as F

    file, parsed = F.col("_source_file"), F.col("parsed")
    body_side = _side(
        spark,
        bodies,
        {
            "_stem": ("string", F.regexp_replace(file, r"\.json$", "")),
            "body_file": ("string", file),
            "sha256": ("string", F.col("sha256")),
            "listings": ("int", F.when(F.col("park_id").isNotNull(), _listings())),
            "body_day": ("date", F.col(PARTITION_COLUMN)),
        },
    )
    metadata_side = _side(
        spark,
        metadata,
        {
            "_stem": ("string", F.regexp_replace(file, r"\.metadata\.json$", "")),
            "metadata_file": ("string", file),
            "recorded": ("string", parsed["sha256"]),
            "cycle_id": ("string", parsed["cycle_id"]),
            "park_id": ("bigint", parsed["park_id"]),
            "attempt": ("bigint", parsed["attempt"]),
            "http_status": ("bigint", parsed["http_status"]),
            "metadata_day": ("date", F.col(PARTITION_COLUMN)),
        },
    )
    pairs = body_side.join(metadata_side, "_stem", "full_outer")
    either = F.coalesce(F.col("body_file"), F.col("metadata_file"))
    return pairs.select(
        F.substring_index(either, "/", 1).alias("folder"),
        F.coalesce(F.col("body_day"), F.col("metadata_day")).alias(PARTITION_COLUMN),
        *pairs.columns,
    )


def _side(
    spark: SparkSession, table: DataFrame | None, columns: Mapping[str, tuple[str, Column]]
) -> DataFrame:
    """``table`` as these columns, each cast to its type; no rows when bronze has no table."""
    from pyspark.sql import functions as F

    if table is None:  # an empty relation of Spark's own, which runs no Python
        nulls = (F.lit(None).cast(kind).alias(name) for name, (kind, _) in columns.items())
        return spark.range(0).select(*nulls)
    return table.select(*(value.cast(kind).alias(name) for name, (kind, value) in columns.items()))


def _listings() -> Column:
    """The rides a parsed body lists, as the collector counts its rows: lands', then the rest.

    A list the body lacks or gives as null lists none, and so does a body that
    does not parse (``parsed`` NULL): the collector landed no row from it.
    """
    from pyspark.sql import functions as F

    def size(array: Column) -> Column:  # size(NULL) is -1 or NULL, by Spark's settings
        return F.when(array.isNotNull(), F.size(array)).otherwise(0)

    in_lands = F.flatten(F.filter(F.col("parsed.lands.rides"), lambda rides: rides.isNotNull()))
    return size(in_lands) + size(F.col("parsed.rides"))


def _check_pairs(
    pairs: DataFrame, sealed: Mapping[str, Collection[date]], add: AddProblem
) -> dict[str, set[date]]:
    """Each body's checksum, and on sealed days each pair; return each folder's days in bronze."""
    from pyspark.sql import functions as F

    has_body, has_metadata = F.col("body_file").isNotNull(), F.col("metadata_file").isNotNull()
    found = {
        "mismatched": has_body & has_metadata & ~F.col("sha256").eqNullSafe(F.col("recorded")),
        "lone_bodies": ~has_metadata,
        "lone_metadata": ~has_body & ~F.col("recorded").eqNullSafe(F.lit(EMPTY_SHA256)),
    }
    file = F.coalesce(F.col("body_file"), F.col("metadata_file"))
    per_day = pairs.groupBy("folder", PARTITION_COLUMN).agg(
        *(column for name, condition in found.items() for column in _found(name, condition, file))
    )
    order = {folder: index for index, folder in enumerate(EVIDENCE)}
    in_bronze: dict[str, set[date]] = {}
    rows = sorted(per_day.collect(), key=lambda row: (order[row["folder"]], row[PARTITION_COLUMN]))
    for row in rows:
        folder, day = row["folder"], row[PARTITION_COLUMN]
        in_bronze.setdefault(folder, set()).add(day)
        table = f"bronze.{folder}"
        if row["mismatched"]:
            add(
                table,
                day,
                "evidence_checksum_mismatch",
                f"{_count(row['mismatched'], 'body', 'bodies')} whose sha256 differs from the one "
                f"the metadata recorded: {_quoted(row, 'mismatched')}; the file changed after the "
                "service saved it, or the metadata did",
            )
        if day not in sealed.get(folder, ()):
            continue  # a partner can still land, in a later run
        if row["lone_bodies"]:
            add(
                table,
                day,
                "evidence_unpaired",
                f"{_count(row['lone_bodies'], 'body', 'bodies')} without metadata in bronze, on a "
                f"sealed day: {_quoted(row, 'lone_bodies')}. The service saves a body's metadata "
                "right after it, so it was never saved or has gone",
            )
        if row["lone_metadata"]:
            add(
                table,
                day,
                "evidence_unpaired",
                f"{_count(row['lone_metadata'], 'metadata file', 'metadata files')} whose body is "
                f"not in bronze, on a sealed day: {_quoted(row, 'lone_metadata')}. An empty body "
                "lands no row, but this metadata recorded bytes",
            )
    return in_bronze


def _check_ledger(
    settings: Settings,
    pairs: DataFrame,
    in_bronze: Mapping[str, set[date]],
    sealed: Seals,
    add: AddProblem,
) -> None:
    """Each evidence folder's days that are not sealed: the raw files against bronze's.

    A sealed day's raw files are not listed again: its marker says which empty
    files nothing accounted for when it was sealed.
    """
    from pyspark.sql import functions as F

    raw_dir = settings.raw_dir
    open_days = {
        folder: sorted(
            (set(evidence_days(raw_dir, source)) | in_bronze.get(folder, set()))
            - set(sealed.get(folder, ()))
        )
        for folder, source in EVIDENCE.items()
    }
    landed: dict[tuple[str, date], set[str]] = {}  # the files bronze holds, by folder and day
    accounted: set[str] = set()  # metadata in bronze recording an empty body
    with_rows: set[date] = set()  # the open days bronze holds files of
    for folder, days in open_days.items():
        with_rows |= in_bronze.get(folder, set()) & set(days)
    if with_rows:
        files = pairs.where(F.col(PARTITION_COLUMN).isin(sorted(with_rows))).select(
            "folder", PARTITION_COLUMN, "body_file", "metadata_file", "recorded"
        )
        for row in files.collect():
            names = landed.setdefault((row["folder"], row[PARTITION_COLUMN]), set())
            names.update(name for name in (row["body_file"], row["metadata_file"]) if name)
            if row["metadata_file"] and row["recorded"] == EMPTY_SHA256:
                accounted.add(row["metadata_file"])
    for folder, days in open_days.items():
        table, source = f"bronze.{folder}", EVIDENCE[folder]
        for day, marker in sorted(sealed.get(folder, {}).items()):
            count = int(marker.get("unaccounted_empty_files") or 0)
            if count:
                examples = list(marker.get("unaccounted_examples") or [])
                add(
                    table, day, "evidence_ledger", _unaccounted_detail(count, examples, sealed=True)
                )
        for day in days:
            on_disk = evidence_files(raw_dir, source, day)
            names = landed.get((folder, day), set())
            pending = [name for name, size in on_disk.items() if size and name not in names]
            if pending:
                command = command_hint(settings, f"bronze --dataset {folder}")
                add(
                    table,
                    day,
                    "evidence_ledger",
                    f"{_raw_files(len(pending))} with bytes not in bronze: "
                    f"{_examples(pending)}; run {command}",
                )
            gone = sorted(names - on_disk.keys())
            if gone:
                add(
                    table,
                    day,
                    "evidence_ledger",
                    f"{_raw_files(len(gone))} in bronze no longer in raw: {_examples(gone)}",
                )
            empty = _unaccounted((name for name, size in on_disk.items() if not size), accounted)
            if empty:
                add(
                    table,
                    day,
                    "evidence_ledger",
                    _unaccounted_detail(len(empty), empty, sealed=False),
                )


def _metadata_name(name: str) -> str | None:
    """The metadata file of the body ``name``; None for a metadata file itself."""
    if name.endswith(METADATA_SUFFIX):
        return None
    return name.removesuffix(".json") + METADATA_SUFFIX


def _check_polls(
    spark: SparkSession,
    lakehouse: Lakehouse,
    raw_dir: Path,
    pairs: DataFrame,
    waits_sealed: Collection[date],
    add: AddProblem,
) -> None:
    """Each Queue-Times poll against bronze ``wait_times`` and ``collection_log``.

    ``waits_sealed`` holds the days bronze has sealed for ``wait_times``.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    answers = pairs.where(
        (F.col("folder") == QUEUE_TIMES)
        & F.col("cycle_id").isNotNull()
        & F.col("park_id").isNotNull()
        & F.col("http_status").between(200, 299)
    )
    attempts = Window.partitionBy("cycle_id", "park_id").orderBy(
        F.col("attempt").desc_nulls_last(), F.col("metadata_file").desc()
    )
    latest = answers.withColumn("_rank", F.row_number().over(attempts)).where(F.col("_rank") == 1)
    # A body not in bronze lists nothing to count, unless its metadata records an empty one.
    listed = F.coalesce(F.col("listings"), F.when(F.col("recorded") == EMPTY_SHA256, F.lit(0)))
    counted = latest.withColumn("listings", listed).where(F.col("listings").isNotNull())
    waits = _existing(spark, lakehouse.bronze("wait_times"))
    if waits is None:
        counted = counted.withColumn("rows", F.lit(0).cast("bigint"))
    else:
        rows = waits.groupBy("cycle_id", "park_id").agg(F.count(F.lit(1)).alias("rows"))
        counted = counted.join(rows, ["cycle_id", "park_id"], "left").withColumn(
            "rows", F.coalesce(F.col("rows"), F.lit(0))
        )
    wrong = counted.where(F.col("listings") != F.col("rows"))
    # Few rows: the polls whose count is wrong, and those whose wait times have not landed.
    found = wrong.select("cycle_id", "park_id", PARTITION_COLUMN, "listings", "rows").collect()
    # A poll with no rows in bronze, on a day not sealed for wait_times, may only be waiting
    # for them: on a sealed day, every file with rows was in bronze when it was sealed.
    pending = [
        poll for poll in found if not poll["rows"] and poll[PARTITION_COLUMN] not in waits_sealed
    ]
    waiting = _waiting(raw_dir, pending)
    by_day: dict[date, list[str]] = {}
    for poll in found:
        if (poll["cycle_id"], poll["park_id"]) in waiting:
            continue  # the wait_times ledger reports its file, not landed yet
        by_day.setdefault(poll[PARTITION_COLUMN], []).append(
            f"{poll['cycle_id']} (park {poll['park_id']}): {poll['listings']} listed, "
            f"{poll['rows']} in wait_times"
        )
    for day, examples in sorted(by_day.items()):
        polls = len(examples)
        add(
            f"bronze.{QUEUE_TIMES}",
            day,
            "evidence_count_mismatch",
            f"In {_count(polls, 'poll', 'polls')}, the latest 2xx answer lists another number of "
            f"rides than bronze wait_times holds: {_examples(sorted(examples), polls)}. A body "
            "the service refused lands no rows: its row in collection_log says why",
        )
    logs = _existing(spark, lakehouse.bronze("collection_log"))
    if logs is None:
        return
    # A poll is logged with the status of its last answer, which was saved first.
    keys = ["cycle_id", "park_id", "http_status"]
    logged = logs.where(F.col("http_status").isNotNull() & ~F.coalesce("is_demo", F.lit(False)))
    saved = pairs.where((F.col("folder") == QUEUE_TIMES) & F.col("metadata_file").isNotNull())
    missing = logged.join(saved.select(*keys), keys, "anti")
    example = F.format_string("%s (park %d, HTTP %d)", *keys)
    one, many = "poll logged with an HTTP status has", "polls logged with an HTTP status have"
    for day, polls, examples in _per_day(missing, example):
        add(
            f"bronze.{QUEUE_TIMES}",
            day,
            "missing_evidence",
            f"{_count(polls, one, many)} no answer with that status in the evidence: "
            f"{_examples(examples, polls)}. The service saves each answer before it logs the poll",
        )


def _waiting(raw_dir: Path, polls: Iterable[Row]) -> set[tuple[str, int]]:
    """The ``(cycle_id, park_id)`` of the polls whose ``wait_times`` file is still in raw.

    The collector names each poll's file ``<time>_<cycle_id>_<id>.parquet``, in
    its park's folder for the day of the answer it parsed (``ingestion/storage.py``),
    so each such folder is listed once, whatever its number of polls.
    """
    cycles: dict[tuple[int, date], set[str]] = {}
    waiting: set[tuple[str, int]] = set()
    for poll in polls:
        park, day = int(poll["park_id"]), poll[PARTITION_COLUMN]
        if (park, day) not in cycles:
            folder = (
                raw_dir / SOURCES["wait_times"].dataset / f"park_id={park}" / f"dt={day:%Y-%m-%d}"
            )
            cycles[(park, day)] = _cycles(folder)
        if poll["cycle_id"] in cycles[(park, day)]:
            waiting.add((poll["cycle_id"], park))
    return waiting


def _cycles(folder: Path) -> set[str]:
    """The collection cycles that have a file in one raw ``wait_times`` day folder.

    Read from the names, ``<time>_<cycle_id>_<id>.parquet``: the time and the id
    hold no underscore, while a cycle id may. Hidden names are skipped, as Spark
    skips them.
    """
    try:
        with os.scandir(folder) as entries:
            names = [entry.name for entry in entries]
    except FileNotFoundError:
        return set()
    return {
        name.split("_", 1)[1].rsplit("_", 1)[0]
        for name in names
        if name.endswith(".parquet") and not name.startswith((".", "_")) and name.count("_") >= 2
    }


def _found(name: str, condition: Column, example: Column) -> list[Column]:
    """Aggregates: how many rows meet ``condition`` (``name``), and the first few examples."""
    from pyspark.sql import functions as F

    examples = F.collect_list(F.when(condition, example))  # which leaves out the NULLs
    return [
        F.count(F.when(condition, True)).alias(name),
        F.slice(F.array_sort(examples), 1, EXAMPLES).alias(f"{name}_examples"),
    ]


def _per_day(frame: DataFrame, example: Column) -> list[tuple[date, int, list[str]]]:
    """``frame``'s rows by ``_source_day``, oldest first: each day's count and first examples."""
    from pyspark.sql import functions as F

    days = frame.groupBy(PARTITION_COLUMN).agg(*_found("found", F.lit(True), example))
    return sorted(
        (row[PARTITION_COLUMN], row["found"], list(row["found_examples"])) for row in days.collect()
    )


def _quoted(row: Row, name: str) -> str:
    """The examples ``_found`` gathered under ``name``, as a problem quotes them."""
    return _examples(row[f"{name}_examples"], row[name])


def _examples(names: Sequence[str], count: int | None = None) -> str:
    """The first few names, and how many more of ``count`` (default: all of them) there are."""
    shown = list(names[:EXAMPLES])
    more = (len(names) if count is None else count) - len(shown)
    return ", ".join(shown) + (f" and {more} more" if more > 0 else "")


def _count(count: int, one: str, many: str) -> str:
    return f"{count} {one if count == 1 else many}"
