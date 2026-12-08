"""The raw datasets bronze ingests, and how Spark finds their files.

The collector, the registry and the enrichment jobs land every raw Parquet file
in a day folder:
``raw/<dataset>[/park_id=<N>]/dt=<YYYY-MM-DD>/<time>_<cycle>_<uuid>.parquet``.
This module lists the nine datasets dbt reads (``SOURCES``): the four core
silver is built from (part 3a) and five that stay in bronze, where module 4's
dbt reads them (part 3b). It gives the Spark glob patterns that match their day
folders, and turns each dataset's Arrow contract (the schema its writer uses)
into the schema Spark reads with.

``EVIDENCE`` lists the other two raw folders, which hold the exact JSON response
of every HTTP request the service made (part 3c); bronze lands them as bytes
(``evidence.py``). Every top-level raw folder is in one of the two registries (a
test checks what the service writes).

Spark reads every Parquet glob here with ``pathGlobFilter="*.parquet"``. The globs
stop at ``dt=`` folders, so the empty ``_schema*.parquet`` files that sit beside
them, one level up, are never matched.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa

from ridequeues.ingestion.contracts import (
    CYCLE_LOG_SCHEMA,
    HOLIDAYS_SCHEMA,
    OPERATING_HOURS_SCHEMA,
    PARK_REGISTRY_SCHEMA,
    RIDE_OVERRIDES_SCHEMA,
    WEATHER_SCHEMA,
)
from ridequeues.ingestion.storage import COLLECTION_LOG_SCHEMA, PARKS_SCHEMA, WAIT_TIMES_SCHEMA

if TYPE_CHECKING:
    from pyspark.sql.types import DataType, StructType


@dataclass(frozen=True)
class BronzeSource:
    """One raw dataset that bronze ingests into a table of the same shape."""

    table: str  # the bronze table's name
    dataset: str  # the raw dataset's folder under raw_dir
    schema: pa.Schema  # the Arrow contract its writer uses
    # Busy datasets get one streaming query, and one checkpoint, per day, so each
    # run lists and remembers only that day's files (spec decision D6).
    per_day: bool
    park_partitioned: bool  # files sit under park_id=<N>/ above their dt=<day>/


# In the order bronze runs them, the four core silver is built from first. The
# park folders and the files per day come from each dataset's writer
# (ingestion/storage.py, registry.py, enrichment.py).
SOURCES: dict[str, BronzeSource] = {
    source.table: source
    for source in (
        BronzeSource("wait_times", "wait_times", WAIT_TIMES_SCHEMA, True, True),
        BronzeSource("collection_log", "collection_log", COLLECTION_LOG_SCHEMA, True, True),
        BronzeSource("parks", "parks", PARKS_SCHEMA, False, False),
        BronzeSource("park_registry", "park_registry", PARK_REGISTRY_SCHEMA, False, False),
        # Part 3b: dbt's staging for these is light, so they get no silver (3b spec
        # Section 3). By default the enrichment worker lands a weather file per park
        # every hour (about 3,400 a day for 140 parks) and published hours per mapped
        # park every 6 hours; the cycle log gets a file at each collection cycle's
        # start and end (about 580 a day at the 5-minute poll). They grow by hundreds
        # of files a day or more, and a query over every day would list and remember
        # all of them on each run, so each gets a query per day. Holidays (a file per
        # country and year, refreshed monthly) and ride edits stay a handful of files.
        BronzeSource("weather", "weather", WEATHER_SCHEMA, True, True),
        BronzeSource("operating_hours", "operating_hours", OPERATING_HOURS_SCHEMA, True, True),
        BronzeSource("cycle_log", "cycle_log", CYCLE_LOG_SCHEMA, True, False),
        BronzeSource("holidays", "holidays", HOLIDAYS_SCHEMA, False, False),
        # A small source in park folders, the first: its query reads every park's days.
        BronzeSource("ride_overrides", "ride_overrides", RIDE_OVERRIDES_SCHEMA, False, True),
    )
}


@dataclass(frozen=True)
class EvidenceSource:
    """A raw folder of exact HTTP responses: each body beside its ``.metadata.json``.

    Bronze lands every file as one row of one of two tables that both folders
    share (``EVIDENCE_TABLES``, part 3c). Like a busy Parquet dataset, each day
    gets its own query, checkpoint and seal, named after the folder.
    """

    dataset: str  # the folder under raw_dir
    by_host: bool  # its day folders sit in a folder per API host, not in park folders
    per_day: bool = field(default=True, init=False)  # always, as BronzeSource.per_day

    @property
    def table(self) -> str:
        """The name bronze's runs, checkpoints and seals use for it: the folder's."""
        return self.dataset


# For each response, its writer saves the body, then its metadata.
EVIDENCE: dict[str, EvidenceSource] = {
    source.dataset: source
    for source in (
        # Queue-Times, by the collector (ingestion/storage.py::write_evidence): a
        # park's wait times in its park_id=<N> folder, and the park catalogue
        # (parks.json), which is no one park's, in day folders of its own.
        EvidenceSource("evidence", by_host=False),
        # The weather, holiday and published-hours APIs, by the enrichment jobs
        # (enrichment.py::_fetch), in a folder per host.
        EvidenceSource("enrichment_evidence", by_host=True),
    )
}
# The two bronze tables both evidence folders land in.
EVIDENCE_TABLES = ("evidence_bodies", "evidence_metadata")
METADATA_SUFFIX = ".metadata.json"


def day_glob(source: BronzeSource, day: date) -> str:
    """The folders holding one day of a source, relative to ``raw_dir``."""
    return f"{_dataset_glob(source)}/dt={day:%Y-%m-%d}"


def whole_glob(source: BronzeSource) -> str:
    """The folders holding every day of a source, relative to ``raw_dir``."""
    return f"{_dataset_glob(source)}/dt=*"


def _dataset_glob(source: BronzeSource) -> str:
    return f"{source.dataset}/park_id=*" if source.park_partitioned else source.dataset


def source_days(raw_dir: Path, source: BronzeSource) -> list[date]:
    """Every day that has a folder for this source, oldest first.

    Reads folder names only, never the files inside a day: live ``wait_times``
    holds over a million files, but only about 140 park folders.
    """
    dataset = raw_dir / source.dataset
    parents = _folders(dataset, "park_id=") if source.park_partitioned else [dataset]
    days: set[date] = set()
    for parent in parents:
        for folder in _folders(parent, "dt="):
            day = _day(folder.name.removeprefix("dt="))
            if day is not None:
                days.add(day)
    return sorted(days)


def day_files(raw_dir: Path, source: BronzeSource, day: date) -> list[str]:
    """One day's raw files of a source, relative to ``raw_dir`` as bronze's ``_source_file``.

    The files Spark reads for that day: ``*.parquet`` names, skipping hidden ones
    (starting with ``.`` or ``_``, such as a writer's temporary file), as Spark
    does. Lists only that day's folders.
    """
    dataset = raw_dir / source.dataset
    parents = _folders(dataset, "park_id=") if source.park_partitioned else [dataset]
    found: list[str] = []
    for parent in parents:
        folder = parent / f"dt={day:%Y-%m-%d}"
        try:
            with os.scandir(folder) as entries:
                found.extend(
                    (folder / entry.name).relative_to(raw_dir).as_posix()
                    for entry in entries
                    if entry.name.endswith(".parquet")
                    and not entry.name.startswith((".", "_"))
                    and entry.is_file()
                )
        except FileNotFoundError:
            continue
    return sorted(found)


def evidence_day_glob(source: EvidenceSource, day: date) -> str:
    """The folders holding one day of an evidence folder, relative to ``raw_dir``.

    One Spark glob for both of Queue-Times' layouts: Hadoop's globs read
    ``{a,b}`` as either pattern, slashes included.
    """
    folder = f"dt={day:%Y-%m-%d}"
    if source.by_host:
        return f"{source.dataset}/*/{folder}"
    return f"{source.dataset}/{{park_id=*/{folder},{folder}}}"


def evidence_days(raw_dir: Path, source: EvidenceSource) -> list[date]:
    """Every day that has a folder in an evidence folder, oldest first; folder names only."""
    days: set[date] = set()
    for parent in _evidence_parents(raw_dir, source):
        for folder in _folders(parent, "dt="):
            day = _day(folder.name.removeprefix("dt="))
            if day is not None:
                days.add(day)
    return sorted(days)


def evidence_files(raw_dir: Path, source: EvidenceSource, day: date) -> dict[str, int]:
    """One day's files of an evidence folder, as ``_source_file`` names them, with their bytes.

    The files Spark lists for the day: ``*.json`` names (the bodies and their
    ``.metadata.json``), skipping hidden ones as Spark does. Spark reads no empty
    file, so an empty body lands no row.
    """
    found: dict[str, int] = {}
    for parent in _evidence_parents(raw_dir, source):
        folder = parent / f"dt={day:%Y-%m-%d}"
        try:
            with os.scandir(folder) as entries:
                for entry in entries:
                    if (
                        entry.name.endswith(".json")
                        and not entry.name.startswith((".", "_"))
                        and entry.is_file()
                    ):
                        relative = (folder / entry.name).relative_to(raw_dir).as_posix()
                        found[relative] = entry.stat().st_size
        except FileNotFoundError:
            continue
    return dict(sorted(found.items()))


def _evidence_parents(raw_dir: Path, source: EvidenceSource) -> list[Path]:
    """The folders that hold an evidence folder's ``dt=`` folders."""
    dataset = raw_dir / source.dataset
    if source.by_host:
        return _folders(dataset, "")
    return [dataset, *_folders(dataset, "park_id=")]


def _folders(directory: Path, prefix: str) -> list[Path]:
    """The sub-folders of ``directory`` whose names start with ``prefix``."""
    try:
        with os.scandir(directory) as entries:
            return [
                Path(entry.path)
                for entry in entries
                if entry.name.startswith(prefix) and entry.is_dir()
            ]
    except FileNotFoundError:
        return []


def _day(text: str) -> date | None:
    """The date a ``dt=`` folder names, or None for anything but ``YYYY-MM-DD``."""
    try:
        day = date.fromisoformat(text)
    except ValueError:
        return None
    # fromisoformat also accepts "20261022", which day_glob would never match.
    return day if f"{day:%Y-%m-%d}" == text else None


def arrow_to_spark(schema: pa.Schema) -> StructType:
    """The Spark schema for an Arrow contract, so bronze reads exactly its columns.

    Streaming reads need a declared schema: Spark will not sample files to guess
    one for a stream, and guessing would let one odd file change a table's types.
    """
    from pyspark.sql.types import StructField, StructType

    return StructType(
        [StructField(field.name, _spark_type(field), nullable=field.nullable) for field in schema]
    )


def _spark_type(field: pa.Field) -> DataType:
    """The Spark type for one Arrow column; only the types the contracts use."""
    from pyspark.sql import types

    kind = field.type
    if pa.types.is_int64(kind):
        return types.LongType()
    if pa.types.is_string(kind):
        return types.StringType()
    if pa.types.is_boolean(kind):
        return types.BooleanType()
    if pa.types.is_float64(kind):
        return types.DoubleType()
    if pa.types.is_date32(kind):
        return types.DateType()
    if isinstance(kind, pa.TimestampType) and kind.unit == "us" and kind.tz is not None:
        # A time zone makes it an instant, which is Spark's TIMESTAMP. A naive
        # timestamp would need TIMESTAMP_NTZ, a newer table feature (spec D10).
        return types.TimestampType()
    raise TypeError(f"Column {field.name!r} has Arrow type {kind}, which bronze cannot read")
