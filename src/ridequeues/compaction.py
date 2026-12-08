"""Manifest-indexed, lossless Parquet compaction beside immutable raw evidence."""

from __future__ import annotations

import hashlib
import os
import sqlite3
import uuid
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq
from filelock import FileLock

from ridequeues.config import Settings
from ridequeues.ingestion.contracts import OPTIONAL_SCHEMAS

RAW_DATASETS = ("parks", "wait_times", "collection_log", *OPTIONAL_SCHEMAS)


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _manifest(settings: Settings) -> sqlite3.Connection:
    directory = settings.data_dir.resolve() / "compacted"
    directory.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(directory / "manifest.sqlite", timeout=60)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("PRAGMA synchronous=FULL")
    connection.executescript("""
        CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY,value TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS batches (
            batch_id TEXT PRIMARY KEY,dataset TEXT NOT NULL,path TEXT NOT NULL,
            sha256 TEXT NOT NULL,row_count INTEGER NOT NULL,source_count INTEGER NOT NULL,
            created_at TEXT NOT NULL,is_demo INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS source_files (
            path TEXT PRIMARY KEY,dataset TEXT NOT NULL,size_bytes INTEGER NOT NULL,
            mtime_ns INTEGER NOT NULL,sha256 TEXT NOT NULL,row_count INTEGER NOT NULL,
            batch_id TEXT NOT NULL REFERENCES batches(batch_id)
        );
        CREATE INDEX IF NOT EXISTS source_batch ON source_files(batch_id);
    """)
    identity = {"raw_origin": str(settings.raw_dir.resolve()), "is_demo": str(settings.is_demo)}
    for key, value in identity.items():
        previous = connection.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
        if previous is not None and previous[0] != value:
            connection.close()
            raise ValueError(f"Compaction {key} differs from this data namespace")
        connection.execute("INSERT OR IGNORE INTO metadata VALUES (?,?)", (key, value))
    connection.commit()
    return connection


def compact_raw(settings: Settings) -> dict[str, Any]:
    """Append compacted batches and their provenance; never modify source files.

    All rows, including repeated polls and exact raw replays, are preserved.
    Late files in old partitions become new batches. Only committed manifest
    batches are visible to readers, so interrupted writes cannot double count.
    """
    directory = settings.data_dir.resolve() / "compacted"
    directory.mkdir(parents=True, exist_ok=True)
    with (
        FileLock(str(directory / "compaction.lock"), timeout=120),
        closing(_manifest(settings)) as manifest,
    ):
        known = {
            row["path"]: (row["size_bytes"], row["mtime_ns"])
            for row in manifest.execute("SELECT path,size_bytes,mtime_ns FROM source_files")
        }
        pending: dict[tuple[str, str], list[Path]] = defaultdict(list)
        for dataset in RAW_DATASETS:
            for path in sorted((settings.raw_dir / dataset).rglob("*.parquet")):
                relative = path.relative_to(settings.raw_dir).as_posix()
                stat = path.stat()
                if relative in known:
                    if known[relative] != (stat.st_size, stat.st_mtime_ns):
                        raise ValueError(
                            f"Previously compacted immutable source changed: {relative}"
                        )
                    continue
                partition = next(
                    (part for part in path.parts if part.startswith("dt=")), "dt=unpartitioned"
                )
                pending[(dataset, partition)].append(path)
        new_files = new_rows = new_batches = 0
        batch_size = int(getattr(settings, "compaction_batch_files", 512))
        if batch_size < 1:
            raise ValueError("compaction_batch_files must be positive")
        with duckdb.connect() as reader:
            reader.execute("SET TimeZone='UTC'")
            for (dataset, partition), paths in pending.items():
                for start in range(0, len(paths), batch_size):
                    selected = paths[start : start + batch_size]
                    provenance = []
                    for path in selected:
                        stat = path.stat()
                        provenance.append(
                            (
                                path.relative_to(settings.raw_dir).as_posix(),
                                dataset,
                                stat.st_size,
                                stat.st_mtime_ns,
                                _hash(path),
                                pq.read_metadata(path).num_rows,
                            )
                        )
                    batch_id = uuid.uuid4().hex
                    target = directory / dataset / partition / f"{batch_id}.parquet"
                    target.parent.mkdir(parents=True, exist_ok=True)
                    temporary = target.with_suffix(".tmp")
                    source_paths = [str(path.resolve()) for path in selected]
                    reader.read_parquet(
                        source_paths, union_by_name=True, hive_partitioning=False
                    ).create_view("inputs", replace=True)
                    marker_result = reader.execute(
                        "SELECT count(*) FROM inputs WHERE is_demo IS NULL OR is_demo <> ?",
                        [settings.is_demo],
                    ).fetchone()
                    assert marker_result is not None
                    if marker_result[0]:
                        raise ValueError(
                            f"{dataset} contains rows from another live/demo namespace"
                        )
                    reader.execute(
                        "COPY inputs TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(temporary)]
                    )
                    expected_rows = sum(row[5] for row in provenance)
                    actual_rows = pq.read_metadata(temporary).num_rows
                    if actual_rows != expected_rows:
                        temporary.unlink(missing_ok=True)
                        raise RuntimeError("Compaction row-count reconciliation failed")
                    with temporary.open("rb+") as stream:
                        os.fsync(stream.fileno())
                    os.replace(temporary, target)
                    created_at = datetime.now(UTC).isoformat()
                    try:
                        manifest.execute("BEGIN IMMEDIATE")
                        manifest.execute(
                            "INSERT INTO batches VALUES (?,?,?,?,?,?,?,?)",
                            (
                                batch_id,
                                dataset,
                                target.relative_to(directory).as_posix(),
                                _hash(target),
                                actual_rows,
                                len(selected),
                                created_at,
                                int(settings.is_demo),
                            ),
                        )
                        manifest.executemany(
                            "INSERT INTO source_files VALUES (?,?,?,?,?,?,?)",
                            [(*row, batch_id) for row in provenance],
                        )
                        manifest.commit()
                    except BaseException:
                        manifest.rollback()
                        raise
                    new_files += len(selected)
                    new_rows += actual_rows
                    new_batches += 1
        totals = manifest.execute(
            "SELECT count(*),coalesce(sum(row_count),0),coalesce(sum(source_count),0) FROM batches"
        ).fetchone()
        return {
            "new_files": new_files,
            "new_rows": new_rows,
            "new_batches": new_batches,
            "total_batches": totals[0],
            "total_rows": totals[1],
            "total_source_files": totals[2],
            "manifest": str(directory / "manifest.sqlite"),
            "is_demo": settings.is_demo,
        }


def compacted_batches(settings: Settings) -> list[dict[str, Any]]:
    """Read a committed manifest snapshot; no globbing of compacted output files."""
    directory = settings.data_dir.resolve() / "compacted"
    with closing(
        sqlite3.connect((directory / "manifest.sqlite").as_uri() + "?mode=ro", uri=True)
    ) as connection:
        connection.row_factory = sqlite3.Row
        rows = [
            dict(row)
            for row in connection.execute("SELECT * FROM batches ORDER BY created_at,batch_id")
        ]
    for row in rows:
        path = (directory / row["path"]).resolve()
        if not path.is_relative_to(directory) or not path.is_file():
            raise ValueError("Compaction manifest references a missing or invalid batch")
        row["absolute_path"] = str(path)
    return rows


def verify_batch(batch: dict[str, Any]) -> None:
    """Verify a new batch before trusting it in a warehouse raw cache."""
    path = Path(batch["absolute_path"])
    if _hash(path) != batch["sha256"] or pq.read_metadata(path).num_rows != batch["row_count"]:
        raise ValueError(
            f"Compacted batch failed checksum or row-count validation: {batch['batch_id']}"
        )
