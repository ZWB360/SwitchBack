"""Durable record of the evidence files and archives already captured by backups."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType

SCHEMA = """
CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS archives (
    kind TEXT NOT NULL CHECK (kind IN ('evidence', 'state')),
    token TEXT NOT NULL,
    created_at TEXT NOT NULL,
    local_path TEXT,
    size INTEGER NOT NULL,
    md5 TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'uploaded')),
    parent TEXT,
    uploaded_at TEXT,
    PRIMARY KEY (kind, token)
);
CREATE TABLE IF NOT EXISTS files (
    path TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER,
    token TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class ArchiveRecord:
    kind: str
    token: str
    created_at: str
    local_path: str | None
    size: int
    md5: str
    status: str  # "pending" until confirmed in remote storage, then "uploaded"
    parent: str | None = None
    uploaded_at: str | None = None


@dataclass(frozen=True)
class FileRecord:
    path: str
    sha256: str
    size: int
    mtime_ns: int | None
    token: str


class BackupLedger:
    """SQLite ledger bound to one dataset root and live/demo namespace."""

    def __init__(self, path: Path, *, data_root: Path, is_demo: bool) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(path, timeout=60)
        self.connection.row_factory = sqlite3.Row
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.executescript(SCHEMA)
        identity = {"data_root": str(data_root.resolve()), "is_demo": str(is_demo)}
        for key, value in identity.items():
            row = self.connection.execute(
                "SELECT value FROM metadata WHERE key=?", (key,)
            ).fetchone()
            if row is not None and row[0] != value:
                self.connection.close()
                raise ValueError(
                    f"Backup ledger {key} belongs to another dataset; "
                    "set RQ_BACKUP_DIR to a separate directory for this dataset"
                )
            self.connection.execute("INSERT OR IGNORE INTO metadata VALUES (?,?)", (key, value))
        self.connection.commit()

    def __enter__(self) -> BackupLedger:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self.connection.close()

    def files(self) -> dict[str, FileRecord]:
        return {
            row["path"]: FileRecord(
                row["path"], row["sha256"], row["size"], row["mtime_ns"], row["token"]
            )
            for row in self.connection.execute("SELECT * FROM files")
        }

    def archives(self, kind: str | None = None) -> list[ArchiveRecord]:
        where = " WHERE kind=?" if kind else ""
        rows = self.connection.execute(
            f"SELECT * FROM archives{where} ORDER BY created_at, token, kind",
            (kind,) if kind else (),
        )
        return [ArchiveRecord(**dict(row)) for row in rows]

    def last_evidence_token(self) -> str | None:
        evidence = self.archives("evidence")
        return evidence[-1].token if evidence else None

    def record_archive(self, archive: ArchiveRecord, files: list[FileRecord]) -> None:
        with self.connection:
            self.connection.execute(
                "INSERT INTO archives VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    archive.kind,
                    archive.token,
                    archive.created_at,
                    archive.local_path,
                    archive.size,
                    archive.md5,
                    archive.status,
                    archive.parent,
                    archive.uploaded_at,
                ),
            )
            self.connection.executemany(
                "INSERT OR REPLACE INTO files VALUES (?,?,?,?,?)",
                [(f.path, f.sha256, f.size, f.mtime_ns, f.token) for f in files],
            )

    def update_mtimes(self, updates: list[tuple[str, int]]) -> None:
        with self.connection:
            self.connection.executemany(
                "UPDATE files SET mtime_ns=? WHERE path=?",
                [(mtime, path) for path, mtime in updates],
            )

    def mark_uploaded(self, kind: str, token: str, uploaded_at: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE archives SET status='uploaded', uploaded_at=? WHERE kind=? AND token=?",
                (uploaded_at, kind, token),
            )

    def forget_local(self, kind: str, token: str) -> None:
        with self.connection:
            self.connection.execute(
                "UPDATE archives SET local_path=NULL WHERE kind=? AND token=?", (kind, token)
            )

    def delete_archive(self, kind: str, token: str) -> None:
        with self.connection:
            self.connection.execute("DELETE FROM archives WHERE kind=? AND token=?", (kind, token))
