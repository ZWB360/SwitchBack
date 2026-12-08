"""Checksummed, portable backups of source evidence and local curation state."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import uuid
import zipfile
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import IO, Any

from filelock import FileLock

from ridequeues.config import Settings

MANIFEST = "backup-manifest.json"
ALLOWED_SUFFIXES = {".parquet", ".json", ".jsonl", ".csv", ".sqlite", ".db"}
EVIDENCE_DIRS = ("raw", "enrichment")
FORMAT_VERSIONS = {1, 2}


def _copy_and_hash(source: IO[bytes], destination: IO[bytes] | None = None) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    while chunk := source.read(1024 * 1024):
        digest.update(chunk)
        size += len(chunk)
        if destination is not None:
            destination.write(chunk)
    return digest.hexdigest(), size


def file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return _copy_and_hash(stream)[0]


def backup_directory(settings: Settings, destination: Path | None = None) -> tuple[Path, Path]:
    """Resolve the dataset root and a backup directory outside every backed-up tree."""
    data_root = settings.data_dir.resolve()
    if not data_root.is_dir():
        raise FileNotFoundError(f"Dataset does not exist: {data_root}")
    directory = (destination or settings.backup_dir).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.is_relative_to(data_root / name) for name in ("raw", "state", "enrichment")):
        raise ValueError("Backup output must be outside raw, state, and enrichment directories")
    return data_root, directory


def backup_token(started: datetime) -> str:
    return f"{started:%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:8]}"


def snapshot_state(settings: Settings, scratch: Path) -> list[tuple[Path, str]]:
    """Copy mutable state into ``scratch``. Call this before listing evidence.

    Ingestors publish raw evidence before advancing operational cursors, so a
    state snapshot taken first never refers to evidence absent from the backup.
    """
    data_root = settings.data_dir.resolve()
    mutable: list[tuple[Path, str]] = []
    for path in sorted(settings.state_dir.resolve().rglob("*")):
        if path.suffix not in ALLOWED_SUFFIXES or not path.is_file():
            continue
        if path.is_symlink() or not path.resolve().is_relative_to(data_root):
            raise ValueError("Backup source contains a link outside the dataset")
        mutable.append((path, path.relative_to(data_root).as_posix()))
    marker = data_root / "demo.json"
    if marker.is_file():
        if marker.is_symlink():
            raise ValueError("Backup source contains a linked demo marker")
        mutable.append((marker, "demo.json"))
    if settings.parks_file.is_file():
        mutable.append((settings.parks_file.resolve(), "configuration/parks.yml"))
    seed = Path(__file__).resolve().parents[2] / "dbt/seeds/ride_overrides.csv"
    if seed.is_file():
        mutable.append((seed, "configuration/ride_overrides.csv"))

    selected: list[tuple[Path, str]] = []
    for index, (source, relative) in enumerate(mutable):
        snapshot = scratch / f"state-{index}{source.suffix}"
        if source.suffix in {".sqlite", ".db"}:
            with (
                closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as src,
                closing(sqlite3.connect(snapshot)) as dst,
            ):
                # Release the source read lock between ~1 MiB steps
                # (at the usual 4 KiB page size). Copying all pages in
                # one step can block live enrichment commits for the
                # entire large snapshot and exhaust busy_timeout.
                src.backup(dst, pages=256, sleep=0.01)
        else:
            # State JSON is published by atomic replace. An open file
            # handle reads one complete version even during replacement.
            with source.open("rb") as stream, snapshot.open("xb") as output:
                shutil.copyfileobj(stream, output)
        selected.append((snapshot, relative))
    return selected


@dataclass(frozen=True)
class EvidenceFile:
    path: Path
    relative: str  # archive member name, e.g. raw/wait_times/park_id=6/dt=2026-09-26/x.parquet
    size: int
    mtime_ns: int


def scan_evidence(data_root: Path) -> list[EvidenceFile]:
    """List raw and enrichment evidence with each file's size and modification time.

    A live dataset holds millions of small files, so each folder is read with one
    directory listing, which already carries every entry's type, size and time
    (on Windows, with no further call per file). Links and junctions are refused
    rather than followed, so every listed file lies inside ``data_root``.
    """
    found: list[EvidenceFile] = []
    for name in EVIDENCE_DIRS:
        top = os.path.join(data_root, name)
        if not os.path.isdir(top):
            continue
        in_tree: list[EvidenceFile] = []
        pending = [(top, name)]
        while pending:
            directory, prefix = pending.pop()
            with os.scandir(directory) as entries:
                for entry in entries:
                    if entry.is_symlink() or entry.is_junction():
                        raise ValueError(f"Backup source contains a link: {prefix}/{entry.name}")
                    if entry.is_dir(follow_symlinks=False):
                        pending.append((entry.path, f"{prefix}/{entry.name}"))
                    elif os.path.splitext(entry.name)[1] in ALLOWED_SUFFIXES:
                        stat = entry.stat(follow_symlinks=False)
                        in_tree.append(
                            EvidenceFile(
                                Path(entry.path),
                                f"{prefix}/{entry.name}",
                                stat.st_size,
                                stat.st_mtime_ns,
                            )
                        )
        found += sorted(in_tree, key=lambda item: item.relative)
    return found


def evidence_files(data_root: Path) -> list[tuple[Path, str]]:
    """List immutable raw and enrichment evidence as (path, archive name) pairs."""
    return [(item.path, item.relative) for item in scan_evidence(data_root)]


def write_archive(
    target: Path, members: list[tuple[Path, str]], document: dict[str, Any]
) -> dict[str, Any]:
    """Write members and a checksummed manifest, verify, then publish atomically."""
    temporary = target.with_name(f".{target.name}.partial")
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        entries: list[dict[str, Any]] = []
        with zipfile.ZipFile(
            temporary, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=1
        ) as archive:
            for source, relative in members:
                with (
                    source.open("rb") as stream,
                    archive.open(relative, "w", force_zip64=True) as member,
                ):
                    digest, size = _copy_and_hash(stream, member)
                entries.append({"path": relative, "sha256": digest, "bytes": size})
            manifest = {**document, "files": entries}
            archive.writestr(MANIFEST, json.dumps(manifest, indent=2))
        verify_backup(temporary)
        os.replace(temporary, target)
        return manifest
    finally:
        temporary.unlink(missing_ok=True)


def create_backup(settings: Settings, destination: Path | None = None) -> Path:
    """Write one self-contained format-1 archive of state and all evidence.

    Mutable state is snapshotted before the immutable evidence file list is
    frozen. Newer raw files may also be included; incomplete concurrent polls
    remain explicit. Rebuildable warehouse files are omitted.
    """
    data_root, directory = backup_directory(settings, destination)
    started = datetime.now(UTC)
    token = backup_token(started)
    target = directory / f"ridequeues-{token}.zip"
    with (
        FileLock(str(directory / ".backup.lock"), timeout=1),
        tempfile.TemporaryDirectory(prefix=f".{token}-", dir=directory) as scratch,
    ):
        members = snapshot_state(settings, Path(scratch))
        # Do not move this enumeration before the state snapshot above:
        # otherwise a later cursor can claim raw files absent from the ZIP.
        members += evidence_files(data_root)
        write_archive(
            target,
            members,
            {
                "format_version": 1,
                "created_at": started.isoformat(),
                "is_demo": settings.is_demo,
                "contains_credentials": False,
                "scope": "Immutable raw/enrichment evidence, local state, and park/ride curation",
                "consistency": "Mutable state snapshots precede immutable file manifest; newer raw and incomplete concurrent polls may be included",
            },
        )
    return target


def verify_backup(archive_path: Path) -> dict[str, Any]:
    """Validate exact membership, safe paths, sizes, and every content checksum."""
    with zipfile.ZipFile(archive_path) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)) or MANIFEST not in names:
            raise ValueError("Backup has duplicate members or no manifest")
        # Bound JSON expansion by actual ZIP membership, rather than rejecting
        # normal global archives once a few days produce hundreds of thousands
        # of immutable files. Each entry needs its path plus a small fixed record.
        manifest_budget = 1_000_000 + sum(len(name.encode("utf-8")) + 512 for name in names)
        if archive.getinfo(MANIFEST).file_size > manifest_budget:
            raise ValueError("Backup manifest is too large for its file membership")
        document: dict[str, Any] = json.loads(archive.read(MANIFEST))
        if document.get("format_version") not in FORMAT_VERSIONS or not isinstance(
            document.get("files"), list
        ):
            raise ValueError("Unsupported backup manifest")
        listed = [entry["path"] for entry in document["files"]]
        if len(listed) != len(set(listed)) or set(names) != {*listed, MANIFEST}:
            raise ValueError("Archive members do not match the manifest")
        for entry in document["files"]:
            name = entry["path"]
            path = PurePosixPath(name)
            if path.is_absolute() or ".." in path.parts or "\\" in name or ":" in name:
                raise ValueError("Unsafe backup member path")
            if name.startswith(".") or any(part.startswith(".env") for part in path.parts):
                raise ValueError("Hidden or credential files are not restorable")
            info = archive.getinfo(name)
            if info.is_dir() or info.file_size != entry["bytes"]:
                raise ValueError("Backup member size does not match manifest")
            with archive.open(name) as stream:
                digest, size = _copy_and_hash(stream)
            if digest != entry["sha256"] or size != entry["bytes"]:
                raise ValueError(f"Backup checksum mismatch: {name}")
        return document


def restore_members(sources: dict[str, Path], destination: Path, document: dict[str, Any]) -> Path:
    """Write verified archive members into an empty directory.

    ``sources`` maps each archive-relative path to the verified archive that
    supplies it. An interrupted write leaves .restore-incomplete; a complete
    restore replaces it with restore-manifest.json. File creation works on
    Windows mounts where whole-directory renames may be unavailable.
    """
    target = destination.resolve()
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise ValueError("Restore destination must be empty")
    target.mkdir(parents=True, exist_ok=True)
    incomplete = target / ".restore-incomplete"
    with incomplete.open("x", encoding="utf-8") as marker:
        marker.write("Restore is incomplete until restore-manifest.json is published.\n")
    by_archive: dict[Path, list[str]] = defaultdict(list)
    for relative, archive_path in sources.items():
        by_archive[archive_path].append(relative)
    for archive_path, names in by_archive.items():
        with zipfile.ZipFile(archive_path) as archive:
            for name in sorted(names):
                destination_file = target / name
                if not destination_file.resolve().is_relative_to(target):
                    raise ValueError("Restore path escaped destination directory")
                destination_file.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(name) as source, destination_file.open("xb") as output:
                    shutil.copyfileobj(source, output)
    with (target / "restore-manifest.json").open("x", encoding="utf-8") as manifest:
        json.dump(document, manifest, indent=2)
    incomplete.unlink()
    return target


def restore_backup(archive_path: Path, destination: Path) -> Path:
    """Validate first, then restore to an empty dataset without overwriting history."""
    target = destination.resolve()
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise ValueError("Restore destination must be empty")
    document = verify_backup(archive_path)
    sources = {entry["path"]: archive_path for entry in document["files"]}
    return restore_members(sources, target, document)
