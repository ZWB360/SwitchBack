"""Incremental evidence archives and state snapshots, mirrored to remote storage.

Evidence (raw and enrichment files) is immutable, so each run archives only
files the ledger has not recorded. State is snapshotted whole on every run.
"""

from __future__ import annotations

import json
import logging
import tempfile
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from filelock import FileLock

from ridequeues.backup import (
    EVIDENCE_DIRS,
    MANIFEST,
    EvidenceFile,
    backup_directory,
    backup_token,
    file_sha256,
    restore_members,
    scan_evidence,
    snapshot_state,
    verify_backup,
    write_archive,
)
from ridequeues.backup_ledger import ArchiveRecord, BackupLedger, FileRecord
from ridequeues.blobstore import BlobExistsError, BlobStore, blob_store_from_settings, file_md5
from ridequeues.config import Settings

LOGGER = logging.getLogger(__name__)
LEDGER = "ledger.sqlite"


class RemoteMismatchError(RuntimeError):
    """A remote archive differs from its local original; never treat it as backed up."""


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _remote_name(kind: str, token: str) -> str:
    return f"{kind}/{token}.zip"


def _manifest_name(kind: str, token: str) -> str:
    return f"manifests/{kind}/{token}.json"


def _is_evidence(relative: str) -> bool:
    return relative.split("/", 1)[0] in EVIDENCE_DIRS


def _open_ledger(settings: Settings, directory: Path) -> BackupLedger:
    return BackupLedger(directory / LEDGER, data_root=settings.data_dir, is_demo=settings.is_demo)


def _remote_for(settings: Settings, store: BlobStore | None) -> BlobStore | None:
    if settings.is_demo:
        return None
    return store if store is not None else blob_store_from_settings(settings)


def _select_evidence(
    evidence: list[EvidenceFile], known: dict[str, FileRecord]
) -> tuple[list[tuple[Path, str]], dict[str, int], list[tuple[str, int]]]:
    """Return unseen or changed files, their mtimes, and unchanged files to re-stamp.

    Sizes and times come from the directory scan; only files whose time moved
    are opened and hashed.
    """
    selected: list[tuple[Path, str]] = []
    mtimes: dict[str, int] = {}
    restamp: list[tuple[str, int]] = []
    for item in evidence:
        relative = item.relative
        record = known.get(relative)
        if record is not None and record.size == item.size:
            if record.mtime_ns == item.mtime_ns:
                continue
            if file_sha256(item.path) == record.sha256:
                restamp.append((relative, item.mtime_ns))
                continue
        if record is not None and relative.startswith("raw/"):
            raise ValueError(f"Previously backed-up immutable raw file changed: {relative}")
        selected.append((item.path, relative))
        mtimes[relative] = item.mtime_ns
    return selected, mtimes, restamp


def _write_kind(
    settings: Settings,
    directory: Path,
    kind: str,
    token: str,
    started: datetime,
    members: list[tuple[Path, str]],
    parent: str | None,
) -> tuple[ArchiveRecord, dict[str, Any]]:
    target = directory / kind / f"{token}.zip"
    manifest = write_archive(
        target,
        members,
        {
            "format_version": 2,
            "kind": kind,
            "token": token,
            "parent": parent,
            "created_at": started.isoformat(),
            "is_demo": settings.is_demo,
            "contains_credentials": False,
            "scope": "New raw/enrichment evidence"
            if kind == "evidence"
            else "Mutable state and park/ride curation",
        },
    )
    record = ArchiveRecord(
        kind=kind,
        token=token,
        created_at=started.isoformat(),
        local_path=str(target),
        size=target.stat().st_size,
        md5=file_md5(target).hex(),
        status="pending",
        parent=parent,
    )
    return record, manifest


def _upload_one(ledger: BackupLedger, store: BlobStore, archive: ArchiveRecord) -> str:
    if archive.local_path is None or not Path(archive.local_path).is_file():
        raise RemoteMismatchError(
            f"Pending {archive.kind} archive {archive.token} is missing locally"
        )
    local = Path(archive.local_path)
    name = _remote_name(archive.kind, archive.token)
    md5 = bytes.fromhex(archive.md5)
    try:
        store.upload_file(name, local, md5)
    except BlobExistsError:
        LOGGER.info("Remote %s already exists; comparing it with the local archive", name)
    found = store.properties(name)
    if found is None or found.size != archive.size or (found.md5 is not None and found.md5 != md5):
        raise RemoteMismatchError(f"Remote {name} does not match the local archive")
    manifest_name = _manifest_name(archive.kind, archive.token)
    if store.properties(manifest_name) is None:
        with zipfile.ZipFile(local) as zipped:
            document = json.loads(zipped.read(MANIFEST))
        document.update(kind=archive.kind, token=archive.token, parent=archive.parent)
        store.upload_bytes(manifest_name, json.dumps(document, indent=2).encode("utf-8"))
    ledger.mark_uploaded(archive.kind, archive.token, _now())
    return name


def _upload_pending(ledger: BackupLedger, store: BlobStore) -> tuple[list[str], str | None]:
    """Upload pending archives oldest first; stop at the first transport failure."""
    uploaded: list[str] = []
    for archive in ledger.archives():
        if archive.status != "pending":
            continue
        try:
            uploaded.append(_upload_one(ledger, store, archive))
        except RemoteMismatchError:
            raise
        except Exception as exc:
            LOGGER.warning("Backup upload deferred: %s", exc)
            return uploaded, f"{type(exc).__name__}: {exc}"
    return uploaded, None


def _prune(
    ledger: BackupLedger, store: BlobStore | None, settings: Settings, *, remote_reachable: bool
) -> dict[str, list[str]]:
    """Bound local copies; never delete evidence that is not confirmed remote."""
    pruned: dict[str, list[str]] = {"local": [], "remote": []}
    for kind in ("evidence", "state"):
        local = [archive for archive in ledger.archives(kind) if archive.local_path]
        for archive in local[: max(0, len(local) - settings.backup_local_keep)]:
            if archive.status != "uploaded" and (kind == "evidence" or store is not None):
                continue
            assert archive.local_path is not None
            Path(archive.local_path).unlink(missing_ok=True)
            if archive.status == "uploaded":
                ledger.forget_local(kind, archive.token)
            else:
                # A local-only state snapshot now exists nowhere; keeping it
                # "pending" would block every upload once a remote is enabled.
                ledger.delete_archive(kind, archive.token)
            pruned["local"].append(f"{kind}/{archive.token}")
    if store is not None and remote_reachable:
        uploaded = [archive for archive in ledger.archives("state") if archive.status == "uploaded"]
        for archive in uploaded[: max(0, len(uploaded) - settings.backup_remote_state_keep)]:
            store.delete(_remote_name("state", archive.token))
            if store.properties(_manifest_name("state", archive.token)) is not None:
                store.delete(_manifest_name("state", archive.token))
            if archive.local_path:
                Path(archive.local_path).unlink(missing_ok=True)
            ledger.delete_archive("state", archive.token)
            pruned["remote"].append(f"state/{archive.token}")
    return pruned


def run_backup(settings: Settings, store: BlobStore | None = None) -> dict[str, Any]:
    """Archive unseen evidence plus a state snapshot, then upload and prune.

    ``store`` overrides the configured remote (tests pass a local double). With
    no remote configured, archives stay local and evidence is never pruned.
    """
    data_root, directory = backup_directory(settings)
    remote = _remote_for(settings, store)
    with (
        FileLock(str(directory / ".backup.lock"), timeout=1),
        _open_ledger(settings, directory) as ledger,
    ):
        uploaded: list[str] = []
        upload_error: str | None = None
        if remote is not None:
            uploaded, upload_error = _upload_pending(ledger, remote)
        started = datetime.now(UTC)
        token = backup_token(started)
        evidence_archive: str | None = None
        with tempfile.TemporaryDirectory(prefix=f".{token}-", dir=directory) as scratch:
            state_members = snapshot_state(settings, Path(scratch))
            # Do not move evidence enumeration before the state snapshot above:
            # otherwise a restored cursor can claim evidence absent from the chain.
            selected, mtimes, restamp = _select_evidence(scan_evidence(data_root), ledger.files())
            ledger.update_mtimes(restamp)
            if selected:
                record, manifest = _write_kind(
                    settings,
                    directory,
                    "evidence",
                    token,
                    started,
                    selected,
                    ledger.last_evidence_token(),
                )
                ledger.record_archive(
                    record,
                    [
                        FileRecord(
                            entry["path"],
                            entry["sha256"],
                            entry["bytes"],
                            mtimes[entry["path"]],
                            token,
                        )
                        for entry in manifest["files"]
                    ],
                )
                evidence_archive = record.local_path
            state_record, _ = _write_kind(
                settings, directory, "state", token, started, state_members, None
            )
            ledger.record_archive(state_record, [])
        if remote is not None and upload_error is None:
            more, upload_error = _upload_pending(ledger, remote)
            uploaded += more
        pruned = _prune(ledger, remote, settings, remote_reachable=upload_error is None)
        pending = (
            sum(archive.status == "pending" for archive in ledger.archives())
            if remote is not None
            else 0
        )
    return {
        "archive": evidence_archive or state_record.local_path,
        "evidence_archive": evidence_archive,
        "state_archive": state_record.local_path,
        "new_evidence_files": len(selected),
        "uploaded": uploaded,
        "pending_uploads": pending,
        "upload_error": upload_error,
        "remote": remote.description if remote is not None else None,
        "pruned": pruned,
    }


def _require_remote(settings: Settings, store: BlobStore | None) -> BlobStore:
    remote = _remote_for(settings, store)
    if remote is None:
        raise ValueError(
            "Remote backup storage is not configured for this live dataset "
            "(set RQ_BACKUP_AZURE_ACCOUNT_URL)"
        )
    return remote


def _remote_manifests(store: BlobStore) -> list[dict[str, Any]]:
    documents = [json.loads(store.read_bytes(name)) for name in store.list_names("manifests/")]
    return sorted(documents, key=lambda doc: (doc["created_at"], doc["token"], doc["kind"]))


def import_base(
    settings: Settings, archive_path: Path, store: BlobStore | None = None
) -> dict[str, Any]:
    """Seed an empty ledger with a verified full (format 1) archive and upload it."""
    _, directory = backup_directory(settings)
    remote = _require_remote(settings, store)
    source = archive_path.resolve()
    document = verify_backup(source)
    if document["format_version"] != 1:
        raise ValueError("Only a format-1 full archive can seed the backup chain")
    if bool(document.get("is_demo")) != settings.is_demo:
        raise ValueError("The archive's live/demo identity does not match this dataset")
    token = source.stem.removeprefix("ridequeues-")
    with (
        FileLock(str(directory / ".backup.lock"), timeout=1),
        _open_ledger(settings, directory) as ledger,
    ):
        if ledger.archives():
            raise ValueError(
                "The backup ledger already has archives; a base can only seed an empty ledger"
            )
        files = [
            FileRecord(entry["path"], entry["sha256"], entry["bytes"], None, token)
            for entry in document["files"]
            if _is_evidence(entry["path"])
        ]
        ledger.record_archive(
            ArchiveRecord(
                kind="evidence",
                token=token,
                created_at=document["created_at"],
                local_path=str(source),
                size=source.stat().st_size,
                md5=file_md5(source).hex(),
                status="pending",
            ),
            files,
        )
        uploaded, error = _upload_pending(ledger, remote)
    if error:
        raise RuntimeError(f"Base recorded, but its upload failed; the next run retries. {error}")
    return {"token": token, "evidence_files": len(files), "uploaded": uploaded}


def rebuild_ledger(settings: Settings, store: BlobStore | None = None) -> dict[str, Any]:
    """Recreate an empty local ledger from remote manifests (new machine or lost disk)."""
    _, directory = backup_directory(settings)
    remote = _require_remote(settings, store)
    documents = _remote_manifests(remote)
    files = 0
    with (
        FileLock(str(directory / ".backup.lock"), timeout=1),
        _open_ledger(settings, directory) as ledger,
    ):
        if ledger.archives():
            raise ValueError("The backup ledger is not empty; move ledger.sqlite aside first")
        for document in documents:
            kind, token = document["kind"], document["token"]
            found = remote.properties(_remote_name(kind, token))
            if found is None:
                raise RemoteMismatchError(f"Manifest lists missing archive {kind}/{token}")
            records = (
                [
                    FileRecord(entry["path"], entry["sha256"], entry["bytes"], None, token)
                    for entry in document["files"]
                    if _is_evidence(entry["path"])
                ]
                if kind == "evidence"
                else []
            )
            ledger.record_archive(
                ArchiveRecord(
                    kind=kind,
                    token=token,
                    created_at=document["created_at"],
                    local_path=None,
                    size=found.size,
                    md5=found.md5.hex() if found.md5 else "",
                    status="uploaded",
                    parent=document.get("parent"),
                    uploaded_at=_now(),
                ),
                records,
            )
            files += len(records)
    return {"archives": len(documents), "evidence_files": files}


def restore_remote(settings: Settings, destination: Path, store: BlobStore | None = None) -> Path:
    """Download and verify the evidence chain plus the newest state, into an empty directory.

    Evidence archives supply raw/ and enrichment/ (later archives win for changed
    enrichment files). The newest state snapshot supplies everything else; if no
    state snapshot exists, a base archive's own state is used.
    """
    remote = _require_remote(settings, store)
    target = destination.resolve()
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise ValueError("Restore destination must be empty")
    documents = _remote_manifests(remote)
    evidence = [doc for doc in documents if doc["kind"] == "evidence"]
    states = [doc for doc in documents if doc["kind"] == "state"]
    chain = [*evidence, *states[-1:]]
    if not chain:
        raise ValueError("No remote backups were found")
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".restore-download-", dir=target.parent) as scratch:
        sources: dict[str, Path] = {}
        for document in chain:
            kind, token = document["kind"], document["token"]
            local = Path(scratch) / kind / f"{token}.zip"
            remote.download_file(_remote_name(kind, token), local)
            verified = verify_backup(local)
            keep_everything = kind == "state" or not states
            for entry in verified["files"]:
                if keep_everything or _is_evidence(entry["path"]):
                    sources[entry["path"]] = local
        return restore_members(
            sources,
            target,
            {
                "format_version": 2,
                "restored_at": _now(),
                "archives": [f"{doc['kind']}/{doc['token']}" for doc in chain],
            },
        )
