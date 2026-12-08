from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any

import pytest

from ridequeues.backup import (
    ALLOWED_SUFFIXES,
    EVIDENCE_DIRS,
    EvidenceFile,
    create_backup,
    verify_backup,
)
from ridequeues.backup_ledger import BackupLedger, FileRecord
from ridequeues.blobstore import BlobProperties, LocalDirBlobStore, file_md5
from ridequeues.config import Settings
from ridequeues.incremental_backup import (
    RemoteMismatchError,
    _select_evidence,
    import_base,
    rebuild_ledger,
    restore_remote,
    run_backup,
)
from ridequeues.ingestion.storage import initialize_raw
from ridequeues.operations import backup_worker, job_status


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path / "live",
        backup_dir=tmp_path / "backups",
        parks_file=tmp_path / "parks.yml",
        **overrides,
    )
    initialize_raw(settings)
    settings.state_dir.mkdir(exist_ok=True)
    with sqlite3.connect(settings.state_dir / "registry.sqlite") as db:
        db.execute("create table if not exists edits (name text)")
    return settings


def _evidence(settings: Settings, relative: str, body: bytes) -> Path:
    path = settings.data_dir / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return path


def _members(archive: str | None) -> set[str]:
    assert archive is not None
    return {entry["path"] for entry in verify_backup(Path(archive))["files"]}


def test_first_run_archives_evidence_and_a_state_snapshot(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _evidence(settings, "raw/x/a.parquet", b"a")
    report = run_backup(settings)
    assert "raw/x/a.parquet" in _members(report["evidence_archive"])
    assert "state/registry.sqlite" in _members(report["state_archive"])
    assert report["remote"] is None and report["pending_uploads"] == 0


def test_later_runs_archive_only_unseen_evidence(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _evidence(settings, "raw/x/a.parquet", b"a")
    run_backup(settings)
    unchanged = run_backup(settings)
    assert unchanged["evidence_archive"] is None and unchanged["new_evidence_files"] == 0
    assert unchanged["state_archive"] is not None
    _evidence(settings, "raw/x/b.parquet", b"b")
    assert _members(run_backup(settings)["evidence_archive"]) == {"raw/x/b.parquet"}


def test_changed_raw_file_fails_and_names_the_file(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    path = _evidence(settings, "raw/x/a.parquet", b"a")
    run_backup(settings)
    path.write_bytes(b"tampered")
    with pytest.raises(ValueError, match="raw/x/a.parquet"):
        run_backup(settings)


def test_changed_enrichment_file_is_archived_again(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    path = _evidence(settings, "enrichment/history/p.json", b"{}")
    run_backup(settings)
    path.write_bytes(b'{"v":2}')
    assert _members(run_backup(settings)["evidence_archive"]) == {"enrichment/history/p.json"}


def test_touched_but_identical_file_is_not_archived(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    path = _evidence(settings, "raw/x/a.parquet", b"a")
    run_backup(settings)
    stat = path.stat()
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 10_000_000_000))
    assert run_backup(settings)["evidence_archive"] is None


def test_backup_directory_cannot_be_shared_by_two_datasets(tmp_path: Path) -> None:
    run_backup(_settings(tmp_path))
    other = Settings(_env_file=None, data_dir=tmp_path / "other", backup_dir=tmp_path / "backups")
    initialize_raw(other)
    with pytest.raises(ValueError, match="another dataset"):
        run_backup(other)


def test_demo_datasets_are_never_uploaded(tmp_path: Path) -> None:
    settings = _settings(tmp_path, is_demo=True)
    store = LocalDirBlobStore(tmp_path / "remote")
    report = run_backup(settings, store)
    assert report["remote"] is None and store.list_names("") == []


class FailingStore(LocalDirBlobStore):
    """Local store whose archive uploads fail until ``fail`` is cleared."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.fail = True

    def upload_file(self, name: str, source: Path, md5: bytes) -> None:
        if self.fail:
            raise ConnectionError("network unreachable")
        super().upload_file(name, source, md5)


def test_archives_upload_with_matching_size_md5_and_manifest(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _evidence(settings, "raw/x/a.parquet", b"a")
    store = LocalDirBlobStore(tmp_path / "remote")
    report = run_backup(settings, store)
    assert report["pending_uploads"] == 0 and report["upload_error"] is None
    for key, kind in (("evidence_archive", "evidence"), ("state_archive", "state")):
        local = Path(report[key])
        assert store.properties(f"{kind}/{local.stem}.zip") == BlobProperties(
            local.stat().st_size, file_md5(local)
        )
        manifest = json.loads(store.read_bytes(f"manifests/{kind}/{local.stem}.json"))
        assert manifest["kind"] == kind and manifest["token"] == local.stem


def test_failed_upload_stays_pending_without_duplicating_files(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _evidence(settings, "raw/x/a.parquet", b"a")
    store = FailingStore(tmp_path / "remote")
    first = run_backup(settings, store)
    assert first["pending_uploads"] == 2 and "network unreachable" in first["upload_error"]
    _evidence(settings, "raw/x/b.parquet", b"b")
    second = run_backup(settings, store)
    assert _members(second["evidence_archive"]) == {"raw/x/b.parquet"}
    assert second["pending_uploads"] == 4
    store.fail = False
    third = run_backup(settings, store)
    assert third["pending_uploads"] == 0 and third["upload_error"] is None
    assert len(third["uploaded"]) == 5
    assert len(store.list_names("evidence/")) == 2


def test_identical_existing_remote_blob_counts_as_uploaded(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _evidence(settings, "raw/x/a.parquet", b"a")
    store = FailingStore(tmp_path / "remote")
    local = Path(run_backup(settings, store)["evidence_archive"])
    store.fail = False
    # Simulate a crash after the upload but before the ledger recorded it.
    store.upload_file(f"evidence/{local.stem}.zip", local, file_md5(local))
    assert run_backup(settings, store)["pending_uploads"] == 0


def test_mismatched_remote_blob_is_an_error(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _evidence(settings, "raw/x/a.parquet", b"a")
    store = FailingStore(tmp_path / "remote")
    local = Path(run_backup(settings, store)["evidence_archive"])
    wrong = tmp_path / "wrong.zip"
    wrong.write_bytes(b"not the archive")
    store.fail = False
    store.upload_file(f"evidence/{local.stem}.zip", wrong, file_md5(wrong))
    with pytest.raises(RemoteMismatchError):
        run_backup(settings, store)


def test_without_remote_evidence_is_never_pruned_but_state_is(tmp_path: Path) -> None:
    settings = _settings(tmp_path, backup_local_keep=2)
    for index in range(4):
        _evidence(settings, f"raw/x/{index}.parquet", b"x")
        run_backup(settings)
    assert len(list((settings.backup_dir / "evidence").glob("*.zip"))) == 4
    assert len(list((settings.backup_dir / "state").glob("*.zip"))) == 2


def test_enabling_a_remote_after_local_only_pruning_uploads_what_remains(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path, backup_local_keep=1)
    for index in range(3):
        _evidence(settings, f"raw/x/{index}.parquet", b"x")
        run_backup(settings)
    store = LocalDirBlobStore(tmp_path / "remote")
    report = run_backup(settings, store)
    assert report["pending_uploads"] == 0 and report["upload_error"] is None
    assert len(store.list_names("evidence/")) == 3


def test_uploaded_evidence_is_pruned_locally_and_kept_remotely(tmp_path: Path) -> None:
    settings = _settings(tmp_path, backup_local_keep=2)
    store = LocalDirBlobStore(tmp_path / "remote")
    for index in range(4):
        _evidence(settings, f"raw/x/{index}.parquet", b"x")
        run_backup(settings, store)
    assert len(list((settings.backup_dir / "evidence").glob("*.zip"))) == 2
    assert len(store.list_names("evidence/")) == 4


def test_pending_archives_are_not_pruned_while_remote_is_unreachable(tmp_path: Path) -> None:
    settings = _settings(tmp_path, backup_local_keep=1)
    store = FailingStore(tmp_path / "remote")
    for index in range(3):
        _evidence(settings, f"raw/x/{index}.parquet", b"x")
        run_backup(settings, store)
    assert len(list((settings.backup_dir / "evidence").glob("*.zip"))) == 3
    assert len(list((settings.backup_dir / "state").glob("*.zip"))) == 3


def test_remote_state_keeps_only_the_newest_snapshots(tmp_path: Path) -> None:
    settings = _settings(tmp_path, backup_remote_state_keep=2)
    store = LocalDirBlobStore(tmp_path / "remote")
    tokens = [Path(run_backup(settings, store)["state_archive"]).stem for _ in range(4)]
    assert set(store.list_names("state/")) == {f"state/{token}.zip" for token in tokens[-2:]}
    assert set(store.list_names("manifests/state/")) == {
        f"manifests/state/{token}.json" for token in tokens[-2:]
    }
    assert len(store.list_names("evidence/")) == 1


def test_import_base_seeds_the_ledger_so_its_files_are_not_archived_again(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    _evidence(settings, "raw/x/a.parquet", b"a")
    base = create_backup(settings)
    store = LocalDirBlobStore(tmp_path / "remote")
    token = base.stem.removeprefix("ridequeues-")
    assert import_base(settings, base, store)["uploaded"] == [f"evidence/{token}.zip"]
    assert run_backup(settings, store)["evidence_archive"] is None
    _evidence(settings, "raw/x/b.parquet", b"b")
    assert _members(run_backup(settings, store)["evidence_archive"]) == {"raw/x/b.parquet"}


def test_import_base_needs_a_remote_and_an_empty_ledger(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    base = create_backup(settings)
    with pytest.raises(ValueError, match="not configured"):
        import_base(settings, base)
    store = LocalDirBlobStore(tmp_path / "remote")
    run_backup(settings, store)
    with pytest.raises(ValueError, match="already has archives"):
        import_base(settings, base, store)


def test_rebuilt_ledger_matches_the_original(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    store = LocalDirBlobStore(tmp_path / "remote")
    _evidence(settings, "raw/x/a.parquet", b"a")
    import_base(settings, create_backup(settings), store)
    history = _evidence(settings, "enrichment/h.json", b"1")
    run_backup(settings, store)
    history.write_bytes(b"2")
    run_backup(settings, store)

    def snapshot(backup_dir: Path) -> tuple[dict[str, Any], list[Any]]:
        with BackupLedger(
            backup_dir / "ledger.sqlite", data_root=settings.data_dir, is_demo=False
        ) as ledger:
            files = {p: (r.sha256, r.size, r.token) for p, r in ledger.files().items()}
            archives = [(a.kind, a.token, a.size, a.md5, a.status) for a in ledger.archives()]
        return files, archives

    original = snapshot(settings.backup_dir)
    rebuilt = settings.model_copy(update={"backup_dir": tmp_path / "fresh-backups"})
    assert rebuild_ledger(rebuilt, store)["archives"] == len(original[1])
    assert snapshot(rebuilt.backup_dir) == original


def test_restore_remote_reproduces_evidence_and_the_newest_state(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    store = LocalDirBlobStore(tmp_path / "remote")
    _evidence(settings, "raw/x/a.parquet", b"a")
    import_base(settings, create_backup(settings), store)
    _evidence(settings, "raw/x/b.parquet", b"b")
    history = _evidence(settings, "enrichment/h.json", b"1")
    run_backup(settings, store)
    history.write_bytes(b"2")
    with sqlite3.connect(settings.state_dir / "registry.sqlite") as db:
        db.execute("insert into edits values ('latest')")
    run_backup(settings, store)

    restored = restore_remote(settings, tmp_path / "restored", store)
    for name in EVIDENCE_DIRS:
        for original in (settings.data_dir / name).rglob("*"):
            if original.is_file() and original.suffix in ALLOWED_SUFFIXES:
                copy = restored / original.relative_to(settings.data_dir)
                assert copy.read_bytes() == original.read_bytes()
    with sqlite3.connect(restored / "state/registry.sqlite") as db:
        assert ("latest",) in db.execute("select name from edits").fetchall()
    assert (restored / "restore-manifest.json").exists()
    with pytest.raises(ValueError, match="empty"):
        restore_remote(settings, restored, store)


def test_restore_remote_needs_configured_storage(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="not configured"):
        restore_remote(_settings(tmp_path), tmp_path / "restored")


def test_backup_worker_runs_the_incremental_backup(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    backup_worker(settings, once=True)
    result = job_status(settings, "backup")["result"]
    assert result["state_archive"] and result["pending_uploads"] == 0


def test_selection_trusts_the_scanned_size_and_mtime(tmp_path: Path) -> None:
    # Neither path exists: selection must decide from the scan, not stat each file.
    absent = tmp_path / "absent.parquet"
    known = {"raw/x/a.parquet": FileRecord("raw/x/a.parquet", "sha", 1, 5, "t1")}
    evidence = [
        EvidenceFile(absent, "raw/x/a.parquet", 1, 5),
        EvidenceFile(absent, "raw/x/b.parquet", 2, 7),
    ]
    selected, mtimes, restamp = _select_evidence(evidence, known)
    assert selected == [(absent, "raw/x/b.parquet")]
    assert mtimes == {"raw/x/b.parquet": 7} and restamp == []
