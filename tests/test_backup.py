from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import zipfile
from pathlib import Path
from typing import Any

import pytest

from ridequeues.backup import (
    create_backup,
    restore_backup,
    restore_members,
    scan_evidence,
    verify_backup,
    write_archive,
)
from ridequeues.config import Settings
from ridequeues.ingestion.storage import initialize_raw


def test_backup_restore_preserves_raw_and_sqlite_and_omits_credentials(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None, data_dir=tmp_path / "live", parks_file=tmp_path / "parks.yml"
    )
    initialize_raw(settings)
    settings.parks_file.write_text("parks: [6]\n", encoding="utf-8")
    settings.state_dir.mkdir()
    with sqlite3.connect(settings.state_dir / "registry.sqlite") as db:
        db.execute("create table edits (id integer, name text)")
        db.execute("insert into edits values (1, 'saved curation')")
    (settings.data_dir / ".env").write_text("SECRET=never-back-this-up", encoding="utf-8")
    (settings.state_dir / "preferences.json").write_text('{"favorites":[6]}', encoding="utf-8")
    archive = create_backup(settings, tmp_path / "backups")
    manifest = verify_backup(archive)
    assert manifest["contains_credentials"] is False
    assert all(".env" not in entry["path"] for entry in manifest["files"])
    restored = restore_backup(archive, tmp_path / "restored")
    for original in settings.raw_dir.rglob("*.parquet"):
        assert (
            restored / original.relative_to(settings.data_dir)
        ).read_bytes() == original.read_bytes()
    with sqlite3.connect(restored / "state/registry.sqlite") as db:
        assert db.execute("select name from edits").fetchone() == ("saved curation",)
    assert (restored / "configuration/parks.yml").exists()
    with pytest.raises(ValueError, match="empty"):
        restore_backup(archive, restored)


@pytest.mark.parametrize(
    "member", ["../escape.txt", "/absolute.txt", "state/../../escape.txt", "C:/outside.txt", ".env"]
)
def test_restore_rejects_unsafe_paths_before_writing(tmp_path: Path, member: str) -> None:
    archive = tmp_path / "bad.zip"
    body = b"unsafe"
    manifest = {
        "format_version": 1,
        "files": [{"path": member, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}],
    }
    with zipfile.ZipFile(archive, "w") as target:
        target.writestr(member, body)
        target.writestr("backup-manifest.json", json.dumps(manifest))
    output = tmp_path / "output"
    with pytest.raises(ValueError):
        restore_backup(archive, output)
    assert not output.exists()


def test_restore_rejects_corruption_and_extra_members(tmp_path: Path) -> None:
    archive = tmp_path / "bad.zip"
    manifest = {
        "format_version": 1,
        "files": [
            {"path": "raw/test.json", "bytes": 4, "sha256": hashlib.sha256(b"good").hexdigest()}
        ],
    }
    with zipfile.ZipFile(archive, "w") as target:
        target.writestr("raw/test.json", b"evil")
        target.writestr("backup-manifest.json", json.dumps(manifest))
    with pytest.raises(ValueError, match="checksum"):
        verify_backup(archive)
    with zipfile.ZipFile(archive, "a") as target:
        target.writestr("unlisted", b"x")
    with pytest.raises(ValueError, match="manifest"):
        verify_backup(archive)


def test_backup_output_cannot_recurse_into_raw(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path)
    initialize_raw(settings)
    with pytest.raises(ValueError, match="outside"):
        create_backup(settings, settings.raw_dir / "backups")


def test_backup_cannot_capture_a_cursor_ahead_of_its_immutable_file_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path / "live")
    initialize_raw(settings)
    settings.state_dir.mkdir()
    evidence = settings.raw_dir / "weather"
    evidence.mkdir()
    (evidence / "day-1.json").write_text('{"day":1}', encoding="utf-8")
    cursor = settings.state_dir / "enrichment.sqlite"
    with sqlite3.connect(cursor) as db:
        db.execute("create table coverage (through_day integer)")
        db.execute("insert into coverage values (1)")
    state_json = settings.state_dir / "history_status.json"
    state_json.write_text('{"through_day":1}', encoding="utf-8")
    original_zip = zipfile.ZipFile

    def publish_after_file_manifest(*args: Any, **kwargs: Any) -> zipfile.ZipFile:
        mode = args[1] if len(args) > 1 else kwargs.get("mode", "r")
        if mode == "w":
            # Simulate a collector finishing after the file list was frozen,
            # following the real raw-before-cursor publication order.
            (evidence / "day-2.json").write_text('{"day":2}', encoding="utf-8")
            with sqlite3.connect(cursor) as db:
                db.execute("update coverage set through_day=2")
            replacement = state_json.with_suffix(".replacement")
            replacement.write_text('{"through_day":2}', encoding="utf-8")
            replacement.replace(state_json)
        return original_zip(*args, **kwargs)

    monkeypatch.setattr("ridequeues.backup.zipfile.ZipFile", publish_after_file_manifest)
    archive = create_backup(settings, tmp_path / "backups")
    restored = restore_backup(archive, tmp_path / "restored")
    assert (restored / "raw/weather/day-1.json").exists()
    assert not (restored / "raw/weather/day-2.json").exists()
    with sqlite3.connect(restored / "state/enrichment.sqlite") as db:
        assert db.execute("select through_day from coverage").fetchone() == (1,)
    assert json.loads((restored / "state/history_status.json").read_text())["through_day"] == 1
    # The backup must not alter or roll back the running collector's state.
    assert (evidence / "day-2.json").exists()
    with sqlite3.connect(cursor) as db:
        assert db.execute("select through_day from coverage").fetchone() == (2,)
    assert json.loads(state_json.read_text())["through_day"] == 2


def test_online_snapshot_allows_enrichment_write_before_copy_finishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ridequeues.enrichment import _database, _status, enrichment_status

    settings = Settings(_env_file=None, data_dir=tmp_path / "live")
    initialize_raw(settings)
    with _database(settings) as db:
        db.executemany(
            "INSERT INTO cache VALUES(?,?,?)",
            [
                (f"large-{index}", "2026-09-10T00:00:00+00:00", json.dumps("x" * 16384))
                for index in range(100)
            ],
        )
    original_connect = sqlite3.connect
    writes_during_copy: list[int] = []

    class ObservableConnection(sqlite3.Connection):
        def backup(self, target: sqlite3.Connection, **options: Any) -> None:
            def progress(status: int, remaining: int, total: int) -> None:
                if remaining > 0 and not writes_during_copy:
                    writes_during_copy.append(remaining)
                    # A separate enrichment connection must commit while the
                    # online snapshot is still incomplete, without WAL changes.
                    _status(
                        settings, "weather:97:forecast", "test-provider", "available", "updated"
                    )

            options["progress"] = progress
            super().backup(target, **options)

    def observable_connect(*args: Any, **kwargs: Any) -> sqlite3.Connection:
        kwargs["factory"] = ObservableConnection
        # Fail quickly if a source read lock leaks across backup steps.
        kwargs["timeout"] = 0.25
        return original_connect(*args, **kwargs)

    monkeypatch.setattr("ridequeues.backup.sqlite3.connect", observable_connect)
    archive = create_backup(settings, tmp_path / "backups")
    assert writes_during_copy, "The entire database was copied in one blocking step"
    assert enrichment_status(settings)[0]["detail"] == "updated"
    restored = restore_backup(archive, tmp_path / "restored")
    with original_connect(restored / "state/enrichment.sqlite") as db:
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        assert db.execute("SELECT detail FROM status").fetchone() == ("updated",)


def test_verify_accepts_format_two_and_rejects_unknown_versions(tmp_path: Path) -> None:
    source = tmp_path / "a.json"
    source.write_text("{}", encoding="utf-8")
    archive = tmp_path / "v2.zip"
    write_archive(archive, [(source, "raw/a.json")], {"format_version": 2, "kind": "evidence"})
    assert verify_backup(archive)["kind"] == "evidence"
    bad = tmp_path / "v9.zip"
    with pytest.raises(ValueError, match="Unsupported"):
        write_archive(bad, [(source, "raw/a.json")], {"format_version": 9})
    assert not bad.exists()
    assert not list(tmp_path.glob(".*.partial"))


def test_restore_members_combines_archives_and_later_sources_win(tmp_path: Path) -> None:
    first = tmp_path / "one.json"
    first.write_text("1", encoding="utf-8")
    second = tmp_path / "two.json"
    second.write_text("2", encoding="utf-8")
    older = tmp_path / "older.zip"
    newer = tmp_path / "newer.zip"
    write_archive(
        older, [(first, "enrichment/x.json"), (first, "raw/r.json")], {"format_version": 2}
    )
    write_archive(newer, [(second, "enrichment/x.json")], {"format_version": 2})
    restored = restore_members(
        {"raw/r.json": older, "enrichment/x.json": newer},
        tmp_path / "out",
        {"format_version": 2},
    )
    assert (restored / "raw/r.json").read_text(encoding="utf-8") == "1"
    assert (restored / "enrichment/x.json").read_text(encoding="utf-8") == "2"
    assert (restored / "restore-manifest.json").exists()
    assert not (restored / ".restore-incomplete").exists()


def _evidence_tree(root: Path) -> dict[str, Path]:
    files = {
        "raw/wait_times/park_id=1/dt=2026-09-26/b.parquet": b"bb",
        "raw/wait_times/park_id=1/dt=2026-09-26/a.parquet": b"a",
        "raw/evidence/park_id=1/dt=2026-09-26/a.metadata.json": b"{}",
        "enrichment/history/h.json": b"{}",
        "raw/notes.txt": b"not evidence",
    }
    paths = {}
    for relative, body in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        paths[relative] = path
    return paths


def test_scan_evidence_lists_files_in_order_with_size_and_mtime(tmp_path: Path) -> None:
    root = tmp_path / "live"
    paths = _evidence_tree(root)
    found = scan_evidence(root)
    assert [item.relative for item in found] == [
        "raw/evidence/park_id=1/dt=2026-09-26/a.metadata.json",
        "raw/wait_times/park_id=1/dt=2026-09-26/a.parquet",
        "raw/wait_times/park_id=1/dt=2026-09-26/b.parquet",
        "enrichment/history/h.json",
    ]
    for item in found:
        stat = paths[item.relative].stat()
        assert item.path == paths[item.relative]
        assert (item.size, item.mtime_ns) == (stat.st_size, stat.st_mtime_ns)


def test_scan_evidence_uses_directory_listings_not_per_file_queries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "live"
    _evidence_tree(root)

    def per_file_query(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("scan_evidence queried a file individually")

    for name in ("stat", "lstat", "resolve", "is_symlink", "is_file", "is_dir"):
        monkeypatch.setattr(Path, name, per_file_query)
    assert len(scan_evidence(root)) == 4


def test_scan_evidence_refuses_linked_directories(tmp_path: Path) -> None:
    root = tmp_path / "live"
    _evidence_tree(root)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "x.parquet").write_bytes(b"x")
    link = root / "raw" / "linked"
    try:
        if os.name == "nt":
            import _winapi  # CPython's own tests create junctions this way

            _winapi.CreateJunction(str(outside), str(link))  # type: ignore[attr-defined]
        else:
            link.symlink_to(outside, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"cannot create a directory link here: {exc}")
    with pytest.raises(ValueError, match="link"):
        scan_evidence(root)
