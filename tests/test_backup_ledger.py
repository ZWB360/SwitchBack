from __future__ import annotations

from pathlib import Path

import pytest

from ridequeues.backup_ledger import ArchiveRecord, BackupLedger, FileRecord


def test_ledger_records_archives_files_and_upload_state(tmp_path: Path) -> None:
    with BackupLedger(tmp_path / "ledger.sqlite", data_root=tmp_path, is_demo=False) as ledger:
        ledger.record_archive(
            ArchiveRecord(
                "evidence", "t2", "2026-09-24T00:00:00+00:00", "b.zip", 10, "ab", "pending", "t1"
            ),
            [FileRecord("raw/a.parquet", "sha", 3, 5, "t2")],
        )
        ledger.record_archive(
            ArchiveRecord("evidence", "t1", "2026-09-23T00:00:00+00:00", None, 9, "cd", "uploaded"),
            [],
        )
        ledger.record_archive(
            ArchiveRecord("state", "t2", "2026-09-24T00:00:00+00:00", "s.zip", 4, "ef", "pending"),
            [],
        )
        assert [(a.kind, a.token) for a in ledger.archives()] == [
            ("evidence", "t1"),
            ("evidence", "t2"),
            ("state", "t2"),
        ]
        assert ledger.last_evidence_token() == "t2"
        ledger.mark_uploaded("evidence", "t2", "2026-09-24T01:00:00+00:00")
        ledger.update_mtimes([("raw/a.parquet", 7)])
        ledger.forget_local("state", "t2")
        assert ledger.files()["raw/a.parquet"].mtime_ns == 7
        assert ledger.archives("evidence")[-1].status == "uploaded"
        assert ledger.archives("state")[0].local_path is None
        ledger.delete_archive("state", "t2")
        assert ledger.archives("state") == []


def test_ledger_refuses_a_different_dataset(tmp_path: Path) -> None:
    BackupLedger(tmp_path / "ledger.sqlite", data_root=tmp_path / "live", is_demo=False).close()
    with pytest.raises(ValueError, match="another dataset"):
        BackupLedger(tmp_path / "ledger.sqlite", data_root=tmp_path / "demo", is_demo=True)
