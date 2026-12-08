"""Atomic file replacement with a bounded retry while Windows refuses the replace."""

from __future__ import annotations

import errno
import os
import threading
import time
from pathlib import Path

import pytest

from ridequeues import atomic_files
from ridequeues.atomic_files import remove_file, write_text_atomic

REAL_REPLACE = os.replace


class FakeTime:
    """A clock that only moves when the code under test sleeps, so no test waits."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def fake_time() -> FakeTime:
    return FakeTime()


def refuse_replaces(
    monkeypatch: pytest.MonkeyPatch, refusals: int | None
) -> list[tuple[Path, Path]]:
    """Refuse the first ``refusals`` replaces (every one when None) as an open reader would."""
    calls: list[tuple[Path, Path]] = []

    def replace(source: str | Path, destination: str | Path, **kwargs: object) -> None:
        calls.append((Path(source), Path(destination)))
        if refusals is None or len(calls) <= refusals:
            raise PermissionError(13, "Access is denied")
        REAL_REPLACE(source, destination, **kwargs)

    monkeypatch.setattr(atomic_files.os, "replace", replace)
    return calls


def temporaries(directory: Path) -> list[Path]:
    return list(directory.glob(".*.tmp"))


def test_write_replaces_the_target_and_leaves_no_temporary(tmp_path):
    target = tmp_path / "job-models.json"
    write_text_atomic(target, "first")
    write_text_atomic(target, "second")
    assert target.read_text(encoding="utf-8") == "second"
    assert temporaries(tmp_path) == []


def test_a_refused_replace_is_retried_with_growing_delays(tmp_path, monkeypatch, fake_time):
    target = tmp_path / "job-models.json"
    refuse_replaces(monkeypatch, 3)
    write_text_atomic(target, "written", sleep=fake_time.sleep, clock=fake_time.clock)
    assert target.read_text(encoding="utf-8") == "written"
    assert fake_time.sleeps == [0.05, 0.1, 0.2]
    assert temporaries(tmp_path) == []


def test_a_replace_refused_past_the_budget_raises_and_cleans_up(tmp_path, monkeypatch, fake_time):
    target = tmp_path / "job-models.json"
    target.write_text("old", encoding="utf-8")
    refuse_replaces(monkeypatch, None)
    with pytest.raises(PermissionError):
        write_text_atomic(target, "new", sleep=fake_time.sleep, clock=fake_time.clock)
    assert target.read_text(encoding="utf-8") == "old"
    assert temporaries(tmp_path) == []
    assert sum(fake_time.sleeps) == pytest.approx(5.0)
    assert max(fake_time.sleeps) <= 1.0


def test_other_errors_are_not_retried(tmp_path, monkeypatch, fake_time):
    def broken(source: object, destination: object, **kwargs: object) -> None:
        raise OSError(errno.EIO, "I/O error")

    monkeypatch.setattr(atomic_files.os, "replace", broken)
    with pytest.raises(OSError, match="I/O error"):
        write_text_atomic(
            tmp_path / "job-models.json", "new", sleep=fake_time.sleep, clock=fake_time.clock
        )
    assert fake_time.sleeps == []
    assert temporaries(tmp_path) == []


def test_an_existing_temporary_is_never_overwritten_or_deleted(tmp_path):
    temporary = tmp_path / ".v.pointer.tmp"
    temporary.write_text("someone else's", encoding="utf-8")
    with pytest.raises(FileExistsError):
        write_text_atomic(tmp_path / "current.json", "new", temporary=temporary)
    assert temporary.read_text(encoding="utf-8") == "someone else's"
    assert not (tmp_path / "current.json").exists()


def test_a_named_temporary_is_used_and_removed(tmp_path, monkeypatch):
    target = tmp_path / "current.json"
    temporary = tmp_path / ".v.pointer.tmp"
    calls = refuse_replaces(monkeypatch, 0)
    write_text_atomic(target, "pointer", temporary=temporary)
    assert calls == [(temporary, target)]
    assert not temporary.exists()
    assert target.read_text(encoding="utf-8") == "pointer"


@pytest.mark.skipif(os.name != "nt", reason="only Windows refuses to replace an open file")
def test_an_open_reader_delays_the_write_until_it_closes(tmp_path):
    target = tmp_path / "job-models.json"
    target.write_text("old", encoding="utf-8")
    reader = target.open(encoding="utf-8")
    timer = threading.Timer(0.3, reader.close)
    started = time.monotonic()
    timer.start()
    try:
        write_text_atomic(target, "new")
    finally:
        timer.cancel()
        reader.close()
    assert time.monotonic() - started >= 0.25
    assert target.read_text(encoding="utf-8") == "new"


def test_remove_file_retries_a_refused_delete(tmp_path, monkeypatch, fake_time):
    target = tmp_path / "build-pause.json"
    target.write_text("{}", encoding="utf-8")
    real_unlink = os.unlink
    calls: list[Path] = []

    def unlink(path: str | Path, **kwargs: object) -> None:
        calls.append(Path(path))
        if len(calls) <= 2:
            raise PermissionError(13, "Access is denied")
        real_unlink(path, **kwargs)

    monkeypatch.setattr(atomic_files.os, "unlink", unlink)
    assert remove_file(target, sleep=fake_time.sleep, clock=fake_time.clock) is True
    assert not target.exists()
    assert calls == [target, target, target]
    assert fake_time.sleeps == [0.05, 0.1]
    assert remove_file(target, sleep=fake_time.sleep, clock=fake_time.clock) is False
    assert fake_time.sleeps == [0.05, 0.1]
