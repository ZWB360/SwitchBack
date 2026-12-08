"""Retention cleanup: fingerprints, protections, preview, and approved apply."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from support import make_link

from ridequeues import cli
from ridequeues.build_pause import clear_pause, read_pause, set_pause
from ridequeues.cleanup import apply as cleanup_apply
from ridequeues.cleanup.apply import apply_manifest
from ridequeues.cleanup.fingerprint import UnsafeEntry, contained, fingerprint
from ridequeues.cleanup.preview import MANIFEST, preview
from ridequeues.cleanup.protections import (
    ProtectionUnknown,
    active_build,
    add_hold,
    protected_versions,
    read_holds,
)
from ridequeues.cleanup.rules import WAREHOUSE_RULES
from ridequeues.config import Settings

NOW = datetime.now(UTC).replace(microsecond=0)
OLD = NOW - timedelta(days=20)
RECENT = NOW - timedelta(days=3)


def version(when: datetime, suffix: str) -> str:
    return f"{when:%Y%m%dT%H%M%S}_{suffix}"


def set_times(path: Path, when: datetime) -> None:
    stamp = when.timestamp()
    for item in [path, *path.rglob("*")] if path.is_dir() else [path]:
        os.utime(item, (stamp, stamp))


def test_directory_fingerprint_is_stable_and_detects_changes(tmp_path):
    tree = tmp_path / "report"
    (tree / "logs").mkdir(parents=True)
    (tree / "build.log").write_text("ok", encoding="utf-8")
    (tree / "logs" / "dbt.log").write_text("dbt", encoding="utf-8")
    set_times(tree, OLD)
    first = fingerprint(tree)
    assert first == fingerprint(tree)
    assert (first.kind, first.files, first.size) == ("directory", 2, 5)
    assert first.newest_mtime_ns == int(OLD.timestamp()) * 1_000_000_000
    (tree / "logs" / "late.log").write_text("x", encoding="utf-8")
    set_times(tree, OLD)
    assert fingerprint(tree).tree_digest != first.tree_digest


def test_file_fingerprint_detects_a_rewrite(tmp_path):
    path = tmp_path / "candidate.duckdb"
    path.write_bytes(b"12345")
    first = fingerprint(path)
    assert (first.kind, first.size, first.tree_digest) == ("file", 5, None)
    path.write_bytes(b"123456")
    assert fingerprint(path) != first


def test_links_and_reparse_points_are_refused(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    (real / "a.txt").write_text("a", encoding="utf-8")
    link = tmp_path / "link"
    make_link(real, link)
    with pytest.raises(UnsafeEntry):
        fingerprint(link)
    parent = tmp_path / "parent"
    parent.mkdir()
    make_link(real, parent / "inner")
    with pytest.raises(UnsafeEntry):
        fingerprint(parent)
    assert contained(real / "a.txt", tmp_path)
    assert not contained(link / "a.txt", tmp_path)
    assert not contained(tmp_path / ".." / "elsewhere", tmp_path)
    assert not contained(tmp_path, tmp_path)


@pytest.fixture
def settings(tmp_path) -> Settings:
    configured = Settings(
        _env_file=None, data_dir=tmp_path / "repo" / "data" / "live", is_demo=False
    )
    for name in ("builds", "versions", "reports"):
        (configured.warehouse_dir / name).mkdir(parents=True)
    configured.state_dir.mkdir(parents=True)
    return configured


def publish(settings: Settings, name: str) -> None:
    (settings.warehouse_dir / "versions" / f"{name}.duckdb").write_bytes(b"db")


def point_current(settings: Settings, name: str) -> None:
    pointer = {"version": name, "database": f"{name}.duckdb"}
    (settings.warehouse_dir / "current.json").write_text(json.dumps(pointer), encoding="utf-8")


def build_status(settings: Settings, **status: str) -> None:
    path = settings.state_dir / "warehouse_status.json"
    path.write_text(json.dumps(status), encoding="utf-8")


def report(settings: Settings, name: str, when: datetime, *, failed: bool = False) -> Path:
    path = settings.warehouse_dir / "reports" / name
    (path / "target").mkdir(parents=True)
    (path / "build.log").write_text("log", encoding="utf-8")
    results = {"results": [{"status": "error" if failed else "success"}]}
    (path / "target" / "run_results.json").write_text(json.dumps(results), encoding="utf-8")
    set_times(path, when)
    return path


def test_protected_versions_cover_current_retained_and_held(settings):
    publish(settings, version(OLD, "aaaaaaaa"))
    point_current(settings, version(OLD, "bbbbbbbb"))
    add_hold(settings, version(OLD, "cccccccc"), "forecast investigation", today=NOW.date())
    assert protected_versions(settings) == {
        version(OLD, "aaaaaaaa"): "retained publication",
        version(OLD, "bbbbbbbb"): "current publication",
        version(OLD, "cccccccc"): "held: forecast investigation",
    }
    stored = json.loads(
        (settings.warehouse_dir / "retention-holds.json").read_text(encoding="utf-8")
    )
    assert stored == {
        "holds": [
            {
                "version": version(OLD, "cccccccc"),
                "reason": "forecast investigation",
                "added": NOW.date().isoformat(),
            }
        ]
    }


def test_holds_reject_duplicates_bad_versions_and_malformed_files(settings):
    held = version(OLD, "cccccccc")
    add_hold(settings, held, "first", today=NOW.date())
    with pytest.raises(ValueError, match="already held"):
        add_hold(settings, held, "again", today=NOW.date())
    with pytest.raises(ValueError, match="not a build version"):
        add_hold(settings, "latest", "x", today=NOW.date())
    (settings.warehouse_dir / "retention-holds.json").write_text(
        '{"holds": "all"}', encoding="utf-8"
    )
    with pytest.raises(ValueError, match="holds"):
        read_holds(settings)


def test_unreadable_current_pointer_stops_cleanup(settings):
    (settings.warehouse_dir / "current.json").write_text("{", encoding="utf-8")
    with pytest.raises(ValueError, match="current.json"):
        protected_versions(settings)


def test_active_build_comes_only_from_a_running_status(settings):
    assert active_build(settings) is None
    build_status(settings, status="running", version=version(RECENT, "dddddddd"))
    assert active_build(settings) == version(RECENT, "dddddddd")
    build_status(settings, status="failed", version=version(RECENT, "dddddddd"))
    assert active_build(settings) is None
    (settings.state_dir / "warehouse_status.json").write_text("{", encoding="utf-8")
    with pytest.raises(ProtectionUnknown):
        active_build(settings)


@pytest.fixture
def populated(settings):
    """One example of every candidate rule and every protection."""
    repo = settings.data_dir.parents[1]
    names = {
        "old_report": version(OLD, "aaaaaaaa"),
        "failed_report": version(OLD, "abababab"),
        "recent_report": version(RECENT, "bbbbbbbb"),
        "retained": version(OLD, "cccccccc"),
        "current": version(OLD, "dddddddd"),
        "held": version(OLD, "eeeeeeee"),
        "leftover": version(OLD, "ffffffff"),
        "active": version(RECENT, "12345678"),
        "temp": version(OLD, "87654321"),
    }
    report(settings, names["old_report"], OLD)
    report(settings, names["failed_report"], OLD, failed=True)
    report(settings, names["recent_report"], RECENT)
    for key in ("retained", "current", "held"):
        report(settings, names[key], OLD)
    publish(settings, names["retained"])
    point_current(settings, names["current"])
    add_hold(settings, names["held"], "forecast investigation", today=NOW.date())
    builds = settings.warehouse_dir / "builds"
    (builds / f"{names['leftover']}.duckdb").write_bytes(b"x" * 10)
    (builds / f"{names['leftover']}.duckdb.wal").write_bytes(b"w" * 3)
    (builds / f"{names['active']}.duckdb").write_bytes(b"y" * 7)
    build_status(settings, status="running", version=names["active"])
    (settings.warehouse_dir / f".{names['temp']}.canonical.tmp").write_bytes(b"t")
    artifacts = repo / "artifacts"
    artifacts.mkdir()
    for when, text in ((OLD, "old"), (RECENT, "new")):
        copy = artifacts / f"service.stderr.log.before-{when.astimezone():%Y%m%d-%H%M%S}"
        copy.write_text(text, encoding="utf-8")
        set_times(copy, when)
    active_log = artifacts / "service.stderr.log"
    active_log.write_text("live", encoding="utf-8")
    set_times(active_log, OLD)
    scratch = repo / "data" / "test-warehouse-v2"
    (scratch / "warehouse").mkdir(parents=True)
    (scratch / "warehouse" / "parks.duckdb").write_bytes(b"s" * 5)
    set_times(scratch, OLD)
    return repo, names


def manifest_of(result) -> dict:
    return json.loads((result.directory / MANIFEST).read_text(encoding="utf-8"))


def targets_by_rule(result) -> dict[str, set[str]]:
    found: dict[str, set[str]] = defaultdict(set)
    for target in manifest_of(result)["targets"]:
        found[target["rule"]].add(Path(target["members"][0]["path"]).name)
    return dict(found)


def test_preview_lists_exactly_the_unprotected_candidates(settings, populated):
    repo, names = populated
    scratch = repo / "data" / "test-warehouse-v2"
    result = preview(settings, repo_root=repo, nominated=[scratch], now=NOW)
    assert targets_by_rule(result) == {
        "report": {names["old_report"], names["failed_report"]},
        "build-leftover": {f"{names['leftover']}.duckdb"},
        "interrupted-temp": {f".{names['temp']}.canonical.tmp"},
        "log-copy": {f"service.stderr.log.before-{OLD.astimezone():%Y%m%d-%H%M%S}"},
        "nominated": {"test-warehouse-v2"},
    }
    document = manifest_of(result)
    leftover = next(t for t in document["targets"] if t["rule"] == "build-leftover")
    assert {Path(m["path"]).name for m in leftover["members"]} == {
        f"{names['leftover']}.duckdb",
        f"{names['leftover']}.duckdb.wal",
    }
    observations = {
        t["version"]: t["observation"] for t in document["targets"] if t["rule"] == "report"
    }
    assert observations == {
        names["old_report"]: "unknown",
        names["failed_report"]: "run_results.json reports failures",
    }
    reasons = {Path(item["path"]).name: item["reason"] for item in document["skipped"]}
    assert reasons[names["retained"]] == "protected: retained publication"
    assert reasons[names["current"]] == "protected: current publication"
    assert reasons[names["held"]] == "protected: held: forecast investigation"
    assert reasons[f"{names['active']}.duckdb"] == "protected: active build"
    assert result.digest == hashlib.sha256((result.directory / MANIFEST).read_bytes()).hexdigest()
    assert result.digest in (result.directory / "summary.md").read_text(encoding="utf-8")


def test_preview_changes_nothing_but_its_own_manifest(settings, populated):
    repo, _ = populated

    def listing() -> dict[str, tuple[int, int]]:
        return {
            str(path.relative_to(repo)): (path.stat().st_size, path.stat().st_mtime_ns)
            for path in repo.rglob("*")
            if path.is_file() and path.relative_to(repo).parts[:3] != ("data", "live", "cleanup")
        }

    before = listing()
    preview(settings, repo_root=repo, now=NOW)
    assert listing() == before


def test_unreadable_build_status_withholds_build_files_only(settings, populated):
    repo, names = populated
    (settings.state_dir / "warehouse_status.json").write_text("{", encoding="utf-8")
    result = preview(settings, repo_root=repo, now=NOW)
    rules = targets_by_rule(result)
    assert "build-leftover" not in rules and "interrupted-temp" not in rules
    assert rules["report"] == {names["old_report"], names["failed_report"]}
    assert any("build status is unreadable" in note for note in manifest_of(result)["notes"])


def test_nominations_must_be_whole_scratch_datasets(settings, populated):
    repo, _ = populated
    for bad in (
        repo / "data" / "live",
        repo / "data" / "backups",
        repo / "src",
        repo / "data" / "test-warehouse-v2" / "warehouse",
    ):
        with pytest.raises(ValueError):
            preview(settings, repo_root=repo, nominated=[bad], now=NOW)


def test_preview_refuses_a_missing_data_dir(tmp_path):
    repo = tmp_path / "repo"
    missing = repo / "data" / "live"
    settings = Settings(_env_file=None, data_dir=missing, is_demo=False)
    with pytest.raises(ValueError, match="does not exist"):
        preview(settings, repo_root=repo, now=NOW)
    assert not missing.exists()
    assert not (repo / "data").exists()


def test_protected_dataset_names_are_refused_in_any_case(settings, populated):
    repo, _ = populated
    for name in ("backups", "demo"):
        (repo / "data" / name / "x").mkdir(parents=True)
        (repo / "data" / name / "x" / "keep.txt").write_text("keep", encoding="utf-8")
    for alias in ("BACKUPS", "Live", "DEMO"):
        path = repo / "data" / alias
        if not path.exists():  # A case-sensitive file system: a distinct directory.
            path.mkdir()
        with pytest.raises(ValueError, match="protected dataset"):
            preview(settings, repo_root=repo, nominated=[path], now=NOW)
    assert (repo / "data" / "backups" / "x" / "keep.txt").exists()
    assert not (settings.data_dir / "cleanup").exists()


def test_nominations_must_be_their_own_canonical_path(settings, populated):
    repo, _ = populated
    scratch = repo / "data" / "test-warehouse-v2"
    (repo / "data" / "backups").mkdir()
    with pytest.raises(ValueError, match=r"'\.\.'"):
        preview(settings, repo_root=repo, nominated=[scratch / ".." / "backups"], now=NOW)
    alias = repo / "data" / "scratch-alias"
    make_link(scratch, alias)
    with pytest.raises(ValueError, match="canonical"):
        preview(settings, repo_root=repo, nominated=[alias], now=NOW)
    with pytest.raises(ValueError, match="does not exist"):
        preview(settings, repo_root=repo, nominated=[repo / "data" / "missing"], now=NOW)
    assert (scratch / "warehouse" / "parks.duckdb").exists()


@pytest.mark.skipif(os.name != "nt", reason="8.3 short names exist only on Windows")
def test_short_name_aliases_are_refused(settings, populated):
    import ctypes

    repo, _ = populated
    scratch = repo / "data" / "test-warehouse-v2"
    buffer = ctypes.create_unicode_buffer(1024)
    ctypes.windll.kernel32.GetShortPathNameW(str(scratch), buffer, len(buffer))
    short = Path(buffer.value).name
    if not short or short.casefold() == scratch.name.casefold():
        pytest.skip("this volume does not generate 8.3 short names")
    with pytest.raises(ValueError, match="canonical"):
        preview(settings, repo_root=repo, nominated=[repo / "data" / short], now=NOW)


def test_linked_reports_are_skipped_not_followed(settings, populated, tmp_path):
    repo, _ = populated
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep.txt").write_text("keep", encoding="utf-8")
    linked = settings.warehouse_dir / "reports" / version(OLD, "0000000a")
    make_link(outside, linked)
    result = preview(settings, repo_root=repo, now=NOW)
    assert linked.name not in targets_by_rule(result)["report"]
    assert (outside / "keep.txt").exists()


def approved(settings, repo, **kwargs):
    result = preview(settings, repo_root=repo, now=NOW, **kwargs)
    return result.directory / MANIFEST, result.digest


def test_apply_deletes_exactly_the_approved_targets(settings, populated):
    repo, names = populated
    manifest, digest = approved(settings, repo, nominated=[repo / "data" / "test-warehouse-v2"])
    outcomes = apply_manifest(
        settings, manifest, digest, repo_root=repo, now=NOW + timedelta(hours=1)
    )
    assert {outcome.status for outcome in outcomes} == {"deleted"}
    remaining = sorted(path.name for path in (settings.warehouse_dir / "reports").iterdir())
    assert remaining == sorted(names[k] for k in ("recent_report", "retained", "current", "held"))
    builds = sorted(path.name for path in (settings.warehouse_dir / "builds").iterdir())
    assert builds == [f"{names['active']}.duckdb"]
    assert not (settings.warehouse_dir / f".{names['temp']}.canonical.tmp").exists()
    assert not (repo / "data" / "test-warehouse-v2").exists()
    assert sorted(path.name for path in (repo / "artifacts").iterdir()) == sorted(
        ["service.stderr.log", f"service.stderr.log.before-{RECENT.astimezone():%Y%m%d-%H%M%S}"]
    )
    result = json.loads(manifest.with_name("result.json").read_text(encoding="utf-8"))
    assert result["digest"] == digest and len(result["outcomes"]) == len(outcomes)
    assert result["status"] == "complete"


def test_apply_refuses_mismatched_expired_foreign_or_reused_manifests(
    settings, populated, tmp_path
):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    with pytest.raises(ValueError, match="digest"):
        apply_manifest(settings, manifest, "0" * 64, repo_root=repo, now=NOW)
    with pytest.raises(ValueError, match="24 hours"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW + timedelta(hours=25))
    other = Settings(_env_file=None, data_dir=tmp_path / "other", is_demo=False)
    with pytest.raises(ValueError, match="different data directory"):
        apply_manifest(other, manifest, digest, repo_root=repo, now=NOW)
    apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    with pytest.raises(ValueError, match="already applied"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    assert (settings.warehouse_dir / "reports" / names["recent_report"]).exists()


def test_apply_skips_targets_that_changed_or_became_protected(settings, populated):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    changed = settings.warehouse_dir / "reports" / names["old_report"]
    (changed / "late.log").write_text("new evidence", encoding="utf-8")
    set_times(changed, OLD)
    add_hold(settings, names["failed_report"], "keep for review", today=NOW.date())
    outcomes = {
        Path(o.path).name: o
        for o in apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    }
    assert (outcomes[names["old_report"]].status, outcomes[names["old_report"]].reason) == (
        "skipped",
        "changed since preview",
    )
    assert outcomes[names["failed_report"]].reason == "protected: held: keep for review"
    assert changed.exists()
    assert (settings.warehouse_dir / "reports" / names["failed_report"]).exists()


def tamper(manifest: Path, change) -> str:
    """Rewrite a manifest as a reviewer could, returning the digest that approves it."""
    document = json.loads(manifest.read_text(encoding="utf-8"))
    change(document)
    body = (json.dumps(document, indent=2, sort_keys=True) + "\n").encode("utf-8")
    manifest.write_bytes(body)
    return hashlib.sha256(body).hexdigest()


def test_apply_skips_targets_whose_shape_does_not_match_their_rule(settings, populated):
    repo, names = populated
    manifest, _ = approved(settings, repo)
    warehouse = settings.warehouse_dir.resolve()
    published = warehouse / "versions" / f"{names['retained']}.duckdb"
    active = warehouse / "builds" / f"{names['active']}.duckdb"

    def member(path: Path) -> dict:
        return {"path": str(path), "fingerprint": fingerprint(path).to_json()}

    def change(document: dict) -> None:
        by_rule = {target["rule"]: target for target in document["targets"]}
        report_target = next(t for t in document["targets"] if t["version"] == names["old_report"])
        report_target["root"] = str(published.parent)
        report_target["members"] = [member(published)]
        by_rule["interrupted-temp"]["members"] = [member(published)]
        by_rule["build-leftover"]["members"] = [member(active)]

    digest = tamper(manifest, change)
    outcomes = apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    tampered = [o for o in outcomes if Path(o.path) in {published, active}]
    assert len(tampered) == 3
    assert all(o.status == "skipped" for o in tampered), tampered
    assert all(o.reason.startswith("does not match its rule") for o in tampered)
    assert published.exists() and active.exists()


def test_apply_refuses_a_malformed_manifest_before_deleting(settings, populated):
    repo, names = populated
    manifest, _ = approved(settings, repo)

    def change(document: dict) -> None:
        document["targets"][-1]["members"] = []

    digest = tamper(manifest, change)
    with pytest.raises(ValueError, match="malformed target"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    assert (settings.warehouse_dir / "reports" / names["old_report"]).exists()


def test_summary_lists_every_member_and_its_root(settings, populated):
    repo, names = populated
    result = preview(settings, repo_root=repo, now=NOW)
    summary = (result.directory / "summary.md").read_text(encoding="utf-8")
    builds = settings.warehouse_dir.resolve() / "builds"
    for name in (f"{names['leftover']}.duckdb", f"{names['leftover']}.duckdb.wal"):
        assert f"`{builds / name}`" in summary
    assert f"`{builds}`" in summary


def test_a_busy_writer_lock_stops_cleanup_before_deleting(settings, populated):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    lock = str(settings.warehouse_dir.resolve() / "writer.lock")
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time\nfrom filelock import FileLock\n"
            "lock = FileLock(sys.argv[1]); lock.acquire(); print('held', flush=True); time.sleep(60)",
            lock,
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
        outcomes = apply_manifest(
            settings, manifest, digest, repo_root=repo, now=NOW, lock_wait_seconds=0
        )
    finally:
        holder.kill()
        holder.wait()
    assert all(o.status == "skipped" and "writer lock" in o.reason for o in outcomes)
    assert outcomes.status == "stopped" and "writer lock" in outcomes.reason
    record = json.loads(manifest.with_name("result.json").read_text(encoding="utf-8"))
    assert record["status"] == "stopped" and "writer lock" in record["reason"]
    assert (settings.warehouse_dir / "reports" / names["old_report"]).exists()
    assert (
        repo / "artifacts" / f"service.stderr.log.before-{OLD.astimezone():%Y%m%d-%H%M%S}"
    ).exists()


def test_cli_reports_a_stopped_run_and_exits_nonzero(settings, populated, capsys):
    """cleanup-apply's CLI output must surface the run status, not just outcome counts."""
    repo, names = populated
    manifest, digest = approved(settings, repo)
    lock = str(settings.warehouse_dir.resolve() / "writer.lock")
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import sys, time\nfrom filelock import FileLock\n"
            "lock = FileLock(sys.argv[1]); lock.acquire(); print('held', flush=True); time.sleep(60)",
            lock,
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
        arguments = [
            "--data-dir",
            str(settings.data_dir),
            "cleanup-apply",
            "--manifest",
            str(manifest),
            "--confirm",
            digest,
            "--repo-root",
            str(repo),
            "--wait-minutes",
            "0",
        ]
        exit_code = cli.main(arguments)
    finally:
        holder.kill()
        holder.wait()
    payload = json.loads(capsys.readouterr().out)
    assert payload["run"] == "stopped"
    assert "writer lock" in payload["reason"]
    assert exit_code == 1
    assert (settings.warehouse_dir / "reports" / names["old_report"]).exists()


def test_the_lock_is_released_between_batches(settings, populated, monkeypatch):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    events: list[str] = []

    class RecordingLock:
        def __init__(self, path: str, timeout: float) -> None:
            assert timeout == 0

        def acquire(self) -> None:
            events.append("acquire")

        def release(self) -> None:
            events.append("release")

    monkeypatch.setattr(cleanup_apply, "FileLock", RecordingLock)
    outcomes = apply_manifest(
        settings, manifest, digest, repo_root=repo, now=NOW, batch_seconds=0, yield_seconds=0
    )
    warehouse = [o for o in outcomes if o.rule in WAREHOUSE_RULES]
    assert len(warehouse) == 4
    assert events == ["acquire", "release"] * len(warehouse)


WAITER = """
import sys, time
from pathlib import Path
from filelock import FileLock, Timeout
while not Path(sys.argv[2]).exists():
    time.sleep(0.01)
print("trying", flush=True)
lock = FileLock(sys.argv[1], timeout=10)  # Keep a reference: collection releases it.
try:
    lock.acquire()
except Timeout:
    print("timed out", flush=True)
else:
    print("acquired", flush=True)
    time.sleep(60)
"""


def test_a_waiting_build_takes_the_lock_between_batches(settings, populated, monkeypatch, tmp_path):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    go = tmp_path / "go"
    lock = str(settings.warehouse_dir.resolve() / "writer.lock")
    waiter = subprocess.Popen(
        [sys.executable, "-c", WAITER, lock, str(go)], stdout=subprocess.PIPE, text=True
    )
    real_apply_one = cleanup_apply._apply_one
    calls: list[str] = []

    def slow_and_signal_after_first(*args):
        outcome = real_apply_one(*args)
        if not calls:
            go.touch()  # The build starts waiting while cleanup still holds the lock.
            assert waiter.stdout is not None and waiter.stdout.readline().strip() == "trying"
        time.sleep(0.3)  # A slow deletion: the build can win only if cleanup yields.
        calls.append(outcome.path)
        return outcome

    monkeypatch.setattr(cleanup_apply, "_apply_one", slow_and_signal_after_first)
    try:
        outcomes = apply_manifest(
            settings,
            manifest,
            digest,
            repo_root=repo,
            now=NOW,
            batch_seconds=0,
            yield_seconds=0.5,
            lock_wait_seconds=0,
        )
        assert waiter.stdout is not None and waiter.stdout.readline().strip() == "acquired"
    finally:
        waiter.kill()
        waiter.wait()
    warehouse = [o for o in outcomes if o.rule in WAREHOUSE_RULES]
    assert len(warehouse) == 4 and warehouse[0].status == "deleted"
    assert all(o.status == "skipped" and "writer lock" in o.reason for o in warehouse[1:])
    assert len(calls) == 1


def test_an_apply_in_progress_is_not_repeated(settings, populated, monkeypatch):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    result = manifest.with_name("result.json")
    result.write_text('{"status": "in-progress"}', encoding="utf-8")
    with pytest.raises(ValueError, match="already applied"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    result.unlink()
    real_load = cleanup_apply._load

    def another_apply_claims_first(*args):
        loaded = real_load(*args)
        result.write_text('{"status": "in-progress"}', encoding="utf-8")
        return loaded

    monkeypatch.setattr(cleanup_apply, "_load", another_apply_claims_first)
    with pytest.raises(ValueError, match="already applied"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    assert (settings.warehouse_dir / "reports" / names["old_report"]).exists()
    assert json.loads(result.read_text(encoding="utf-8")) == {"status": "in-progress"}


def test_an_interrupted_apply_records_what_it_deleted(settings, populated, monkeypatch):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    result = manifest.with_name("result.json")
    temporary = f".{names['temp']}.canonical.tmp"
    real_delete = cleanup_apply._delete
    seen: list[str] = []

    def fail_on_the_second_target(path, *args):
        seen.append(json.loads(result.read_text(encoding="utf-8"))["status"])
        if Path(path).name == temporary:
            raise RuntimeError("simulated crash")
        return real_delete(path, *args)

    monkeypatch.setattr(cleanup_apply, "_delete", fail_on_the_second_target)
    with pytest.raises(RuntimeError, match="simulated crash"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    assert set(seen) == {"in-progress"}
    record = json.loads(result.read_text(encoding="utf-8"))
    assert record["status"] == "interrupted" and "simulated crash" in record["error"]
    assert [(o["rule"], o["status"]) for o in record["outcomes"]] == [("build-leftover", "deleted")]
    assert (settings.warehouse_dir / temporary).exists()
    with pytest.raises(ValueError, match="already applied"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)


def test_unreadable_protections_during_apply_stop_cleanup(settings, populated, monkeypatch):
    repo, names = populated
    manifest, digest = approved(settings, repo)

    def unreadable(settings):
        raise PermissionError(13, "Access is denied", "retention-holds.json")

    monkeypatch.setattr(cleanup_apply, "protected_versions", unreadable)
    outcomes = apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    assert all(o.status == "skipped" for o in outcomes)
    assert all("protections could not be read" in o.reason for o in outcomes)
    record = json.loads(manifest.with_name("result.json").read_text(encoding="utf-8"))
    assert record["status"] == "stopped" and "protections" in record["reason"]
    assert (settings.warehouse_dir / "reports" / names["old_report"]).exists()


def test_a_briefly_locked_result_file_is_retried(settings, populated, monkeypatch):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    monkeypatch.setattr(cleanup_apply, "SAVE_RETRY_SECONDS", 0)
    real_replace = os.replace
    refusals: list[str] = []

    def refuse_twice(source, target):
        # Only result.json: the build pause marker's writes also go through os.replace.
        if Path(target).name == "result.json" and len(refusals) < 2:
            refusals.append(str(target))
            raise PermissionError(13, "The process cannot access the file", str(target))
        return real_replace(source, target)

    monkeypatch.setattr(cleanup_apply.os, "replace", refuse_twice)
    apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    record = json.loads(manifest.with_name("result.json").read_text(encoding="utf-8"))
    assert len(refusals) == 2 and record["status"] == "complete"
    assert not list(manifest.parent.glob(".*.tmp"))


def test_an_unsaveable_result_falls_back_without_masking_the_error(
    settings, populated, monkeypatch
):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    monkeypatch.setattr(cleanup_apply, "SAVE_RETRY_SECONDS", 0)
    real_replace = os.replace

    def always_refuse(source, target):
        # Only result.json: the build pause marker's writes also go through os.replace.
        if Path(target).name == "result.json":
            raise PermissionError(13, "The process cannot access the file", str(target))
        return real_replace(source, target)

    monkeypatch.setattr(cleanup_apply.os, "replace", always_refuse)
    with pytest.raises(PermissionError, match="cannot access"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    fallbacks = list(manifest.parent.glob(".result.*.json"))
    assert len(fallbacks) == 1
    record = json.loads(fallbacks[0].read_text(encoding="utf-8"))
    assert record["status"] == "interrupted" and "PermissionError" in record["error"]
    assert record["outcomes"][0]["status"] == "deleted"


def test_apply_refuses_a_manifest_from_another_repository(settings, populated, tmp_path):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    with pytest.raises(ValueError, match="repository"):
        apply_manifest(settings, manifest, digest, repo_root=elsewhere, now=NOW)
    if os.name == "nt":  # The same checkout named in another case is the same root.
        upper = Path(str(repo).upper())
        apply_manifest(settings, manifest, digest, repo_root=upper, now=NOW)
        assert not (settings.warehouse_dir / "reports" / names["old_report"]).exists()


def test_nominations_must_be_directories(settings, populated):
    repo, _ = populated
    stray = repo / "data" / "stray.duckdb"
    stray.write_bytes(b"not a dataset")
    with pytest.raises(ValueError, match="not a directory"):
        preview(settings, repo_root=repo, nominated=[stray], now=NOW)
    scratch = repo / "data" / "test-warehouse-v2"
    manifest, _ = approved(settings, repo, nominated=[scratch])

    def nominate_the_file(document: dict) -> None:
        target = next(t for t in document["targets"] if t["rule"] == "nominated")
        target["members"] = [{"path": str(stray), "fingerprint": fingerprint(stray).to_json()}]

    digest = tamper(manifest, nominate_the_file)
    outcomes = apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    nominated = next(o for o in outcomes if o.rule == "nominated")
    assert nominated.status == "skipped" and "not a directory" in nominated.reason
    assert stray.exists()


def test_a_file_windows_refuses_to_delete_is_recorded_in_use(settings, populated, monkeypatch):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    leftover = settings.warehouse_dir / "builds" / f"{names['leftover']}.duckdb"
    real_unlink = os.unlink

    def refuse(path, *args, **kwargs):
        if Path(path) == leftover:
            raise PermissionError(13, "The process cannot access the file", str(path))
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(cleanup_apply.os, "unlink", refuse)
    outcomes = {
        Path(o.path).name: o
        for o in apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    }
    outcome = outcomes[leftover.name]
    assert outcome.status == "failed" and outcome.reason.startswith("in use")
    assert leftover.exists()


def test_a_file_added_after_verification_is_left_alone(settings, populated, monkeypatch):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    target = settings.warehouse_dir / "reports" / names["old_report"]
    late = target / "target" / "late.json"
    real_fingerprint_entries = cleanup_apply.fingerprint_entries

    def a_write_lands_after_verification(path):
        verified = real_fingerprint_entries(path)
        if Path(path) == target.resolve():
            late.write_text("written after verification", encoding="utf-8")
        return verified

    monkeypatch.setattr(cleanup_apply, "fingerprint_entries", a_write_lands_after_verification)
    outcomes = {
        Path(o.path).name: o
        for o in apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    }
    assert outcomes[names["old_report"]].status == "partial"
    assert late.exists()
    assert not (target / "build.log").exists()


def test_a_group_that_fails_after_its_first_file_is_partial(settings, populated, monkeypatch):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    wal = settings.warehouse_dir / "builds" / f"{names['leftover']}.duckdb.wal"
    real_unlink = os.unlink

    def refuse_wal(path, *args, **kwargs):
        if Path(path) == wal.resolve():
            raise PermissionError(13, "The process cannot access the file", str(path))
        return real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(cleanup_apply.os, "unlink", refuse_wal)
    outcomes = {
        Path(o.path).name: o
        for o in apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    }
    outcome = outcomes[f"{names['leftover']}.duckdb"]
    assert outcome.status == "partial" and "in use" in outcome.reason
    assert wal.exists() and not wal.with_suffix("").exists()


def test_apply_refuses_naive_or_future_manifest_times(settings, populated):
    repo, _ = populated
    manifest, _ = approved(settings, repo)
    naive = tamper(manifest, lambda d: d.update(created_at=NOW.replace(tzinfo=None).isoformat()))
    with pytest.raises(ValueError, match="time zone"):
        apply_manifest(settings, manifest, naive, repo_root=repo, now=NOW)
    future = tamper(manifest, lambda d: d.update(created_at=(NOW + timedelta(hours=1)).isoformat()))
    with pytest.raises(ValueError, match="future"):
        apply_manifest(settings, manifest, future, repo_root=repo, now=NOW)


def test_previews_in_the_same_second_get_their_own_directories(settings, populated):
    repo, _ = populated
    first = preview(settings, repo_root=repo, now=NOW)
    second = preview(settings, repo_root=repo, now=NOW)
    assert first.directory != second.directory
    for result in (first, second):
        assert re.fullmatch(rf"{NOW:%Y%m%dT%H%M%S}Z-[0-9a-f]{{6}}", result.directory.name)


def test_cleanup_apply_exits_nonzero_after_a_partial_deletion(settings, monkeypatch, capsys):
    partial = cleanup_apply.Outcome("report", "x", "partial", "stopped partway", 5)
    applied = cleanup_apply.Applied([partial], "complete")
    monkeypatch.setattr(cleanup_apply, "apply_manifest", lambda *args, **kwargs: applied)
    arguments = ["--data-dir", str(settings.data_dir), "cleanup-apply", "--manifest", "m.json"]
    assert cli.main([*arguments, "--confirm", "0" * 64]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["partial"] == 1
    assert payload["run"] == "complete"
    assert "reason" not in payload


def test_cleanup_commands_hold_preview_and_apply(settings, populated, capsys, caplog, monkeypatch):
    repo, names = populated
    monkeypatch.chdir(repo)
    data = str(settings.data_dir)
    assert (
        cli.main(["--data-dir", data, "cleanup-hold", names["old_report"], "--reason", "exercise"])
        == 0
    )
    assert cli.main(["--data-dir", data, "cleanup-preview", "--repo-root", str(repo)]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["targets"] == 4
    assert Path(summary["manifest"]).name == MANIFEST
    arguments = ["--data-dir", data, "cleanup-apply", "--manifest", summary["manifest"]]
    arguments += ["--confirm", summary["digest"]]
    assert cli.main([*arguments, "--repo-root", str(repo / "src")]) == 1
    assert "repository" in caplog.text
    assert cli.main(arguments) == 0
    applied = json.loads(capsys.readouterr().out)
    assert (applied["deleted"], applied["failed"]) == (4, 0)
    assert applied["run"] == "complete"
    assert "reason" not in applied
    assert (settings.warehouse_dir / "reports" / names["old_report"]).exists()
    assert cli.main(["--data-dir", data, "cleanup-hold", "latest", "--reason", "x"]) == 1


HOLDER = (
    "import sys, time\nfrom filelock import FileLock\n"
    "lock = FileLock(sys.argv[1]); lock.acquire(); print('held', flush=True); "
    "time.sleep(float(sys.argv[2]))"
)


@contextmanager
def writer_lock_held(settings: Settings, seconds: float) -> Iterator[None]:
    """Hold writer.lock from a child process for ``seconds``, as a running build would."""
    lock = settings.warehouse_dir.resolve() / "writer.lock"
    with subprocess.Popen(
        [sys.executable, "-c", HOLDER, str(lock), str(seconds)], stdout=subprocess.PIPE, text=True
    ) as holder:
        try:
            assert holder.stdout is not None and holder.stdout.readline().strip() == "held"
            yield
        finally:
            holder.kill()


def pause_marker(settings: Settings) -> Path:
    return settings.state_dir / "build-pause.json"


def result_of(manifest: Path) -> dict:
    return json.loads(manifest.with_name("result.json").read_text(encoding="utf-8"))


def test_apply_pauses_automatic_builds_only_for_warehouse_targets(settings, populated, monkeypatch):
    repo, _ = populated
    manifest, digest = approved(settings, repo, nominated=[repo / "data" / "test-warehouse-v2"])
    real_apply_one = cleanup_apply._apply_one
    seen: list[tuple] = []

    def observe_the_pause(target, *args):
        seen.append((target["rule"], read_pause(settings)))
        return real_apply_one(target, *args)

    monkeypatch.setattr(cleanup_apply, "_apply_one", observe_the_pause)
    apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    during = [pause for rule, pause in seen if rule in WAREHOUSE_RULES]
    assert len(during) == 4
    for pause in during:
        assert pause is not None and pause.created_by.startswith("cleanup-apply")
        assert digest[:12] in pause.reason
    assert len({pause.id for pause in during}) == 1
    assert {rule: pause for rule, pause in seen if rule not in WAREHOUSE_RULES} == {
        "log-copy": None,
        "nominated": None,
    }
    assert read_pause(settings) is None
    assert not pause_marker(settings).exists()
    assert result_of(manifest)["build_pause"] == "held"


def test_apply_waits_for_a_running_build_then_finishes(settings, populated, caplog):
    caplog.set_level(logging.INFO)
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    with writer_lock_held(settings, 1.5):
        outcomes = apply_manifest(
            settings, manifest, digest, repo_root=repo, now=NOW, lock_wait_seconds=30
        )
    assert outcomes.status == "complete"
    assert {outcome.status for outcome in outcomes} == {"deleted"}
    assert outcomes.lock_wait_seconds >= 0.5
    assert result_of(manifest)["lock_wait_seconds"] >= 0.5
    assert "Waiting up to" in caplog.text


def test_apply_stops_when_a_build_outlasts_the_wait(settings, populated):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    with writer_lock_held(settings, 60):
        outcomes = apply_manifest(
            settings, manifest, digest, repo_root=repo, now=NOW, lock_wait_seconds=0.5
        )
    assert outcomes.status == "stopped"
    warehouse = [o for o in outcomes if o.rule in WAREHOUSE_RULES]
    assert len(warehouse) == 4
    for outcome in warehouse:
        assert outcome.status == "skipped"
        assert "writer lock" in outcome.reason and "after waiting" in outcome.reason
    assert result_of(manifest)["status"] == "stopped"
    # A wait that runs out is still recorded: it is why the run stopped.
    assert outcomes.lock_wait_seconds >= 0.5
    assert result_of(manifest)["lock_wait_seconds"] >= 0.5
    assert (settings.warehouse_dir / "reports" / names["old_report"]).exists()
    assert not pause_marker(settings).exists()


def test_an_existing_pause_is_used_and_left_alone(settings, populated):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    owner, _ = set_pause(settings, minutes=60, reason="owner restart", created_by="pause-builds")
    apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    after = read_pause(settings)
    assert after is not None
    assert (after.id, after.expires_at) == (owner.id, owner.expires_at)
    assert result_of(manifest)["build_pause"].startswith("already paused")


def test_cleanup_takes_its_own_pause_when_a_borrowed_one_runs_out(
    settings, populated, monkeypatch, caplog
):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    # The leftover lease of a cleanup that was killed, a second from running out.
    leftover, _ = set_pause(
        settings,
        minutes=1,
        reason="cleanup-apply of manifest 0123456789ab",
        created_by="cleanup-apply pid 7",
        now=datetime.now(UTC) - timedelta(seconds=59),
    )
    real_apply_one = cleanup_apply._apply_one
    seen: list = []

    def outlast_it_on_the_first_target(target, *args):
        if not seen:
            time.sleep(max(0.0, (leftover.expires_at - datetime.now(UTC)).total_seconds()) + 0.1)
        seen.append((target["rule"], read_pause(settings)))
        return real_apply_one(target, *args)

    monkeypatch.setattr(cleanup_apply, "_apply_one", outlast_it_on_the_first_target)
    outcomes = apply_manifest(
        settings, manifest, digest, repo_root=repo, now=NOW, batch_seconds=0, yield_seconds=0
    )
    assert outcomes.status == "complete"
    later = [pause for rule, pause in seen[1:] if rule in WAREHOUSE_RULES]
    assert len(later) == 3
    for pause in later:
        assert pause is not None and pause.id != leftover.id
        assert pause.created_by == f"cleanup-apply pid {os.getpid()}"
    recorded = result_of(manifest)["build_pause"]
    assert recorded.startswith("already paused") and recorded.endswith("when it ended: held")
    assert "cleanup now pauses automatic builds itself" in caplog.text
    assert not pause_marker(settings).exists()  # Its own pause is removed when it is done.


def test_a_borrowed_pause_that_is_removed_stays_removed(settings, populated, monkeypatch, caplog):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    set_pause(settings, minutes=60, reason="owner restart", created_by="pause-builds")
    real_apply_one = cleanup_apply._apply_one
    seen: list = []

    def resume_on_the_first_call(target, *args):
        if not seen:
            clear_pause(settings)  # As `ridequeues resume-builds` does.
        seen.append(read_pause(settings))
        return real_apply_one(target, *args)

    monkeypatch.setattr(cleanup_apply, "_apply_one", resume_on_the_first_call)
    outcomes = apply_manifest(
        settings, manifest, digest, repo_root=repo, now=NOW, batch_seconds=0, yield_seconds=0
    )
    assert outcomes.status == "complete"
    assert seen and all(pause is None for pause in seen)
    assert not pause_marker(settings).exists()


def test_the_cleanup_pause_is_renewed_after_every_batch(settings, populated, monkeypatch):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    real_renew_pause = cleanup_apply.renew_pause
    renewed: list = []

    def counting_renew_pause(*args, **kwargs):
        renewed.append(real_renew_pause(*args, **kwargs))
        return renewed[-1]

    monkeypatch.setattr(cleanup_apply, "renew_pause", counting_renew_pause)
    apply_manifest(
        settings, manifest, digest, repo_root=repo, now=NOW, batch_seconds=0, yield_seconds=0
    )
    assert len(renewed) >= 4  # One batch per warehouse target.
    assert all(pause is not None for pause in renewed)


def test_the_cleanup_pause_is_renewed_while_it_waits_for_a_build(
    settings, populated, monkeypatch, caplog
):
    caplog.set_level(logging.INFO)
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    real_renew_pause = cleanup_apply.renew_pause
    real_apply_one = cleanup_apply._apply_one
    renewed: list = []
    before_first_target: list[int] = []

    def counting_renew_pause(*args, **kwargs):
        renewed.append(real_renew_pause(*args, **kwargs))
        return renewed[-1]

    def note_renewals(*args):
        if not before_first_target:
            before_first_target.append(len(renewed))
        return real_apply_one(*args)

    monkeypatch.setattr(cleanup_apply, "renew_pause", counting_renew_pause)
    monkeypatch.setattr(cleanup_apply, "_apply_one", note_renewals)
    monkeypatch.setattr(cleanup_apply, "WAIT_REPORT_SECONDS", 0.2)
    with writer_lock_held(settings, 1.5):
        outcomes = apply_manifest(
            settings, manifest, digest, repo_root=repo, now=NOW, lock_wait_seconds=30
        )
    assert outcomes.status == "complete"
    # No batch had run yet, so these renewals came from the wait's progress reports.
    assert before_first_target[0] >= 2
    assert all(pause is not None for pause in renewed)
    assert "Still waiting for the running build" in caplog.text


def test_cleanup_carries_on_when_it_cannot_pause_builds(settings, populated, monkeypatch, caplog):
    repo, _ = populated
    manifest, digest = approved(settings, repo)

    def unwritable(*args, **kwargs):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(cleanup_apply, "set_pause", unwritable)
    outcomes = apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    assert outcomes.status == "complete"
    assert {outcome.status for outcome in outcomes} == {"deleted"}
    assert result_of(manifest)["build_pause"].startswith("not paused")
    assert "Could not pause automatic builds" in caplog.text
    assert not pause_marker(settings).exists()


def test_a_failing_apply_still_clears_its_pause(settings, populated, monkeypatch):
    repo, names = populated
    manifest, digest = approved(settings, repo)
    temporary = f".{names['temp']}.canonical.tmp"
    real_delete = cleanup_apply._delete
    paused: list[bool] = []

    def fail_on_the_second_target(path, *args):
        paused.append(read_pause(settings) is not None)
        if Path(path).name == temporary:
            raise RuntimeError("simulated crash")
        return real_delete(path, *args)

    monkeypatch.setattr(cleanup_apply, "_delete", fail_on_the_second_target)
    with pytest.raises(RuntimeError, match="simulated crash"):
        apply_manifest(settings, manifest, digest, repo_root=repo, now=NOW)
    assert paused and all(paused)
    assert read_pause(settings) is None


def test_builds_resumed_during_cleanup_stay_resumed(settings, populated, monkeypatch, caplog):
    repo, _ = populated
    manifest, digest = approved(settings, repo)
    real_apply_one = cleanup_apply._apply_one
    resumed: list = []

    def resume_on_the_first_call(*args):
        if not resumed:
            resumed.append(clear_pause(settings))  # As `ridequeues resume-builds` does.
        return real_apply_one(*args)

    monkeypatch.setattr(cleanup_apply, "_apply_one", resume_on_the_first_call)
    outcomes = apply_manifest(
        settings, manifest, digest, repo_root=repo, now=NOW, batch_seconds=0, yield_seconds=0
    )
    assert outcomes.status == "complete"
    assert resumed[0] is not None and resumed[0].created_by.startswith("cleanup-apply")
    assert not pause_marker(settings).exists()
    warnings = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and "replaced or removed" in record.getMessage()
    ]
    assert len(warnings) == 1  # Logged once; cleanup then stops renewing.


def test_cleanup_apply_passes_its_wait_limit(settings, monkeypatch, capsys):
    received: list[dict] = []

    def fake_apply_manifest(*args, **kwargs):
        received.append(kwargs)
        return cleanup_apply.Applied([], "complete")

    monkeypatch.setattr(cleanup_apply, "apply_manifest", fake_apply_manifest)
    arguments = ["--data-dir", str(settings.data_dir), "cleanup-apply", "--manifest", "m.json"]
    arguments += ["--confirm", "0" * 64]
    assert cli.main([*arguments, "--wait-minutes", "5"]) == 0
    assert received[-1]["lock_wait_seconds"] == 300
    assert "lock_wait_seconds" in json.loads(capsys.readouterr().out)
    assert cli.main(arguments) == 0
    assert received[-1]["lock_wait_seconds"] == cleanup_apply.LOCK_WAIT_SECONDS
    for refused in ("-1", "inf", "nan"):
        assert cli.main([*arguments, "--wait-minutes", refused]) == 1
    assert len(received) == 2
