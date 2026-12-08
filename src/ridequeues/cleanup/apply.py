"""Delete an approved preview's targets after revalidating each one.

While it deletes warehouse files, cleanup also pauses automatic builds (see
``ridequeues.build_pause``), so the model worker starts no new build between its batches,
and it waits a bounded time for a build that is already running instead of stopping.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import stat
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

from filelock import BaseFileLock, FileLock, Timeout

from ridequeues.build_pause import (
    BuildPause,
    clear_pause,
    read_pause,
    renew_pause,
    set_pause,
    wait_for_lock,
)
from ridequeues.cleanup.fingerprint import (
    Entries,
    Fingerprint,
    UnsafeEntry,
    contained,
    fingerprint_entries,
)
from ridequeues.cleanup.protections import ProtectionUnknown, active_build, protected_versions
from ridequeues.cleanup.rules import WAREHOUSE_RULES, same_path, target_problem
from ridequeues.config import Settings

# Imported up front, not when a build turns out to be running: the import takes most of a
# second, which would otherwise pass between finding the lock busy and starting to wait.
from ridequeues.warehouse import read_build_status

LOGGER = logging.getLogger(__name__)
MAX_MANIFEST_AGE = timedelta(hours=24)
# A build waits only 30 seconds for writer.lock, so cleanup holds it briefly.
BATCH_SECONDS = 5.0
# A waiting build polls writer.lock every 50 ms. Re-acquiring straight after a release
# would win that race every time and starve the build past its 30 second limit, so
# cleanup pauses between batches; if a build takes the lock meanwhile, cleanup waits for it
# for up to LOCK_WAIT_SECONDS.
LOCK_YIELD_SECONDS = 1.0
# How long cleanup waits for a build that holds writer.lock before it stops, with nothing
# lost. One running build finishes inside it: back-to-back cycles of two builds took 60 to
# 90 minutes, and cleanup's build pause keeps a second one from starting.
LOCK_WAIT_SECONDS = 90 * 60
# Cleanup's own build pause is a lease, renewed after every batch and every minute of
# waiting, so a crashed or killed cleanup delays automatic builds by at most this long.
PAUSE_LEASE_MINUTES = 15
# While waiting for a running build, log progress and renew the lease this often.
WAIT_REPORT_SECONDS = 60.0
RESULT = "result.json"
# result.json may be open briefly in an editor or a scanner; os.replace then fails on
# Windows, so saving retries a few times before giving up.
SAVE_ATTEMPTS = 5
SAVE_RETRY_SECONDS = 0.2
ALREADY_APPLIED = "This manifest was already applied or is being applied; run cleanup-preview again"
BUILD_RULES = frozenset({"build-leftover", "interrupted-temp"})
FINGERPRINT_FIELDS = frozenset(field.name for field in fields(Fingerprint))

Shape = Callable[[dict[str, Any]], str | None]


@dataclass(frozen=True)
class Outcome:
    rule: str
    path: str
    status: str
    reason: str
    size: int


class Applied(list["Outcome"]):
    """Every target's outcome, plus how the run itself finished.

    A plain list so existing callers that iterate or index the outcomes keep working;
    ``status``/``reason`` carry the run-level record that ``result.json`` also holds, and
    ``lock_wait_seconds`` how long cleanup waited for running builds.
    """

    def __init__(
        self,
        outcomes: list[Outcome],
        status: str,
        reason: str | None = None,
        lock_wait_seconds: float = 0.0,
    ) -> None:
        super().__init__(outcomes)
        self.status = status
        self.reason = reason
        self.lock_wait_seconds = lock_wait_seconds


class _Record:
    """result.json: claimed before the first deletion and rewritten as cleanup progresses.

    Claiming with exclusive creation means a manifest is applied at most once, even when
    two applies start together, and an error or Ctrl-C still leaves every deletion recorded.
    """

    def __init__(self, path: Path, digest: str, applied_at: datetime) -> None:
        self.path = path
        self.digest = digest
        self.applied_at = applied_at
        self.outcomes: list[Outcome] = []
        # How long cleanup waited for running builds, and how it paused automatic builds.
        self.lock_wait_seconds = 0.0
        self.build_pause: str | None = None

    def _body(self, status: str, details: dict[str, str]) -> str:
        body: dict[str, Any] = {
            "digest": self.digest,
            "applied_at": self.applied_at.isoformat(),
            "status": status,
            **details,
            "lock_wait_seconds": round(self.lock_wait_seconds, 1),
            "build_pause": self.build_pause,
            "outcomes": [asdict(outcome) for outcome in self.outcomes],
        }
        return json.dumps(body, indent=2) + "\n"

    def claim(self) -> None:
        try:
            with self.path.open("x", encoding="utf-8") as stream:
                stream.write(self._body("in-progress", {}))
        except FileExistsError as error:
            raise ValueError(ALREADY_APPLIED) from error

    def save(self, status: str = "in-progress", **details: str) -> None:
        """Replace result.json atomically, retrying briefly while Windows holds it open."""
        temporary = self.path.with_name(f".{uuid.uuid4().hex}.result.tmp")
        temporary.write_text(self._body(status, details), encoding="utf-8")
        for attempt in range(1, SAVE_ATTEMPTS + 1):
            try:
                os.replace(temporary, self.path)
                return
            except PermissionError:
                if attempt == SAVE_ATTEMPTS:
                    temporary.unlink(missing_ok=True)
                    raise
                time.sleep(SAVE_RETRY_SECONDS)

    def finish(self, status: str, **details: str) -> Path | None:
        """Save a final status, writing a fallback file beside result.json if it stays locked.

        Returns the fallback path when one was needed, or None when result.json holds the
        record. Never raises, so a save failure cannot mask the error that ended cleanup.
        """
        try:
            self.save(status, **details)
            return None
        except OSError:
            pass
        fallback = self.path.with_name(f".result.{uuid.uuid4().hex}.json")
        try:
            with fallback.open("x", encoding="utf-8") as stream:
                stream.write(self._body(status, details))
        except OSError:
            return self.path.with_name("(no record could be written)")
        return fallback


def _load(
    settings: Settings, manifest: Path, confirm: str, now: datetime
) -> tuple[dict[str, Any], str]:
    body = manifest.read_bytes()
    digest = hashlib.sha256(body).hexdigest()
    if confirm != digest:
        raise ValueError("The confirmation digest does not match this manifest; review it again")
    if manifest.with_name(RESULT).exists():
        raise ValueError(ALREADY_APPLIED)
    document: dict[str, Any] = json.loads(body)
    if document.get("manifest_version") != 1:
        raise ValueError("Unsupported cleanup manifest version")
    try:
        created = datetime.fromisoformat(document["created_at"])
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError("The manifest has no valid created_at time") from error
    if created.utcoffset() is None:
        raise ValueError("The manifest's created_at has no time zone; run cleanup-preview again")
    if created > now:
        raise ValueError("The manifest's created_at is in the future; run cleanup-preview again")
    if now - created > MAX_MANIFEST_AGE:
        raise ValueError("The manifest is older than 24 hours; run cleanup-preview again")
    if document["data_dir"] != str(settings.data_dir.resolve()):
        raise ValueError("The manifest belongs to a different data directory")
    if not isinstance(document.get("repo_root"), str) or not isinstance(
        document.get("targets"), list
    ):
        raise ValueError("The manifest is malformed: repo_root or targets is missing")
    for index, target in enumerate(document["targets"]):
        if not _well_formed(target):
            raise ValueError(f"The manifest has a malformed target at position {index}")
    return document, digest


def _well_formed(target: Any) -> bool:
    """Whether a target has every field apply reads, with the expected types."""
    if not isinstance(target, dict):
        return False
    members = target.get("members")
    return (
        isinstance(target.get("rule"), str)
        and isinstance(target.get("root"), str)
        and "version" in target
        and (target["version"] is None or isinstance(target["version"], str))
        and isinstance(members, list)
        and bool(members)
        and all(
            isinstance(member, dict)
            and isinstance(member.get("path"), str)
            and isinstance(member.get("fingerprint"), dict)
            and set(member["fingerprint"]) == FINGERPRINT_FIELDS
            and isinstance(member["fingerprint"]["size"], int)
            for member in members
        )
    )


def apply_manifest(
    settings: Settings,
    manifest: Path,
    confirm: str,
    *,
    repo_root: Path,
    now: datetime | None = None,
    batch_seconds: float = BATCH_SECONDS,
    yield_seconds: float = LOCK_YIELD_SECONDS,
    lock_wait_seconds: float = LOCK_WAIT_SECONDS,
) -> Applied:
    """Revalidate and delete approved targets; record every outcome beside the manifest.

    While it deletes warehouse targets, cleanup pauses automatic builds (unless a pause is
    already active) and waits up to ``lock_wait_seconds`` for a build that is already
    running. With 0 it stops as soon as it finds a build running, as it did before.
    """
    now = now or datetime.now(UTC)
    document, digest = _load(settings, manifest, confirm, now)
    if not same_path(Path(document["repo_root"]), repo_root.resolve()):
        raise ValueError(
            f"The manifest belongs to the repository at {document['repo_root']}, "
            f"not {repo_root.resolve()}; pass that --repo-root"
        )
    shape: Shape = partial(
        target_problem,
        warehouse_dir=settings.warehouse_dir.resolve(),
        repo_root=Path(document["repo_root"]),
        data_dir=settings.data_dir.resolve(),
    )
    warehouse = [t for t in document["targets"] if t["rule"] in WAREHOUSE_RULES]
    others = [t for t in document["targets"] if t["rule"] not in WAREHOUSE_RULES]
    record = _Record(manifest.with_name(RESULT), digest, now)
    record.claim()
    try:
        with _paused_builds(settings, digest, record, needed=bool(warehouse)) as lease:
            stopped = _apply_warehouse(
                settings,
                warehouse,
                record,
                shape,
                batch_seconds,
                yield_seconds,
                lock_wait_seconds,
                lease,
            )
        # The pause is cleared by now: log copies and scratch datasets do not need it.
        for target in others:
            if stopped is not None:
                record.outcomes.append(_outcome(target, "skipped", stopped))
            else:
                record.outcomes.append(_apply_one(target, shape, {}, None))
            record.save()
    except BaseException as error:
        record.finish("interrupted", error=f"{type(error).__name__}: {error}")
        raise
    if stopped is None:
        fallback = record.finish("complete")
    else:
        fallback = record.finish("stopped", reason=stopped)
    if fallback is not None:
        raise RuntimeError(
            f"Cleanup finished but {record.path} could not be updated; see {fallback}"
        )
    return Applied(
        record.outcomes,
        "complete" if stopped is None else "stopped",
        stopped,
        record.lock_wait_seconds,
    )


class _Lease:
    """Cleanup's own build pause: renewed while cleanup works and removed when it is done.

    A lease is a lock that ends by itself unless its owner keeps renewing it, so a cleanup
    that crashes or is killed delays automatic builds by ``PAUSE_LEASE_MINUTES`` at most.
    """

    def __init__(self, settings: Settings, pause: BuildPause) -> None:
        self.settings = settings
        self.pause = pause
        self.lost = False

    def renew(self) -> None:
        """Extend the pause, unless somebody replaced or removed it; theirs is left alone."""
        if self.lost:
            return
        try:
            renewed = renew_pause(self.settings, self.pause, minutes=PAUSE_LEASE_MINUTES)
        except (OSError, Timeout) as error:
            LOGGER.warning("Could not renew the cleanup build pause (%s); will try again", error)
            return
        if renewed is None:
            self.lost = True
            LOGGER.warning(
                "The cleanup build pause was replaced or removed; "
                "cleanup continues without renewing it"
            )
            return
        self.pause = renewed

    def release(self) -> None:
        """Remove the pause if the marker still holds it. Never raises: it expires anyway."""
        try:
            removed = clear_pause(self.settings, pause_id=self.pause.id)
        except Exception as error:  # Never mask the error that ended cleanup.
            LOGGER.warning(
                "Could not remove the cleanup build pause (%s); it ends by itself at %s UTC",
                error,
                f"{self.pause.expires_at:%Y-%m-%d %H:%M}",
            )
            return
        if removed is not None:
            LOGGER.info("Cleanup removed its build pause; automatic builds may start again")


class _Borrowed:
    """A pause somebody else set, which cleanup uses as it is: never renewed or removed.

    If it runs out while cleanup still works (the leftover lease of a cleanup that was
    killed, or a manual pause that was too short), cleanup takes its own lease, so automatic
    builds stay paused until it is done. If it is removed before it would have ended
    (``resume-builds``), builds stay resumed, as when cleanup's own pause is removed.
    """

    def __init__(self, settings: Settings, digest: str, record: _Record, pause: BuildPause) -> None:
        self.settings = settings
        self.digest = digest
        self.record = record
        self.pause = pause
        self.lease: _Lease | None = None
        self.ended = False

    def renew(self) -> None:
        """Check that the borrowed pause still holds; take cleanup's own once it runs out."""
        if self.lease is not None:
            self.lease.renew()
            return
        if self.ended:
            return
        current = read_pause(self.settings)
        if current is not None:
            self.pause = current  # Still paused, perhaps by a newer pause: use that one.
            return
        self.ended = True
        if datetime.now(UTC) < self.pause.expires_at:
            LOGGER.warning(
                "The build pause cleanup was using was removed before it ended; "
                "cleanup continues without one"
            )
            return
        LOGGER.warning(
            "The build pause cleanup was using ended at %s UTC; "
            "cleanup now pauses automatic builds itself",
            f"{self.pause.expires_at:%Y-%m-%d %H:%M}",
        )
        borrowed = self.record.build_pause
        self.lease = _take_lease(self.settings, self.digest, self.record)
        self.record.build_pause = f"{borrowed}; when it ended: {self.record.build_pause}"

    def release(self) -> None:
        """Remove cleanup's own pause, if it took one. Never raises."""
        if self.lease is not None:
            self.lease.release()


@contextlib.contextmanager
def _paused_builds(
    settings: Settings, digest: str, record: _Record, *, needed: bool
) -> Iterator[_Lease | _Borrowed | None]:
    """Pause automatic builds while cleanup deletes warehouse files.

    Yields cleanup's lease; a pause somebody else set, which cleanup uses (see _Borrowed);
    or None when there are no warehouse targets or the marker could not be written. The
    pause only helps cleanup finish; writer.lock is what keeps files safe, so cleanup
    carries on without one.
    """
    if not needed:
        record.build_pause = "not needed"
        yield None
        return
    existing = read_pause(settings)
    pausing: _Lease | _Borrowed | None
    if existing is not None:
        record.build_pause = f"already paused: {existing.describe()}"
        LOGGER.info("Automatic builds are already %s; cleanup uses that pause", existing.describe())
        pausing = _Borrowed(settings, digest, record, existing)
    else:
        pausing = _take_lease(settings, digest, record)
    try:
        yield pausing
    finally:
        if pausing is not None:
            pausing.release()


def _take_lease(settings: Settings, digest: str, record: _Record) -> _Lease | None:
    """Pause automatic builds with cleanup's own lease; None when the marker can't be written."""
    try:
        pause, replaced = set_pause(
            settings,
            minutes=PAUSE_LEASE_MINUTES,
            reason=f"cleanup-apply of manifest {digest[:12]}",
            created_by=f"cleanup-apply pid {os.getpid()}",
        )
    except (OSError, Timeout) as error:
        LOGGER.warning("Could not pause automatic builds (%s); cleanup continues", error)
        record.build_pause = f"not paused: {error}"
        return None
    if replaced is not None:  # Set in the moment between read_pause and set_pause.
        LOGGER.warning(
            "Cleanup replaced a build pause set a moment earlier (%s); "
            "run pause-builds again after cleanup if it is still needed",
            replaced.describe(),
        )
    record.build_pause = "held"
    LOGGER.info("Automatic builds are %s", pause.describe())
    return _Lease(settings, pause)


def _apply_warehouse(
    settings: Settings,
    targets: list[dict[str, Any]],
    record: _Record,
    shape: Shape,
    batch_seconds: float,
    yield_seconds: float,
    lock_wait_seconds: float,
    lease: _Lease | _Borrowed | None,
) -> str | None:
    """Process warehouse targets in short locked batches; return why cleanup stopped."""
    outcomes = record.outcomes
    lock = FileLock(str(settings.warehouse_dir.resolve() / "writer.lock"), timeout=0)
    index = 0
    while index < len(targets):
        if index:
            time.sleep(yield_seconds)  # Let a waiting build take the lock first.
        try:
            lock.acquire()
        except Timeout:
            reason = _wait_for_build(settings, lock, record, lock_wait_seconds, lease)
            if reason is not None:
                outcomes.extend(_outcome(target, "skipped", reason) for target in targets[index:])
                return reason
        try:
            try:
                protected, unknown = _protections(settings)
            except (OSError, ValueError) as error:
                reason = f"protections could not be read; cleanup stopped: {error}"
                outcomes.extend(_outcome(target, "skipped", reason) for target in targets[index:])
                return reason
            started = time.monotonic()
            while index < len(targets):
                outcomes.append(_apply_one(targets[index], shape, protected, unknown))
                index += 1
                if time.monotonic() - started >= batch_seconds:
                    break
        finally:
            lock.release()
        if lease is not None:
            lease.renew()
        record.save()
    return None


def _wait_for_build(
    settings: Settings,
    lock: BaseFileLock,
    record: _Record,
    limit_seconds: float,
    lease: _Lease | _Borrowed | None,
) -> str | None:
    """Wait for the running build to release writer.lock; None once cleanup holds the lock.

    Otherwise return why cleanup stops: at once when ``limit_seconds`` is 0 or less, as
    before waiting existed, or when the build still holds the lock after the limit.
    """
    if limit_seconds <= 0:
        return "a build holds the writer lock; cleanup stopped"
    running = read_build_status(settings)
    deadline = datetime.now(UTC) + timedelta(seconds=limit_seconds)
    LOGGER.info(
        "A build is running (%s). %sWaiting up to %g minutes (until %s UTC) for it to finish; "
        "Ctrl-C stops cleanup safely and nothing is deleted while waiting.",
        f"version {running.get('version', 'unknown')}, stage {running.get('stage', 'unknown')}"
        f", started {running.get('started_at', 'unknown')}",
        "Automatic builds are paused, so no new one will start. " if lease is not None else "",
        limit_seconds / 60,
        f"{deadline:%Y-%m-%d %H:%M}",
    )

    def tick(waited: float) -> None:
        if lease is not None:
            lease.renew()
        LOGGER.info(
            "Still waiting for the running build: %d of %g minutes",
            waited // 60,
            limit_seconds / 60,
        )

    began = time.monotonic()
    waited = wait_for_lock(
        lock, limit_seconds=limit_seconds, report=tick, report_every=WAIT_REPORT_SECONDS
    )
    # Recorded either way: a wait that ran out is why cleanup stopped.
    record.lock_wait_seconds += time.monotonic() - began
    if waited is None:
        LOGGER.warning(
            "The build still held the writer lock after %g minutes; cleanup stopped and "
            "skipped the remaining targets (run cleanup-preview again to retry)",
            limit_seconds / 60,
        )
        return (
            f"a build still held the writer lock after waiting {limit_seconds / 60:g} minutes;"
            " cleanup stopped"
        )
    LOGGER.info("The build finished after %.0f seconds; cleanup continues", waited)
    return None


def _protections(settings: Settings) -> tuple[dict[str, str], str | None]:
    protected = protected_versions(settings)
    try:
        active = active_build(settings)
    except ProtectionUnknown as error:
        return protected, str(error)
    if active:
        protected[active] = "active build"
    return protected, None


def _outcome(target: dict[str, Any], status: str, reason: str) -> Outcome:
    size = sum(member["fingerprint"]["size"] for member in target["members"])
    return Outcome(target["rule"], target["members"][0]["path"], status, reason, size)


def _apply_one(
    target: dict[str, Any], shape: Shape, protected: dict[str, str], unknown: str | None
) -> Outcome:
    problem = shape(target)
    if problem is not None:
        return _outcome(target, "skipped", f"does not match its rule: {problem}")
    if target["rule"] in BUILD_RULES and unknown is not None:
        return _outcome(target, "skipped", f"activity unknown: {unknown}")
    version = target.get("version")
    if version is not None and version in protected:
        return _outcome(target, "skipped", f"protected: {protected[version]}")
    root = Path(target["root"])
    recorded = [
        (Path(member["path"]), Fingerprint.from_json(member["fingerprint"]))
        for member in target["members"]
    ]
    verified: list[tuple[Path, Fingerprint, Entries]] = []
    for path, expected in recorded:
        try:
            if not contained(path, root):
                return _outcome(target, "skipped", "outside its expected parent or behind a link")
            actual, entries = fingerprint_entries(path)
        except UnsafeEntry as error:
            return _outcome(target, "skipped", str(error))
        if actual != expected:
            return _outcome(target, "skipped", "changed since preview")
        verified.append((path, actual, entries))
    removed: list[Path] = []
    for path, actual, entries in verified:
        try:
            _delete(path, actual, entries, removed)
        except PermissionError as error:
            return _stopped(target, removed, f"in use or read-only: {error}")
        except (OSError, UnsafeEntry) as error:
            return _stopped(target, removed, f"could not delete: {error}")
    return _outcome(target, "deleted", "")


def _stopped(target: dict[str, Any], removed: list[Path], reason: str) -> Outcome:
    """Partial once anything in the target is gone; failed while it is all intact."""
    if not removed:
        return _outcome(target, "failed", reason)
    return _outcome(target, "partial", f"{reason}; {len(removed)} entries already removed")


def _delete(path: Path, expected: Fingerprint, entries: Entries, removed: list[Path]) -> None:
    """Remove exactly the verified entries, recording each one as it goes.

    Nothing is re-listed, so an entry created after verification survives and makes its
    directory's removal fail. Each entry is rechecked for links on the way down first.
    """
    if expected.kind == "file":
        os.unlink(path)
        removed.append(path)
        return
    directories: list[str] = []
    for relative, status in entries:
        if stat.S_ISDIR(status.st_mode):
            directories.append(relative)
            continue
        _unlink_or_rmdir(path, relative, os.unlink)
        removed.append(path / relative)
    for relative in sorted(directories, key=lambda name: name.count("/"), reverse=True):
        _unlink_or_rmdir(path, relative, os.rmdir)
        removed.append(path / relative)
    os.rmdir(path)
    removed.append(path)


def _unlink_or_rmdir(root: Path, relative: str, remove: Callable[[Path], None]) -> None:
    entry = root / relative
    if not contained(entry, root):
        raise UnsafeEntry(f"{entry} became a link or moved during deletion")
    remove(entry)
