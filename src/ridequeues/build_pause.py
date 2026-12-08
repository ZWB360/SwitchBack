"""An expiring pause for automatic warehouse builds.

A pause is one small JSON marker, ``state/build-pause.json``, that asks the automatic
builders (the model worker and the combined ``watch`` loop) not to start a new build
until it ends. ``ridequeues pause-builds`` sets one by hand, for example before a service
restart, and ``cleanup-apply`` takes one for itself while it deletes warehouse files.

Every pause expires by itself. A manual pause lasts at most 24 hours; cleanup's pause is
a *lease*, a lock that ends unless its owner keeps renewing it, so a crashed cleanup stops
builds for 15 minutes at most. Each pause carries an id, so an owner renews or removes
only its own pause and never one somebody else set meanwhile.

A pause decides only *when* automatic builds start. It never stops a build that is
already running, and it is not what keeps files safe: ``writer.lock`` and cleanup's
revalidation do that. So the marker fails open: a missing, expired, corrupt or
implausibly long marker means "not paused".
"""

from __future__ import annotations

import dataclasses
import json
import logging
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from filelock import BaseFileLock, FileLock, Timeout

from ridequeues.atomic_files import remove_file, write_text_atomic
from ridequeues.config import Settings

LOGGER = logging.getLogger(__name__)
PAUSE_FILE = "build-pause.json"
LOCK_FILE = "build-pause.lock"
MAX_PAUSE_MINUTES = 24 * 60
_FIELDS = ("id", "reason", "created_by", "created_at", "expires_at")


@dataclass(frozen=True)
class BuildPause:
    """One pause: its id, why and by whom it was set, and when it ends (aware UTC times)."""

    id: str
    reason: str
    created_by: str
    created_at: datetime
    expires_at: datetime

    def to_json(self) -> dict[str, str]:
        """The marker's content, with ISO 8601 times."""
        return {
            "id": self.id,
            "reason": self.reason,
            "created_by": self.created_by,
            "created_at": self.created_at.isoformat(),
            "expires_at": self.expires_at.isoformat(),
        }

    @classmethod
    def from_json(cls, value: object) -> BuildPause:
        """Parse a marker; ``ValueError`` for anything that is not a complete, aware pause."""
        if not isinstance(value, dict):
            raise ValueError("the marker is not a JSON object")
        fields: dict[str, str] = {}
        for name in _FIELDS:
            field = value.get(name)
            if not isinstance(field, str):
                raise ValueError(f"the marker has no text field {name!r}")
            fields[name] = field
        times: dict[str, datetime] = {}
        for name in ("created_at", "expires_at"):
            moment = datetime.fromisoformat(fields[name])
            if moment.utcoffset() is None:
                raise ValueError(f"the marker's {name} has no time zone")
            try:
                times[name] = moment.astimezone(UTC)
            except OverflowError as error:
                raise ValueError(f"the marker's {name} is out of range") from error
        return cls(
            id=fields["id"],
            reason=fields["reason"],
            created_by=fields["created_by"],
            created_at=times["created_at"],
            expires_at=times["expires_at"],
        )

    def describe(self) -> str:
        return (
            f"paused by {self.created_by} until {self.expires_at:%Y-%m-%d %H:%M} UTC: {self.reason}"
        )


class BuildsPaused(RuntimeError):
    """Raised instead of starting a build that honors the pause while one is active."""

    def __init__(self, pause: BuildPause) -> None:
        super().__init__(f"Builds are {pause.describe()}")
        self.pause = pause


def _marker(settings: Settings) -> Path:
    return settings.state_dir / PAUSE_FILE


def _marker_lock(settings: Settings) -> FileLock:
    """A short lock so that a renew or clear cannot interleave with a set."""
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    return FileLock(str(settings.state_dir / LOCK_FILE), timeout=10)


def _now(now: datetime | None) -> datetime:
    return datetime.now(UTC) if now is None else now.astimezone(UTC)


def _check_minutes(minutes: int) -> None:
    if not 0 < minutes <= MAX_PAUSE_MINUTES:
        raise ValueError(
            f"A build pause lasts 1 to {MAX_PAUSE_MINUTES} minutes, not {minutes} minutes"
        )


def _parse(path: Path) -> BuildPause:
    """The marker at ``path``; ``FileNotFoundError`` when there is none."""
    return BuildPause.from_json(json.loads(path.read_text(encoding="utf-8")))


def _write(settings: Settings, pause: BuildPause) -> None:
    write_text_atomic(_marker(settings), json.dumps(pause.to_json(), indent=2))


def read_pause(settings: Settings, *, now: datetime | None = None) -> BuildPause | None:
    """Return the active pause, or None when builds may run.

    Takes no lock: the marker is replaced atomically, so a reader sees a whole marker.
    Missing and expired markers mean "not paused"; so do corrupt markers and markers that
    claim to last beyond 24 hours, which are logged as warnings.
    """
    path = _marker(settings)
    try:
        pause = _parse(path)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        LOGGER.warning("Ignoring an unreadable build pause marker %s: %s", path, error)
        return None
    moment = _now(now)
    if pause.expires_at <= moment:
        return None
    if pause.expires_at > moment + timedelta(minutes=MAX_PAUSE_MINUTES):
        LOGGER.warning(
            "Ignoring a build pause marker that claims to last beyond 24 hours: %s", path
        )
        return None
    return pause


def set_pause(
    settings: Settings,
    *,
    minutes: int,
    reason: str,
    created_by: str,
    now: datetime | None = None,
) -> tuple[BuildPause, BuildPause | None]:
    """Pause automatic builds for ``minutes`` (1 to 1,440), replacing any active pause.

    Returns the new pause and the active pause it replaced, if there was one.
    """
    _check_minutes(minutes)
    text = reason.strip()
    if not text:
        raise ValueError("A build pause needs a reason")
    moment = _now(now)
    with _marker_lock(settings):
        replaced = read_pause(settings, now=moment)
        pause = BuildPause(
            id=uuid.uuid4().hex,
            reason=text,
            created_by=created_by,
            created_at=moment,
            expires_at=moment + timedelta(minutes=minutes),
        )
        _write(settings, pause)
    return pause, replaced


def renew_pause(
    settings: Settings, pause: BuildPause, *, minutes: int, now: datetime | None = None
) -> BuildPause | None:
    """Extend ``pause`` to end ``minutes`` from now, only while the marker still holds it.

    Returns the renewed pause, or None when the marker is missing, unreadable or holds
    another pause (which is left alone).
    """
    _check_minutes(minutes)
    moment = _now(now)
    with _marker_lock(settings):
        try:
            current = _parse(_marker(settings))
        except (OSError, ValueError):
            return None
        if current.id != pause.id:
            return None
        renewed = dataclasses.replace(current, expires_at=moment + timedelta(minutes=minutes))
        _write(settings, renewed)
    return renewed


def clear_pause(settings: Settings, *, pause_id: str | None = None) -> BuildPause | None:
    """Remove the marker and return the pause it held, if it could be read.

    With ``pause_id``, only a readable marker with that id is removed. Without it, whatever
    is there is removed, including a corrupt marker (which returns None).
    """
    path = _marker(settings)
    with _marker_lock(settings):
        current: BuildPause | None
        try:
            current = _parse(path)
        except FileNotFoundError:
            return None
        except (OSError, ValueError):
            current = None
        if pause_id is not None and (current is None or current.id != pause_id):
            return None
        remove_file(path)
    return current


def wait_for_lock(
    lock: BaseFileLock,
    *,
    limit_seconds: float,
    report: Callable[[float], None] | None = None,
    report_every: float = 60.0,
) -> float | None:
    """Wait at most ``limit_seconds`` to acquire ``lock``.

    Returns the seconds waited once the lock is acquired (the caller then holds it and
    must release it), or None when the limit passes first. While waiting, ``report`` is
    called with the seconds waited so far after every ``report_every`` seconds, for
    example to log progress or renew a lease.
    """
    if report_every <= 0:
        raise ValueError("report_every must be positive")
    started = time.monotonic()
    while True:
        remaining = limit_seconds - (time.monotonic() - started)
        if remaining <= 0:
            return None
        try:
            # A timeout of zero or less would mean "try once" or "wait forever".
            lock.acquire(timeout=min(remaining, report_every))
        except Timeout:
            if report is not None:
                report(time.monotonic() - started)
            continue
        return time.monotonic() - started
