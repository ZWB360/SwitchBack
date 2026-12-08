"""Versions retention must never select, and explicit diagnostic holds."""

from __future__ import annotations

import json
import os
import re
import uuid
from datetime import UTC, date, datetime
from typing import Any

from ridequeues.config import Settings

VERSION_PATTERN = re.compile(r"^(\d{8}T\d{6})_[0-9a-f]{8}$")
HOLDS_FILE = "retention-holds.json"
# The reason for a version in versions/ that is neither current nor held.
RETAINED = "retained publication"


class ProtectionUnknown(Exception):
    """The active build cannot be established, so build files stay untouched."""


def version_time(name: str) -> datetime | None:
    match = VERSION_PATTERN.match(name)
    if match is None:
        return None
    return datetime.strptime(match.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=UTC)


def _hold_entries(settings: Settings) -> list[dict[str, Any]]:
    path = settings.warehouse_dir / HOLDS_FILE
    if not path.exists():
        return []
    value = json.loads(path.read_text(encoding="utf-8"))
    holds = value.get("holds") if isinstance(value, dict) else None
    if not isinstance(holds, list) or not all(
        isinstance(item, dict)
        and isinstance(item.get("version"), str)
        and isinstance(item.get("reason"), str)
        for item in holds
    ):
        raise ValueError(f"{path} must contain a 'holds' list of version/reason entries")
    return holds


def read_holds(settings: Settings) -> dict[str, str]:
    return {item["version"]: f"held: {item['reason']}" for item in _hold_entries(settings)}


def add_hold(settings: Settings, version: str, reason: str, *, today: date | None = None) -> None:
    """Protect one build version's files from retention until the hold is removed.

    Not locked: two holds added at the same moment can lose one, so add them one at a time.
    """
    if version_time(version) is None:
        raise ValueError(f"{version!r} is not a build version such as 20260928T211942_e975d733")
    if not reason.strip():
        raise ValueError("A hold needs a reason")
    holds = _hold_entries(settings)
    if any(item["version"] == version for item in holds):
        raise ValueError(f"{version} is already held")
    added = (today or datetime.now(UTC).date()).isoformat()
    holds.append({"version": version, "reason": reason.strip(), "added": added})
    path = settings.warehouse_dir / HOLDS_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{uuid.uuid4().hex}.holds.tmp")
    temporary.write_text(json.dumps({"holds": holds}, indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def protected_versions(settings: Settings) -> dict[str, str]:
    """Map every protected version to its reason; unreadable records stop cleanup.

    Later reasons replace earlier ones, so a version is RETAINED only when it is neither
    the current publication nor held.
    """
    directory = settings.warehouse_dir
    protected = {path.stem: RETAINED for path in (directory / "versions").glob("*.duckdb")}
    pointer = directory / "current.json"
    if pointer.exists():
        try:
            current = json.loads(pointer.read_text(encoding="utf-8"))["version"]
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise ValueError(f"Cannot read warehouse/current.json: {error}") from error
        protected[str(current)] = "current publication"
    protected.update(read_holds(settings))
    return protected


def active_build(settings: Settings) -> str | None:
    """The version a build reports as running, or None when no build is running."""
    path = settings.state_dir / "warehouse_status.json"
    if not path.exists():
        return None
    try:
        status = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise ProtectionUnknown(f"build status is unreadable: {error}") from error
    if not isinstance(status, dict):
        raise ProtectionUnknown("build status is not a JSON object")
    if status.get("status") == "running" and status.get("version"):
        return str(status["version"])
    return None
