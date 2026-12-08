"""Remove the unpublished files of a build that was killed before it could clean up.

``remove_interrupted_candidate`` runs while ``build_warehouse`` holds ``writer.lock``. Every
build takes that lock before it writes a "running" status and keeps it until after it writes
its final status, so a "running" status read under the lock belongs to a build that is no
longer running: it was killed (a service stop, a restart, a PC shutdown) before its own
cleanup could run.
"""

from __future__ import annotations

import logging
import os
import re
import stat
from collections.abc import Mapping
from typing import Any

from ridequeues.cleanup.fingerprint import UnsafeEntry, contained, is_link
from ridequeues.cleanup.protections import RETAINED, protected_versions
from ridequeues.config import Settings

LOGGER = logging.getLogger(__name__)

# Only a value build_warehouse itself could have generated. Use it only with fullmatch:
# ``$`` also matches just before a trailing newline, and ``\d`` also matches non-ASCII
# digits (such as full-width ones), so this pattern uses neither.
STRICT_VERSION = re.compile(r"[0-9]{8}T[0-9]{6}_[0-9a-f]{8}")


def _own_files(version: str) -> list[str]:
    """The files a build of ``version`` would itself publish or delete, under warehouse/."""
    return [
        f"builds/{version}.duckdb",
        f"builds/{version}.duckdb.wal",
        *_temporaries(version),
    ]


def _temporaries(version: str) -> list[str]:
    """The half-made CLI mirror copy and half-written current.json, under warehouse/."""
    return [f".{version}.canonical.tmp", f".{version}.pointer.tmp"]


def _protection(name: str, version: str, protected: Mapping[str, str]) -> str | None:
    """Why ``name`` must be kept, or None when the version's protections allow removing it.

    A build makes its two temporary files only after it has moved its database into
    versions/, so "retained publication" would keep them every time. Only that build ever
    renames them, and it is dead; they are a partial copy and a half-written pointer that
    nothing reads. So for them only the current publication and holds count. Its database
    in versions/ is a complete one and is never removed here: version pruning handles it.
    """
    reason = protected.get(version)
    if reason == RETAINED and name in _temporaries(version):
        return None
    return reason


def remove_interrupted_candidate(
    settings: Settings, previous: Mapping[str, object]
) -> dict[str, Any] | None:
    """Remove the unpublished files of the build that the previous status says is running.

    Returns None, removing nothing, unless ``previous`` (the last build status) says
    "running" with a strict build version. Otherwise removes each of that version's four
    exact files that exists and is a regular file reached without a link or reparse point,
    unless the version is protected (for the two temporary files, only as the current
    publication or by a hold), and returns what it removed and what it kept and why.
    Names are relative to the warehouse directory, with forward slashes.
    """
    if previous.get("status") != "running":
        return None
    version = previous.get("version")
    if not isinstance(version, str) or STRICT_VERSION.fullmatch(version) is None:
        LOGGER.warning(
            "The previous build status says running, but %r is not a build version; "
            "nothing was removed",
            version,
        )
        return None
    warehouse = settings.warehouse_dir.resolve()
    # Exact names only: never glob or list a directory.
    existing = [name for name in _own_files(version) if os.path.lexists(warehouse / name)]
    record: dict[str, Any] = {
        "version": version,
        "stage": previous.get("stage"),
        "started_at": previous.get("started_at"),
        "removed": [],
        "removed_bytes": 0,
        "kept": [],
    }
    try:
        protected = protected_versions(settings)
    except (OSError, ValueError) as error:
        reason = f"protections could not be read: {error}"
        record["kept"] = [{"name": name, "reason": reason} for name in existing]
        _report(record)
        return record
    for name in existing:
        protection = _protection(name, version, protected)
        if protection is not None:
            record["kept"].append({"name": name, "reason": f"protected: {protection}"})
            continue
        path = warehouse / name
        try:
            if not contained(path, warehouse):
                reason = "behind a link or reparse point"
            else:
                status = os.lstat(path)
                if is_link(status) or not stat.S_ISREG(status.st_mode):
                    reason = "not a regular file"
                else:
                    os.unlink(path)
                    record["removed"].append({"name": name, "bytes": status.st_size})
                    record["removed_bytes"] += status.st_size
                    continue
        except (OSError, UnsafeEntry) as error:
            reason = f"could not remove: {error}"
        record["kept"].append({"name": name, "reason": reason})
    _report(record)
    return record


def _report(record: dict[str, Any]) -> None:
    version, stage = record["version"], record["stage"]
    if record["removed"]:
        LOGGER.warning(
            "Build %s was interrupted during %s; removed its unpublished files: %s",
            version,
            stage,
            ", ".join(f"{item['name']} ({item['bytes']} bytes)" for item in record["removed"]),
        )
    if record["kept"]:
        LOGGER.warning(
            "Build %s was interrupted during %s; kept these of its files: %s",
            version,
            stage,
            "; ".join(f"{item['name']} ({item['reason']})" for item in record["kept"]),
        )
    if not record["removed"] and not record["kept"]:
        LOGGER.info(
            "Build %s was interrupted during %s; none of its unpublished files remained",
            version,
            stage,
        )
