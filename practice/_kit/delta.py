"""Delta Lake and streaming-checkpoint helpers for exercises 4 and 5, and MergeOutcome.

Graders read a table's transaction log as files (Delta's protocol): each commit is
``_delta_log/<version in 20 digits>.json``, one action per line. They count only those
names: Delta also writes ``.crc`` files and, every ten commits, a
``.checkpoint.parquet``. A streaming checkpoint's ``offsets/`` and ``commits/`` hold one
file per micro-batch, named by its number, beside hidden ``.<n>.crc`` files.
"""

from __future__ import annotations

import contextlib
import json
import os
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

RENAME_ATTEMPTS = 20
RENAME_PAUSE_SECONDS = 0.25


@dataclass(frozen=True)
class MergeOutcome:
    """What one MERGE commit did (step 5a): its version (None: no commit) and its metrics."""

    version: int | None
    inserted: int
    deleted: int
    copied: int
    files_added: int
    files_removed: int


def log_versions(table: Path) -> list[int]:
    """The table's versions, from its commit files' names."""
    log = Path(table) / "_delta_log"
    names = (path.name for path in log.glob("*.json"))
    return sorted(int(name[:20]) for name in names if len(name) == 25 and name[:20].isdigit())


def latest_version(table: Path) -> int:
    versions = log_versions(table)
    if not versions:
        raise FileNotFoundError(f"No Delta commit under {table}")
    return versions[-1]


def commit_actions(table: Path, version: int) -> list[dict[str, Any]]:
    path = Path(table) / "_delta_log" / f"{version:020d}.json"
    lines = path.read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines if line.strip()]


def commit_info(table: Path, version: int) -> dict[str, Any]:
    for action in commit_actions(table, version):
        if "commitInfo" in action:
            return dict(action["commitInfo"])
    raise ValueError(f"Commit {version} of {table} has no commitInfo")


def merge_outcome(table: Path, version: int) -> MergeOutcome:
    """The MergeOutcome a MERGE commit's own metrics give, read from the raw log."""
    metrics = commit_info(table, version)["operationMetrics"]
    return MergeOutcome(
        version,
        int(metrics["numTargetRowsInserted"]),
        int(metrics["numTargetRowsDeleted"]),
        int(metrics["numTargetRowsCopied"]),
        int(metrics["numTargetFilesAdded"]),
        int(metrics["numTargetFilesRemoved"]),
    )


def txn_app_ids(table: Path, version: int) -> list[str]:
    """The application ids of a commit's ``txn`` actions (a streaming sink's query id)."""
    actions = commit_actions(table, version)
    return [str(action["txn"]["appId"]) for action in actions if "txn" in action]


def checkpoint_batches(checkpoint: Path, folder: str = "commits") -> list[int]:
    """The micro-batches a checkpoint's ``commits`` (or ``offsets``) folder records."""
    entries = (Path(checkpoint) / folder).iterdir() if (Path(checkpoint) / folder).is_dir() else []
    return sorted(int(path.name) for path in entries if path.name.isdigit())


def checkpoint_id(checkpoint: Path) -> str:
    """The query id a checkpoint's ``metadata`` file records."""
    text = (Path(checkpoint) / "metadata").read_text(encoding="utf-8").strip()
    return str(json.loads(text.splitlines()[0])["id"])


def drop_last_commit(checkpoint: Path) -> int:
    """Delete the newest ``commits/<n>`` and its ``.<n>.crc``: a crash after the sink's commit."""
    batches = checkpoint_batches(checkpoint)
    if not batches:
        raise FileNotFoundError(f"{checkpoint} has no committed micro-batch")
    last = batches[-1]
    (Path(checkpoint) / "commits" / str(last)).unlink()
    (Path(checkpoint) / "commits" / f".{last}.crc").unlink(missing_ok=True)
    return last


@contextlib.contextmanager
def hidden(path: Path) -> Iterator[None]:
    """Rename ``path`` aside while the block runs, then back (retrying Windows' brief locks)."""
    aside = path.with_name(f".{path.name}.hidden")
    _rename(path, aside)
    try:
        yield
    finally:
        _rename(aside, path)


def _rename(source: Path, target: Path) -> None:
    for attempt in range(RENAME_ATTEMPTS):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if attempt == RENAME_ATTEMPTS - 1:
                raise
            time.sleep(RENAME_PAUSE_SECONDS)
