"""Stable identities for files and trees, refusing links and reparse points."""

from __future__ import annotations

import hashlib
import os
import stat
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

REPARSE_POINT = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


class UnsafeEntry(Exception):
    """An entry cleanup must not touch: a link, special file, or unreadable path."""


@dataclass(frozen=True)
class Fingerprint:
    kind: str
    identity: str
    size: int
    newest_mtime_ns: int
    files: int
    tree_digest: str | None

    def to_json(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_json(cls, value: dict[str, Any]) -> Fingerprint:
        return cls(**value)


def is_link(status: os.stat_result) -> bool:
    attributes = getattr(status, "st_file_attributes", 0)
    return stat.S_ISLNK(status.st_mode) or bool(attributes & REPARSE_POINT)


def _lstat(path: Path) -> os.stat_result:
    try:
        return os.lstat(path)
    except OSError as error:
        raise UnsafeEntry(f"{path} is inaccessible: {error}") from error


def contained(path: Path, root: Path) -> bool:
    """Return whether ``path`` lies strictly below ``root`` with no link on the way."""
    base = Path(os.path.abspath(root))
    try:
        relative = Path(os.path.abspath(path)).relative_to(base)
    except ValueError:
        return False
    if not relative.parts:
        return False
    current = base
    for part in relative.parts:
        current = current / part
        if is_link(_lstat(current)):
            return False
    return True


def tree_entries(root: Path) -> list[tuple[str, os.stat_result]]:
    """Every entry below ``root``, sorted by relative path, without following links."""
    entries: list[tuple[str, os.stat_result]] = []
    pending = [root]
    while pending:
        directory = pending.pop()
        try:
            with os.scandir(directory) as iterator:
                children = sorted(iterator, key=lambda entry: entry.name)
        except OSError as error:
            raise UnsafeEntry(f"{directory} is inaccessible: {error}") from error
        for child in children:
            path = Path(child.path)
            status = _lstat(path)
            if is_link(status):
                raise UnsafeEntry(f"{path} is a link or reparse point")
            if stat.S_ISDIR(status.st_mode):
                pending.append(path)
            elif not stat.S_ISREG(status.st_mode):
                raise UnsafeEntry(f"{path} is not a regular file or directory")
            entries.append((path.relative_to(root).as_posix(), status))
    return sorted(entries, key=lambda item: item[0])


Entries = list[tuple[str, os.stat_result]]


def fingerprint(path: Path) -> Fingerprint:
    """Identify a file, or a directory by every member's path, size, and mtime."""
    return fingerprint_entries(path)[0]


def fingerprint_entries(path: Path) -> tuple[Fingerprint, Entries]:
    """A fingerprint and the exact entries it covers (none for a file).

    Apply deletes only these entries, so anything created after verification survives.
    """
    status = _lstat(path)
    if is_link(status):
        raise UnsafeEntry(f"{path} is a link or reparse point")
    identity = f"{status.st_dev}:{status.st_ino}"
    if stat.S_ISREG(status.st_mode):
        return Fingerprint("file", identity, status.st_size, status.st_mtime_ns, 1, None), []
    if not stat.S_ISDIR(status.st_mode):
        raise UnsafeEntry(f"{path} is not a regular file or directory")
    digest = hashlib.sha256()
    size = files = newest = 0
    entries = tree_entries(path)
    for relative, member in entries:
        if stat.S_ISDIR(member.st_mode):
            digest.update(f"d\0{relative}\n".encode())
            continue
        digest.update(f"f\0{relative}\0{member.st_size}\0{member.st_mtime_ns}\n".encode())
        size += member.st_size
        files += 1
        newest = max(newest, member.st_mtime_ns)
    found = Fingerprint(
        "directory", identity, size, newest or status.st_mtime_ns, files, digest.hexdigest()
    )
    return found, entries
