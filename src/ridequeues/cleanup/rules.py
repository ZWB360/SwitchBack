"""What each retention rule may select: its parent directory and entry names.

Preview selects with these rules and apply revalidates every target against them, so a
manifest cannot name anything a rule itself could not have chosen.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

from ridequeues.cleanup.protections import version_time

TEMPORARY = re.compile(r"^\.(\d{8}T\d{6}_[0-9a-f]{8})\.(canonical|pointer)\.tmp$")
LOG_COPY = re.compile(r"^.+\.log\.before-(\d{8}-\d{6})$")
# Casefolded: nominations are compared with ``name.casefold()``.
PROTECTED_DATASETS = frozenset({"live", "backups", "demo"})
WAREHOUSE_RULES = frozenset({"build-leftover", "report", "interrupted-temp"})
RULES = WAREHOUSE_RULES | {"log-copy", "nominated"}


def same_path(first: Path, second: Path) -> bool:
    """Whether two absolute paths name the same entry as Windows compares names."""
    return os.path.normcase(str(first)) == os.path.normcase(str(second))


def _nomination_parents(repo_root: Path) -> tuple[Path, Path]:
    return repo_root / "data", repo_root / ".test-tmp"


def expected_parents(rule: str, warehouse_dir: Path, repo_root: Path) -> tuple[Path, ...]:
    """The directories a rule's targets sit directly inside; empty for an unknown rule."""
    parents = {
        "build-leftover": (warehouse_dir / "builds",),
        "report": (warehouse_dir / "reports",),
        "interrupted-temp": (warehouse_dir,),
        "log-copy": (repo_root / "artifacts",),
        "nominated": _nomination_parents(repo_root),
    }
    return parents.get(rule, ())


def _names_match(rule: str, version: str | None, names: list[str]) -> bool:
    if rule == "build-leftover":
        allowed = {f"{version}.duckdb", f"{version}.duckdb.wal"}
        unique = len(set(names)) == len(names)
        return version_time(str(version)) is not None and unique and set(names) <= allowed
    if len(names) != 1:
        return False
    name = names[0]
    if rule == "report":
        return name == version and version_time(name) is not None
    if rule == "interrupted-temp":
        match = TEMPORARY.match(name)
        return match is not None and match.group(1) == version
    if rule == "log-copy":
        return version is None and LOG_COPY.match(name) is not None
    return rule == "nominated" and version is None


def target_problem(
    target: dict[str, Any], warehouse_dir: Path, repo_root: Path, data_dir: Path
) -> str | None:
    """Why a target does not have the shape its rule selects, or None when it does.

    Preview and apply both call this, so apply trusts no recorded rule, root, or version
    beyond what the rule itself could have selected. Paths must already be resolved.
    """
    rule = target["rule"]
    parents = expected_parents(rule, warehouse_dir, repo_root)
    if not parents:
        return f"unknown rule {rule!r}"
    root = Path(target["root"])
    if not any(same_path(root, parent) for parent in parents):
        return f"{root} is not where {rule} targets live"
    paths = [Path(member["path"]) for member in target["members"]]
    for path in paths:
        if not path.is_absolute() or not same_path(path.parent, root):
            return f"{path} is not directly inside {root}"
    if not _names_match(rule, target["version"], [path.name for path in paths]):
        return f"its names do not match the {rule} rule"
    if rule == "nominated":
        if target["members"][0]["fingerprint"]["kind"] != "directory":
            return f"{paths[0]} is not a directory"
        return nomination_problem(paths[0], repo_root, data_dir)
    return None


def nomination_problem(raw: Path, repo_root: Path, data_dir: Path) -> str | None:
    """Why ``raw`` cannot be a nominated target, or None when it is a whole scratch dataset.

    The path must name the dataset itself: no ``..``, and resolving it must not change it,
    which refuses junction and symlink aliases and 8.3 short names. Protected dataset names
    are compared case-insensitively because Windows treats ``BACKUPS`` as ``backups``.
    """
    if ".." in raw.parts:
        return f"{raw} must not contain '..'"
    allowed = _nomination_parents(repo_root)
    path = Path(os.path.abspath(raw))
    if not any(same_path(path.parent, parent) for parent in allowed):
        return f"{raw} must be directly inside {allowed[0]} or {allowed[1]}"
    if path.name.casefold() in PROTECTED_DATASETS:
        return f"{raw} is a protected dataset"
    try:
        canonical = path.resolve(strict=True)
    except OSError:
        return f"{raw} does not exist"
    if not same_path(canonical, path):
        return f"{raw} is not its canonical path {canonical}; name the dataset directly"
    if not canonical.is_dir():
        return f"{raw} is not a directory; nominate a whole dataset"
    if canonical == data_dir or canonical in data_dir.parents or data_dir in canonical.parents:
        return f"{raw} overlaps the selected data directory"
    return None
