"""Read-only retention preview: an exact, reviewable list of cleanup targets."""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from ridequeues.cleanup.fingerprint import Fingerprint, UnsafeEntry, contained, fingerprint
from ridequeues.cleanup.protections import (
    ProtectionUnknown,
    active_build,
    protected_versions,
    version_time,
)
from ridequeues.cleanup.rules import (
    LOG_COPY,
    TEMPORARY,
    nomination_problem,
    target_problem,
)
from ridequeues.config import Settings

REPORT_RETENTION = timedelta(days=14)
MANIFEST = "manifest.json"
SUMMARY = "summary.md"
FAILED_STATUSES = frozenset({"error", "fail", "runtime error"})


@dataclass(frozen=True)
class Member:
    path: Path
    fingerprint: Fingerprint


@dataclass
class Target:
    rule: str
    version: str | None
    root: Path
    members: list[Member]
    observation: str

    @property
    def size(self) -> int:
        return sum(member.fingerprint.size for member in self.members)

    def to_json(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "version": self.version,
            "root": str(self.root),
            "observation": self.observation,
            "members": [
                {"path": str(member.path), "fingerprint": member.fingerprint.to_json()}
                for member in self.members
            ],
        }


@dataclass(frozen=True)
class PreviewResult:
    directory: Path
    digest: str
    targets: int
    size: int


@dataclass
class _Scan:
    protected: dict[str, str]
    now: datetime
    targets: list[Target] = field(default_factory=list)
    skipped: list[dict[str, str]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    def skip(self, path: Path, reason: str) -> None:
        self.skipped.append({"path": str(path), "reason": reason})

    def members(self, paths: Sequence[Path], root: Path) -> list[Member] | None:
        found: list[Member] = []
        for path in paths:
            try:
                if not contained(path, root):
                    self.skip(path, "outside its expected parent or behind a link")
                    return None
                found.append(Member(path, fingerprint(path)))
            except UnsafeEntry as error:
                self.skip(path, str(error))
                return None
        return found


def _modified(member: Member) -> datetime:
    return datetime.fromtimestamp(member.fingerprint.newest_mtime_ns / 1_000_000_000, UTC)


def _build_leftovers(scan: _Scan, builds: Path) -> None:
    if not builds.is_dir():
        return
    groups: dict[str, list[Path]] = defaultdict(list)
    # Anything else, such as a <version>.duckdb.tmp spill directory, is skipped as unrecognized.
    for path in sorted(builds.iterdir()):
        version = path.name.removesuffix(".wal").removesuffix(".duckdb")
        if version_time(version) is None or path.name not in {
            f"{version}.duckdb",
            f"{version}.duckdb.wal",
        }:
            scan.skip(path, "unrecognized build file name")
            continue
        groups[version].append(path)
    for version, paths in sorted(groups.items()):
        if version in scan.protected:
            scan.skip(paths[0], f"protected: {scan.protected[version]}")
            continue
        members = scan.members(paths, builds)
        if members:
            scan.targets.append(
                Target(
                    "build-leftover", version, builds, members, "interrupted build; outcome unknown"
                )
            )


def _interrupted_temporaries(scan: _Scan, warehouse: Path) -> None:
    if not warehouse.is_dir():
        return
    for path in sorted(warehouse.iterdir()):
        match = TEMPORARY.match(path.name)
        if match is None:
            continue
        version = match.group(1)
        if version in scan.protected:
            scan.skip(path, f"protected: {scan.protected[version]}")
            continue
        members = scan.members([path], warehouse)
        if members:
            scan.targets.append(
                Target(
                    "interrupted-temp",
                    version,
                    warehouse,
                    members,
                    "temporary file from an interrupted publication",
                )
            )


def _report_observation(path: Path) -> str:
    """What the report itself says; publication outcomes are never inferred."""
    try:
        value = json.loads((path / "target" / "run_results.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "unknown"
    results = value.get("results") if isinstance(value, dict) else None
    statuses = {str(item.get("status")) for item in results or [] if isinstance(item, dict)}
    return "run_results.json reports failures" if statuses & FAILED_STATUSES else "unknown"


def _reports(scan: _Scan, reports: Path) -> None:
    if not reports.is_dir():
        return
    cutoff = scan.now - REPORT_RETENTION
    for path in sorted(reports.iterdir()):
        started = version_time(path.name)
        if started is None:
            scan.skip(path, "unrecognized report name")
            continue
        if started >= cutoff:
            continue
        if path.name in scan.protected:
            scan.skip(path, f"protected: {scan.protected[path.name]}")
            continue
        members = scan.members([path], reports)
        if not members:
            continue
        if _modified(members[0]) >= cutoff:
            scan.skip(path, "modified within the retention window")
            continue
        scan.targets.append(
            Target("report", path.name, reports, members, _report_observation(path))
        )


def _log_copies(scan: _Scan, artifacts: Path) -> None:
    if not artifacts.is_dir():
        return
    cutoff = scan.now - REPORT_RETENTION
    for path in sorted(artifacts.iterdir()):
        match = LOG_COPY.match(path.name)
        if match is None:
            continue
        # run-local.ps1 stamps restart copies in local time.
        stamped = datetime.strptime(match.group(1), "%Y%m%d-%H%M%S").astimezone(UTC)
        if stamped >= cutoff:
            continue
        members = scan.members([path], artifacts)
        if not members:
            continue
        if _modified(members[0]) >= cutoff:
            scan.skip(path, "modified within the retention window")
            continue
        scan.targets.append(Target("log-copy", None, artifacts, members, "restart log copy"))


def _nominated(scan: _Scan, paths: Sequence[Path], repo_root: Path, data_dir: Path) -> None:
    for raw in paths:
        problem = nomination_problem(raw, repo_root, data_dir)
        if problem is not None:
            raise ValueError(problem)
        path = Path(os.path.abspath(raw))
        members = scan.members([path], path.parent)
        if members:
            scan.targets.append(Target("nominated", None, path.parent, members, "user-nominated"))


def preview(
    settings: Settings,
    *,
    repo_root: Path,
    nominated: Sequence[Path] = (),
    now: datetime | None = None,
) -> PreviewResult:
    """Write a manifest of exact targets. Nothing is deleted or locked.

    current.json and the build status are read without writer.lock, as the dashboard does.
    A write landing mid-read makes them unreadable, which withholds targets, and apply
    rereads every protection under the lock before deleting.
    """
    if not settings.data_dir.is_dir():
        raise ValueError(f"The data directory {settings.data_dir} does not exist")
    now = now or datetime.now(UTC)
    repo_root = repo_root.resolve()
    warehouse = settings.warehouse_dir.resolve()
    scan = _Scan(protected_versions(settings), now)
    try:
        active = active_build(settings)
    except ProtectionUnknown as error:
        scan.notes.append(f"Build leftovers and temporary files were not listed: {error}")
    else:
        if active:
            scan.protected[active] = "active build"
        _build_leftovers(scan, warehouse / "builds")
        _interrupted_temporaries(scan, warehouse)
    _reports(scan, warehouse / "reports")
    _log_copies(scan, repo_root / "artifacts")
    data_dir = settings.data_dir.resolve()
    _nominated(scan, nominated, repo_root, data_dir)
    for target in list(scan.targets):
        problem = target_problem(target.to_json(), warehouse, repo_root, data_dir)
        if problem is not None:
            scan.targets.remove(target)
            scan.skip(target.members[0].path, problem)
    document: dict[str, Any] = {
        "manifest_version": 1,
        "created_at": now.isoformat(),
        "data_dir": str(data_dir),
        "repo_root": str(repo_root),
        "report_retention_days": REPORT_RETENTION.days,
        "protected": dict(sorted(scan.protected.items())),
        "notes": scan.notes,
        "skipped": scan.skipped,
        "targets": [target.to_json() for target in scan.targets],
    }
    directory = settings.data_dir / "cleanup" / f"{now:%Y%m%dT%H%M%S}Z-{uuid.uuid4().hex[:6]}"
    directory.mkdir(parents=True)
    body = (json.dumps(document, indent=2, sort_keys=True) + "\n").encode("utf-8")
    (directory / MANIFEST).write_bytes(body)
    digest = hashlib.sha256(body).hexdigest()
    (directory / SUMMARY).write_text(_summary(document, digest, directory), encoding="utf-8")
    return PreviewResult(
        directory.resolve(), digest, len(scan.targets), sum(t.size for t in scan.targets)
    )


def _target_size(target: dict[str, Any]) -> int:
    return sum(member["fingerprint"]["size"] for member in target["members"])


def _summary(document: dict[str, Any], digest: str, directory: Path) -> str:
    totals: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for target in document["targets"]:
        totals[target["rule"]][0] += 1
        totals[target["rule"]][1] += _target_size(target)
    apply_command = (
        f'ridequeues --data-dir "{document["data_dir"]}" cleanup-apply '
        f'--manifest "{directory.resolve() / MANIFEST}" --confirm {digest}'
    )
    lines = [
        "# Cleanup preview",
        "",
        f"Created: {document['created_at']}  ",
        f"Data directory: `{document['data_dir']}`  ",
        f"Digest: `{digest}`",
        "",
        "Nothing has been deleted. Review every target, then approve this exact digest.",
        "",
        "| Rule | Targets | Logical bytes |",
        "| --- | ---: | ---: |",
        *[f"| {rule} | {count:,} | {size:,} |" for rule, (count, size) in sorted(totals.items())],
        "",
        "Apply only after explicit approval:",
        "",
        "```",
        apply_command,
        "```",
        "",
    ]
    if document["notes"]:
        lines += ["## Notes", "", *[f"- {note}" for note in document["notes"]], ""]
    lines += [
        "## Targets",
        "",
        "| Rule | Root | Members | Logical bytes | Observation |",
        "| --- | --- | --- | ---: | --- |",
    ]
    for target in document["targets"]:
        paths = "<br>".join(f"`{member['path']}`" for member in target["members"])
        lines.append(
            f"| {target['rule']} | `{target['root']}` | {paths} "
            f"| {_target_size(target):,} | {target['observation']} |"
        )
    lines += ["", "## Protected and skipped", "", "| Path | Reason |", "| --- | --- |"]
    lines += [f"| `{item['path']}` | {item['reason']} |" for item in document["skipped"]]
    return "\n".join(lines) + "\n"
