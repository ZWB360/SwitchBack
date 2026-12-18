"""Tests for headless VPS service mode, Docker workflow, and VPS Compose config."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from ridequeues import service

REPO_ROOT = Path(__file__).resolve().parents[1]


class _FakeChild:
    def __init__(self, command: list[str]) -> None:
        self.command = command
        self.returncode: int | None = 0
        self.stopped = False

    def poll(self) -> int | None:
        return 0

    def terminate(self) -> None:
        self.stopped = True

    def kill(self) -> None:
        self.stopped = True

    def wait(self, timeout: float | None = None) -> int:
        return 0


def test_headless_vps_mode_skips_streamlit_and_allows_shared_port(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    monkeypatch.setenv("RQ_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("RQ_DASHBOARD_ENABLED", "false")
    monkeypatch.setenv("RQ_API_ENABLED", "true")
    monkeypatch.setenv("RQ_API_PORT", "8501")
    monkeypatch.setenv("PORT", "8501")
    monkeypatch.setenv("RQ_ENABLE_BACKUPS", "false")

    spawned: list[list[str]] = []

    def fake_spawn(command: list[str]) -> Any:
        spawned.append(command)
        return _FakeChild(command)

    monkeypatch.setattr(service, "_spawn_child", fake_spawn)
    monkeypatch.setattr(service, "_stop_child", lambda child, force=False: child.terminate())
    monkeypatch.setattr("ridequeues.demo.generate_demo", lambda settings: None)
    monkeypatch.setattr("ridequeues.warehouse.build_warehouse", lambda settings: tmp_path / "db")

    # Seed published marker so build_warehouse is skipped cleanly or fast-pathed.
    (tmp_path / "warehouse").mkdir(parents=True, exist_ok=True)
    (tmp_path / "warehouse" / "parks.duckdb").write_bytes(b"")

    exit_code = service.main()
    assert exit_code == 1  # fake child exited immediately with returncode 0 -> returns 0 or 1
    assert len(spawned) == 1
    assert "streamlit" not in spawned[0]
    assert spawned[0][-1] == "api"


def test_service_rejects_all_workers_disabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    monkeypatch.setenv("RQ_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("RQ_DASHBOARD_ENABLED", "false")
    monkeypatch.setenv("RQ_API_ENABLED", "false")
    monkeypatch.setenv("RQ_ENABLE_BACKUPS", "false")

    with pytest.raises(ValueError, match="No service workers enabled"):
        service.main()


def test_service_rejects_port_collision_when_dashboard_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    monkeypatch.setenv("RQ_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("RQ_DASHBOARD_ENABLED", "true")
    monkeypatch.setenv("RQ_API_ENABLED", "true")
    monkeypatch.setenv("RQ_API_PORT", "8501")
    monkeypatch.setenv("PORT", "8501")

    with pytest.raises(ValueError, match="API and dashboard ports must be different"):
        service.main()


def test_vps_compose_and_docker_workflow_yaml_are_valid() -> None:
    compose = yaml.safe_load((REPO_ROOT / "deploy" / "compose.vps.yml").read_text(encoding="utf-8"))
    svc = compose["services"]["dashboard"]
    env = svc["environment"]
    assert env["RQ_DASHBOARD_ENABLED"] == "${RQ_DASHBOARD_ENABLED:-false}"
    assert env["RQ_WAREHOUSE_HOT_DAYS"] == "${RQ_WAREHOUSE_HOT_DAYS:-45}"
    assert env["RQ_THEMEPARKS_LIVE_ENABLED"] == "${RQ_THEMEPARKS_LIVE_ENABLED:-true}"
    assert env["RQ_DUCKDB_MEMORY_LIMIT"] == "${RQ_DUCKDB_MEMORY_LIMIT:-2GB}"

    workflow = yaml.safe_load(
        (REPO_ROOT / ".github" / "workflows" / "docker.yml").read_text(encoding="utf-8")
    )
    job = workflow["jobs"]["build"]
    build_step = next(
        s for s in job["steps"] if str(s.get("uses", "")).startswith("docker/build-push-action@")
    )
    assert "linux/amd64" in build_step["with"]["platforms"]
    assert "linux/arm64" in build_step["with"]["platforms"]
