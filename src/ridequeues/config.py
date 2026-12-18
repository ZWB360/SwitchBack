"""Environment-backed application settings and explicit park selection."""

from __future__ import annotations

import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="RQ_", env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    data_dir: Path = Path("data/live")
    parks_file: Path = Path("parks.yml")
    contact_email: str = ""
    request_delay_seconds: float = Field(default=2, ge=0)
    request_timeout_seconds: float = Field(default=30, gt=0)
    max_retries: int = Field(default=3, ge=0, le=10)
    retry_budget_seconds: float = Field(default=60, ge=0, le=600)
    catalogue_max_age_hours: float = Field(default=24, gt=0)
    poll_interval_seconds: int = Field(default=300, ge=300)
    enable_collector: bool = False
    separate_model_worker: bool = True
    stale_after_minutes: int = Field(default=20, gt=0)
    park_open_threshold: float = Field(default=0.3, gt=0, le=1)
    gap_threshold_minutes: int = Field(default=20, gt=0)
    is_demo: bool = False
    api_base_url: str = "https://queue-times.com"
    log_level: str = "INFO"
    park_selection_mode: Literal["yaml", "all"] = "yaml"
    registry_refresh_hours: float = Field(default=24, gt=0)
    weather_enabled: bool = False
    weather_refresh_minutes: int = Field(default=60, ge=15)
    weather_archive_start: date = Field(default_factory=lambda: date(datetime.now(UTC).year, 1, 1))
    enrichment_request_delay_seconds: float = Field(default=2, ge=0)
    holidays_enabled: bool = True
    analytics_refresh_minutes: int = Field(default=60, ge=5)
    forecast_training_days: int = Field(default=56, ge=7, le=365)
    forecast_min_days: int = Field(default=3, ge=2)
    compaction_batch_files: int = Field(default=512, ge=1, le=10000)
    warehouse_refresh_seconds: int = Field(default=300, ge=60)
    # Number of immutable publications kept in warehouse/versions/ beyond the 1-hour
    # active-reader grace window and explicit diagnostic holds. Two keeps the current
    # snapshot plus one rollback without multiplying multi-gigabyte databases on disk.
    warehouse_retain_versions: int = Field(default=2, ge=1, le=20)
    # On a history-due or tested build, start a fresh non-incremental database when the
    # previous publication's DuckDB free-block share meets this threshold (and at least
    # 256 MiB is free), reclaiming pages left by incremental deletes/replacements. 0 disables.
    warehouse_compact_free_ratio: float = Field(default=0.25, ge=0.0, le=0.95)
    # Rolling hot window (in days) kept inside the DuckDB warehouse for small VPS hosts.
    # 0 keeps full history; > 0 retains the newest N days anchored to the dataset's latest
    # timestamp while keeping immutable raw files on disk untouched for off-site backups.
    warehouse_hot_days: int = Field(default=0, ge=0, le=3650)
    # The longest one dbt command of a build (seed, run, or the tested build's build)
    # may take before it is stopped; the build then fails and publishes nothing. A
    # full-history run took 18-26 minutes on the live warehouse in October 2026, and
    # longer while the PC was busy, so 60 leaves room for a busy PC and for growth.
    # At most a day: far larger values overflow Windows' wait timer in subprocess.
    dbt_timeout_minutes: int = Field(default=60, ge=1, le=1440)
    enable_enrichment: bool = False
    themeparks_live_enabled: bool = True
    dashboard_enabled: bool = True
    api_enabled: bool = False
    api_host: str = "127.0.0.1"
    api_port: int = Field(default=8502, ge=1, le=65535)
    api_key: str = ""
    backup_dir: Path = Path("data/backups")
    backup_interval_hours: int = Field(default=24, ge=1)
    enable_backups: bool = False
    backup_local_keep: int = Field(default=7, ge=1)
    backup_remote_state_keep: int = Field(default=30, ge=1)
    backup_azure_account_url: str = ""
    backup_azure_container: str = "backups"
    backup_azure_tenant_id: str = ""
    backup_azure_client_id: str = ""
    backup_azure_client_certificate_path: str = ""
    # Delta Lake's pinned jars: a per-user cache outside the repository that every
    # checkout shares; `ridequeues lakehouse setup` downloads and verifies them.
    spark_jars_dir: Path = Path.home() / ".ridequeues" / "spark-jars" / "delta-4.4.1"
    # Spark runs in local mode: one JVM on this PC with this many worker threads,
    # and a heap of this size (Spark's notation: 512m, 2g). Both stay small because
    # the PC also runs the collector, the dashboard and multi-gigabyte dbt builds.
    spark_cores: int = Field(default=2, ge=1, le=16)
    spark_driver_memory: str = Field(default="2g", pattern=r"^\d+[mg]$")
    # Bronze seals a day (stops looking at its raw folder) once the day is more
    # than this many days old; `ridequeues lakehouse bronze --reopen <day>` looks
    # again. At least 1, so the day the collector is still writing stays open.
    lakehouse_seal_after_days: int = Field(default=2, ge=1)
    # Live lakehouse runs work in a child process inside a Windows job object that
    # caps the memory the whole process tree commits (the JVM, the Python driver
    # and its workers): the tree measured with a 2g heap, 3,558 MB, plus a margin.
    # A child starts only while available RAM is at least the cap plus the reserve,
    # and stops at a unit boundary when it falls below the reserve; the parent then
    # waits, at most the pause limit in total, before starting the next one. The
    # child's CPU priority class is idle, or below normal if idle starves Spark.
    lakehouse_memory_limit: str = Field(default="4500m", pattern=r"^\d+[mg]$")
    lakehouse_ram_reserve: str = Field(default="2g", pattern=r"^\d+[mg]$")
    lakehouse_pause_limit_minutes: int = Field(default=30, ge=0)
    lakehouse_cpu: Literal["idle", "below_normal"] = "idle"

    @field_validator("api_base_url")
    @classmethod
    def validate_api_url(cls, value: str) -> str:
        if not value.startswith("https://"):
            raise ValueError("API base URL must use HTTPS")
        return value.rstrip("/")

    @field_validator("backup_azure_account_url")
    @classmethod
    def validate_backup_account_url(cls, value: str) -> str:
        value = value.strip().rstrip("/")
        if value and not value.startswith("https://"):
            raise ValueError("Backup storage account URL must use HTTPS")
        return value

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def warehouse_dir(self) -> Path:
        return self.data_dir / "warehouse"

    @property
    def warehouse_path(self) -> Path:
        return self.warehouse_dir / "parks.duckdb"

    @property
    def state_dir(self) -> Path:
        return self.data_dir / "state"

    @property
    def lakehouse_dir(self) -> Path:
        return self.data_dir / "lakehouse"

    def collector_user_agent(self) -> str:
        """A runnable demo needs no identity; live collection needs a real contact."""
        email = self.contact_email.strip()
        if not re.fullmatch(r"[^\s<>@]+@[^\s<>@]+\.[^\s<>@]+", email):
            raise ValueError("Set RQ_CONTACT_EMAIL to your real contact email before collecting")
        domain = email.rsplit("@", 1)[1].lower()
        local = email.split("@", 1)[0].lower()
        if (
            domain in {"example.com", "example.org", "example.net", "localhost"}
            or domain.endswith((".invalid", ".example", ".test"))
            or local in {"your-email", "your_email", "you", "changeme"}
        ):
            raise ValueError("RQ_CONTACT_EMAIL must be a real address, not a placeholder")
        return f"RideQueues/0.1 (theme-park wait analytics; contact: {email})"


def bytes_from(size: str) -> int:
    """The bytes in a size written in Spark's notation: ``512m`` is 512 MiB, ``2g`` 2 GiB."""
    match = re.fullmatch(r"(\d+)([mg])", size)
    if match is None:
        raise ValueError(f"{size!r} is not a size like 512m or 2g")
    number, unit = match.groups()
    return int(number) * (2**20 if unit == "m" else 2**30)


def load_park_ids(path: Path) -> list[int]:
    """Read `parks: [160, ...]` or objects with `id` and optional `enabled`."""
    with path.open(encoding="utf-8") as stream:
        document: Any = yaml.safe_load(stream)
    entries = document.get("parks") if isinstance(document, dict) else document
    if not isinstance(entries, list):
        raise ValueError(f"{path} must contain a parks list")
    ids: list[int] = []
    for entry in entries:
        if isinstance(entry, dict):
            if entry.get("enabled", True) is False:
                continue
            park_id = entry.get("id")
        else:
            park_id = entry
        if isinstance(park_id, bool) or not isinstance(park_id, int) or park_id <= 0:
            raise ValueError(f"Invalid park ID in {path}: {park_id!r}")
        if park_id not in ids:
            ids.append(park_id)
    if not ids:
        raise ValueError(f"No enabled parks configured in {path}")
    return ids
