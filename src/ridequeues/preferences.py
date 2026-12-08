"""Validated, dataset-local user preferences with atomic updates and audit history."""

from __future__ import annotations

import json
import os
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal
from uuid import uuid4

from filelock import FileLock
from pydantic import BaseModel, Field, model_validator


class WatchRule(BaseModel):
    rule_id: str = Field(default_factory=lambda: uuid4().hex)
    park_id: int = Field(gt=0)
    ride_id: int = Field(gt=0)
    kind: Literal["wait_below", "reopened"]
    threshold_minutes: int | None = Field(default=None, ge=0, le=600)
    enabled: bool = True

    @model_validator(mode="after")
    def validate_threshold(self) -> WatchRule:
        if self.kind == "wait_below" and self.threshold_minutes is None:
            raise ValueError("A wait threshold is required")
        return self


class UserPreferences(BaseModel):
    favorite_parks: list[int] = Field(default_factory=list)
    favorite_rides: dict[str, list[int]] = Field(default_factory=dict)
    refresh_seconds: Literal[0, 30, 60, 300] = 0
    watch_rules: list[WatchRule] = Field(default_factory=list)
    watch_state: dict[str, dict[str, Any]] = Field(default_factory=dict)
    notifications: list[dict[str, Any]] = Field(default_factory=list)
    plans: list[dict[str, Any]] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_identifiers(self) -> UserPreferences:
        if any(value <= 0 for value in self.favorite_parks):
            raise ValueError("Favorite park IDs must be positive")
        for park_id, ride_ids in self.favorite_rides.items():
            if not park_id.isdigit() or int(park_id) <= 0 or any(value <= 0 for value in ride_ids):
                raise ValueError("Favorite ride IDs and park IDs must be positive")
        self.favorite_parks = sorted(set(self.favorite_parks))
        self.favorite_rides = {
            key: sorted(set(value)) for key, value in self.favorite_rides.items()
        }
        self.notifications = self.notifications[-100:]
        self.plans = self.plans[-30:]
        return self


class PreferenceStore:
    """Each dataset has its own preferences; profiles are keys, never file paths."""

    def __init__(self, data_dir: Path) -> None:
        self.directory = data_dir / "state"
        self.path = self.directory / "preferences.json"

    @staticmethod
    def profile_key(value: str) -> str:
        value = value.strip().lower()
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,39}", value):
            raise ValueError("Use 1–40 letters, numbers, underscores, or hyphens for a profile")
        return value

    def _read(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"schema_version": 1, "profiles": {}, "audit": []}
        document: dict[str, Any] = json.loads(self.path.read_text(encoding="utf-8"))
        if (
            not isinstance(document, dict)
            or document.get("schema_version") != 1
            or not isinstance(document.get("profiles"), dict)
        ):
            raise ValueError("Unsupported preference file; restore a valid preference backup")
        return document

    def profiles(self) -> list[str]:
        return sorted({"default", *self._snapshot()["profiles"]})

    def _snapshot(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"schema_version": 1, "profiles": {}, "audit": []}
        # Readers share the writer lock so Windows can atomically replace the
        # document without colliding with an open reader handle.
        with FileLock(str(self.path.with_suffix(".lock")), timeout=10):
            return self._read()

    def get(self, profile: str = "default") -> UserPreferences:
        key = self.profile_key(profile)
        return UserPreferences.model_validate(self._snapshot()["profiles"].get(key, {}))

    def update(
        self, profile: str, changes: dict[str, Any], action: str = "preferences.updated"
    ) -> UserPreferences:
        key = self.profile_key(profile)
        unknown = set(changes) - set(UserPreferences.model_fields)
        if unknown:
            raise ValueError(f"Unsupported preference fields: {', '.join(sorted(unknown))}")
        self.directory.mkdir(parents=True, exist_ok=True)
        with FileLock(str(self.path.with_suffix(".lock")), timeout=10):
            document = self._read()
            previous = UserPreferences.model_validate(document["profiles"].get(key, {}))
            updated = UserPreferences.model_validate({**previous.model_dump(), **changes})
            document["profiles"][key] = updated.model_dump(mode="json")
            audit = document.setdefault("audit", [])
            audit.append(
                {
                    "at": datetime.now(UTC).isoformat(),
                    "profile": key,
                    "action": action,
                    "fields": sorted(changes),
                }
            )
            document["audit"] = audit[-1000:]
            handle, temporary = tempfile.mkstemp(
                prefix="preferences-", suffix=".json", dir=self.directory
            )
            try:
                with os.fdopen(handle, "w", encoding="utf-8") as stream:
                    json.dump(document, stream, indent=2, ensure_ascii=False)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, self.path)
            finally:
                if Path(temporary).exists():
                    Path(temporary).unlink()
            return updated

    def audit(self) -> list[dict[str, Any]]:
        return list(self._snapshot().get("audit", []))
