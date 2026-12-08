"""Shared test helpers: requirement gates and cross-drive-safe fixture files.

Dedicated CI jobs set ``RQ_REQUIRE`` (for example ``demo`` or ``azure,azurite``)
so a missing dependency fails the job instead of producing a misleading skip.
"""

from __future__ import annotations

import errno
import importlib
import os
import shutil
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

REQUIRE_VARIABLE = "RQ_REQUIRE"


def required(feature: str) -> bool:
    """Return whether this run must exercise ``feature``."""
    names = os.environ.get(REQUIRE_VARIABLE, "")
    return feature in {name.strip() for name in names.split(",") if name.strip()}


def skip_unless_required(feature: str, reason: str) -> None:
    """Skip locally, but fail when the run declared ``feature`` required."""
    if required(feature):
        pytest.fail(f"{reason} ({REQUIRE_VARIABLE} includes {feature!r})", pytrace=False)
    pytest.skip(reason)


def import_or_skip(module: str, feature: str) -> ModuleType:
    """Import an optional dependency; a required one must import or fail."""
    if required(feature):
        return importlib.import_module(module)
    return pytest.importorskip(module)


def link_or_copy(source: Path, destination: Path) -> None:
    """Hard-link when possible; copy only when the destination is on another drive."""
    try:
        os.link(source, destination)
    except OSError as error:
        if error.errno != errno.EXDEV:
            raise
        shutil.copy2(source, destination)


def make_link(target: Path, link: Path) -> None:
    """Link a directory: a junction (a reparse point) on Windows, a symlink elsewhere."""
    if os.name == "nt":
        import _winapi

        _winapi.CreateJunction(str(target), str(link))
    else:
        link.symlink_to(target, target_is_directory=True)


def build_stubs(dbt: Callable[..., None] | None = None) -> dict[str, Callable[..., Any]]:
    """Stand-ins for build_warehouse's slow steps, keyed by name in ridequeues.warehouse.

    With them a build still takes writer.lock, writes its status, cleans up after an
    interrupted build, publishes versions/ and current.json and prunes, in under a second:
    no dbt, no raw files, no forecasts. Apply each with
    monkeypatch.setattr(warehouse, name, stub), or setattr in a child process.
    ``dbt`` replaces the no-op dbt step, for example with one that sleeps.
    """
    import duckdb

    def register(candidate: Path, settings: object) -> dict[str, int]:
        with duckdb.connect(str(candidate)) as connection:
            connection.execute(
                "CREATE OR REPLACE TABLE warehouse_timezone_changes (park_id BIGINT)"
            )
            connection.execute("CREATE OR REPLACE TABLE raw_ride_overrides_delta (park_id BIGINT)")
            connection.execute(
                "CREATE OR REPLACE TABLE warehouse_ingestion_stats AS "
                "SELECT 0::BIGINT AS files_loaded, 0::BIGINT AS raw_rows_loaded"
            )
        return {"wait_times": 0}

    def fingerprint(settings: object) -> str:
        return "stub"

    def no_op(*args: object, **kwargs: object) -> None:
        return None

    return {
        "_build_fingerprint": fingerprint,
        "_register_raw": register,
        "_run_dbt": dbt or no_op,
        "refresh_forecasts": no_op,
    }
