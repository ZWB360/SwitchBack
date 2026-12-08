"""Shared pytest fixtures, including the one Spark session every Spark test uses.

Starting Spark launches a Java virtual machine (JVM) that takes seconds to start
and keeps its memory and Java options for the life of the Python process. So the
whole test run shares one session; a test that needs different SQL settings uses
``spark.newSession()``, which shares the JVM but has its own SQL configuration.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from support import import_or_skip

from ridequeues.config import Settings

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    """One Spark session for the whole run, built by the lakehouse's own factory."""
    import_or_skip("pyspark", "spark")
    from ridequeues.lakehouse import duckdb_delta, jars
    from ridequeues.lakehouse.spark import get_spark

    settings = Settings(_env_file=None, data_dir=tmp_path_factory.mktemp("lh"))
    # Jobs never download (spec Section 2), so this fixture does what
    # `ridequeues lakehouse setup` does: the first run on a machine (or a CI
    # runner) fetches and verifies the pinned jars, and DuckDB's delta
    # extension, which `check` and the equivalence comparison only load.
    jars.ensure_jars(settings.spark_jars_dir, windows=os.name == "nt")
    duckdb_delta.install()
    session = get_spark(settings)
    yield session
    session.stop()


@pytest.fixture
def lakehouse_settings(tmp_path: Path) -> Settings:
    """Settings whose data directory is this test's own temporary folder."""
    return Settings(_env_file=None, data_dir=tmp_path)
