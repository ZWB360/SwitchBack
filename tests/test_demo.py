from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from ridequeues.config import Settings
from ridequeues.demo import generate_demo


def test_demo_is_explicit_reproducible_and_immutable(tmp_path: Path) -> None:
    settings = Settings(data_dir=tmp_path, is_demo=True)
    anchor = datetime(2026, 9, 9, 14, tzinfo=UTC)
    result = generate_demo(settings, days=2, park_ids=(160,), ride_limit=3, end_at=anchor)
    assert result["is_demo"] is True
    assert result["ride_count"] == 3
    files = {path: path.read_bytes() for path in settings.raw_dir.glob("**/*.parquet")}
    assert generate_demo(settings, days=2, park_ids=(160,), ride_limit=3, end_at=anchor) == result
    assert all(path.read_bytes() == body for path, body in files.items())
    with duckdb.connect() as db:
        path = str(settings.raw_dir / "wait_times/**/*.parquet")
        total, synthetic, first_at, last_at = db.execute(
            "select count(*), bool_and(is_demo), min(observed_at), max(observed_at) from read_parquet(?, hive_partitioning=false)",
            [path],
        ).fetchone()
        assert total == result["raw_rows"]
        assert synthetic is True
        assert first_at.tzinfo is not None
        assert last_at <= anchor
        distinct = db.execute(
            "select count(*) from (select distinct ride_id, source_updated_at from read_parquet(?, hive_partitioning=false))",
            [path],
        ).fetchone()[0]
        assert distinct < total


def test_demo_cannot_land_into_live_dataset(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="is_demo"):
        generate_demo(Settings(data_dir=tmp_path, is_demo=False))


def test_demo_refuses_existing_raw_history(tmp_path: Path) -> None:
    (tmp_path / "raw/wait_times/park_id=160").mkdir(parents=True)
    with pytest.raises(ValueError, match="Data already exists"):
        generate_demo(Settings(data_dir=tmp_path, is_demo=True))
