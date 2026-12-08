"""Exercise 4's raw park catalogue, laid out as module 3 lays out its lakehouse.

The table and checkpoint are module 3's own paths (layout.py:82-97):
<d>/lakehouse/bronze/parks and <d>/lakehouse/_ckpt/b/parks/all, beside <d>/raw, so
the answer key can call module 3, which derives every path from Settings. Expected
values come from pyarrow and the file system, never from Spark.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow.parquet as pq

from ridequeues.config import Settings
from ridequeues.ingestion.storage import initialize_raw, write_parks

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DAYS = (datetime(2026, 10, 15, 12, tzinfo=UTC), datetime(2026, 10, 16, 12, tzinfo=UTC))


@dataclass(frozen=True)
class Lake:
    settings: Settings
    raw: Path
    table: Path
    checkpoint: Path


def make_lake(folder: Path) -> Lake:
    """Two days of park catalogues, plus a file with no rows and the files rule 1 skips."""
    settings = Settings(_env_file=None, data_dir=folder, is_demo=True)
    for index, day in enumerate(DAYS):
        land(settings, day, [1, 2, 3 + index], f"cat{index}")
    land(settings, DAYS[0] + timedelta(hours=1), [], "empty")
    initialize_raw(settings)  # raw/parks/_schema.parquet, hidden
    first_day = settings.raw_dir / "parks" / f"dt={DAYS[0]:%Y-%m-%d}"
    (first_day / "notes.txt").write_text("not a Parquet file", encoding="utf-8")
    (first_day / ".x.tmp").write_bytes(b"a writer's temporary file")
    lakehouse = folder / "lakehouse"
    return Lake(
        settings,
        settings.raw_dir,
        lakehouse / "bronze" / "parks",
        lakehouse / "_ckpt" / "b" / "parks" / "all",
    )


def land(settings: Settings, at: datetime, parks: list[int], cycle: str) -> Path:
    """One catalogue file, written by the collector's own writer."""
    rows = [
        {
            "park_id": park,
            "name": f"Park {park}",
            "operator": "Fixture",
            "operator_id": 1,
            "country": "Fixture",
            "continent": "Fixture",
            "lat": 1.0,
            "lon": 1.0,
            "timezone": "UTC",
            "observed_at": at,
            "is_demo": True,
        }
        for park in parks
    ]
    return write_parks(rows, settings, at, cycle)


def raw_files(raw: Path) -> list[Path]:
    found = (raw / "parks").glob("dt=*/*.parquet")
    return sorted(path for path in found if not path.name.startswith((".", "_")))


def raw_rows_per_file(raw: Path) -> dict[str, int]:
    """Each raw file with rows, by its path relative to raw: pyarrow's count."""
    counts = {
        p.relative_to(raw).as_posix(): pq.ParquetFile(p).metadata.num_rows for p in raw_files(raw)
    }
    return {name: rows for name, rows in counts.items() if rows}


def table_rows_per_file(spark: SparkSession, table: Path) -> dict[str, int]:
    frame = spark.read.format("delta").load(table.resolve().as_posix())
    return {
        row["_source_file"]: int(row["count"])
        for row in frame.groupBy("_source_file").count().collect()
    }
