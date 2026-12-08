"""DuckDB's ``delta`` extension: installed once by ``lakehouse setup``, then only loaded.

DuckDB keeps optional features in *extensions*: files it downloads from its own
repository into a per-user folder (``~/.duckdb/extensions/<DuckDB version>/<platform>``).
The ``delta`` extension adds ``delta_scan``, which reads a Delta table without Spark.
Like the jars (spec Section 2), it is fetched by ``setup`` alone. ``lakehouse check``
and the equivalence comparison only load it, with DuckDB's automatic installs
turned off, so they never download and work offline after setup.
"""

from __future__ import annotations

import duckdb

EXTENSION = "delta"


class DeltaExtensionMissing(RuntimeError):
    """DuckDB's delta extension is not installed; ``ridequeues lakehouse setup`` installs it."""


def install() -> str:
    """Download the extension unless it is installed already; return its version.

    ``INSTALL`` does nothing when the extension is there. The version is the
    extension's own (a commit of DuckDB's delta repository), for this DuckDB.
    """
    with duckdb.connect() as db:
        try:
            db.execute(f"INSTALL {EXTENSION}")
        except duckdb.Error as error:
            raise RuntimeError(
                f"Could not install DuckDB's {EXTENSION} extension (it is downloaded from "
                f"DuckDB's repository): {error}"
            ) from error
        load(db)
        row = db.execute(
            "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = ?",
            [EXTENSION],
        ).fetchone()
    return "unknown" if row is None or row[0] is None else str(row[0])


def load(db: duckdb.DuckDBPyConnection) -> None:
    """Load the extension ``setup`` installed into ``db``, never downloading it.

    By default DuckDB installs a known extension the first time a query needs
    it; that is turned off for this connection first.
    """
    db.execute("SET autoinstall_known_extensions = false")
    try:
        db.execute(f"LOAD {EXTENSION}")
    except duckdb.Error as error:
        raise DeltaExtensionMissing(
            f"DuckDB {duckdb.__version__} has no {EXTENSION} extension installed ({error}); "
            "run `ridequeues lakehouse setup` once, which downloads it"
        ) from error
