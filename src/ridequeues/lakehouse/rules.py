"""The exact rules silver follows so that Spark gives the same results as dbt's DuckDB.

dbt builds the warehouse in DuckDB; silver rebuilds the same tables in Spark.
The two engines agree on most SQL, but not on everything, and where they differ
a query runs in both and quietly returns other values. The spec's reviews found
about a dozen such places (spec Section 5, "Exact-semantics rules"). Each
function here reproduces one DuckDB behavior in Spark and says which; silver's
tables are built from them, and ``tests/test_lakehouse_rules.py`` pins each one.

The functions return Spark *Columns*: expressions such as ``F.col("a") + 1`` that
describe a computation without running it. Spark runs them only when an
*action* (writing a table, collecting rows) needs the result, so a helper costs
nothing until then and can serve any number of queries.

Every function assumes the session time zone is UTC, as ``spark.get_spark``
makes sure: Spark turns timestamps into text, and into the zone-less wall times
the local fields start from, in the session time zone.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import yaml

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

# The local fields of stg_wait_times, in dbt's column order; silver's types for
# them follow spec Section 3 (dbt's TIME becomes HH:mm:ss.SSSSSS text).
LOCAL_COLUMNS = (
    "local_time",
    "observed_at_local",
    "local_date",
    "day_of_week",
    "hour_of_day",
    "slot_index",
)
# The temporary local wall time every local field is derived from, then dropped.
LOCAL_VALUE = "_local_value"
# stg_wait_times writes this in its SQL: a source more than 5 minutes ahead is stale.
AHEAD_MINUTES = 5
# Time-zone names Java reads as a fixed offset rather than a region: a leading
# sign (+05:30), Z, UT, or an offset after GMT, UTC or UT (GMT+5, UTC+05:30).
# Region names, even one with a sign inside such as Etc/GMT+5, do not match.
OFFSET_ZONE = r"^(?:[+-]|Z$|UT$|(?:GMT|UTC|UT)[+-])"


def order_nulls_last(*specs: str) -> list[Column]:
    """Sort keys that put NULLs last in both directions, as DuckDB does (rule 1).

    Each spec is a column name for ascending order or ``-name`` for descending,
    so ``order_nulls_last("observed_at", "-source_updated_at", "ride_name")`` is
    dbt's ``order by observed_at, source_updated_at desc, ride_name``. Spark's own
    default puts NULLs first when ascending, so a NULL would win a tie-break.
    Strings compare byte by byte in both engines (Spark 4's default collation,
    ``UTF8_BINARY``; rule 10), so ``"B"`` sorts before ``"a"``.
    """
    from pyspark.sql import functions as F

    keys = []
    for spec in specs:
        name = spec.removeprefix("-")
        if not name:
            raise ValueError(f"Sort spec {spec!r} names no column")
        column = F.col(name)
        keys.append(column.desc_nulls_last() if spec.startswith("-") else column.asc_nulls_last())
    return keys


def minutes_between(start: Column | str, end: Column | str) -> Column:
    """dbt's ``minutes_between``: second boundaries from ``start`` to ``end``, over 60 (rule 2).

    DuckDB's ``datediff('second', a, b)`` counts the second boundaries crossed,
    so 10:00:00.9 to 10:00:01.1 is one second. Spark's ``timestampdiff`` and
    ``datediff(unit, ...)`` measure the time elapsed (zero seconds there), so
    silver never uses them. ``unix_seconds`` drops the fraction (rounding down),
    and the difference of two of them is DuckDB's boundary count. Dividing by
    the Python float 60.0 keeps a DOUBLE, as DuckDB's ``/ 60.0`` does; the same
    division written in Spark SQL text would give a DECIMAL. NULL gives NULL.
    """
    from pyspark.sql import functions as F

    return (F.unix_seconds(_column(end)) - F.unix_seconds(_column(start))) / 60.0


def ts_key_text(ts: Column | str) -> Column:
    """A timestamp as DuckDB writes it in a key, such as ``2026-09-09 10:00:00.12+00`` (rule 3).

    DuckDB's text of a TIMESTAMPTZ trims the trailing zeros of the fraction and
    ends with the session's offset, ``+00`` in UTC. Spark's string cast trims the
    same way but writes no offset, so ``+00`` is added. NULL gives NULL, as
    DuckDB's ``||`` does.
    """
    from pyspark.sql import functions as F

    return F.concat(_column(ts).cast("string"), F.lit("+00"))


def iso_offset_suffix(minutes: Column | str) -> Column:
    """An offset in minutes as ``+HH:MM`` or ``-HH:MM``: dbt's ``utc_offset_suffix`` (rule 8).

    Zero is ``+00:00``, and offsets such as ``+05:30`` keep their minutes. The
    hours are ``floor(|minutes| / 60)``, as in dbt (rule 9): DuckDB rounds when
    it turns a DOUBLE into an integer and Spark truncates, so 90 minutes would
    be 2 hours in one and 1 in the other without the floor. NULL gives NULL.
    """
    from pyspark.sql import functions as F

    offset = _column(minutes)
    sign = F.when(offset < 0, F.lit("-")).otherwise(F.lit("+"))
    hours = F.floor(F.abs(offset) / 60).cast("int").cast("string")
    rest = (F.abs(offset) % 60).cast("int").cast("string")
    return F.concat(sign, F.lpad(hours, 2, "0"), F.lit(":"), F.lpad(rest, 2, "0"))


def checked_zone(zone: Column | str) -> Column:
    """``zone``, or a query failure naming it when it is a fixed offset (rule 11).

    DuckDB's ``timezone()`` takes region names (``Asia/Kolkata``, ``UTC``,
    ``EST5EDT``) and stops dbt's build with "Unknown TimeZone" at ``+05:30``,
    ``Z``, ``UT`` or ``GMT+5``. Java accepts all of those as offsets, so silver
    stops the same way. ``UTC+05:30`` is refused too: DuckDB accepts it but
    drops the minutes (+05:00) while Java keeps them, and a refusal is better
    than a silent difference (spec decision D17). A name neither engine knows
    (``America/New_Yrok``) already fails in Spark, as ``INVALID_TIMEZONE``.
    """
    from pyspark.sql import functions as F

    name = _column(zone)
    message = F.concat(
        F.lit("Unknown TimeZone '"),
        name,
        F.lit(
            "': silver, like dbt's DuckDB, takes time zone region names such as "
            "'Asia/Kolkata', not fixed offsets"
        ),
    )
    return F.when(name.rlike(OFFSET_ZONE), F.raise_error(message)).otherwise(name)


def local_fields(frame: DataFrame, ts_col: str, tz_col: Column | str) -> DataFrame:
    """``frame`` plus the local fields of instant ``ts_col`` in time zone ``tz_col`` (rule 4).

    The local wall time is computed once, into a temporary naive (zone-less)
    value: ``convert_timezone('UTC', tz, cast(ts as timestamp_ntz))``, Spark's
    twin of DuckDB's ``timezone(tz, ts)``. Every field is derived from that value
    in one step, then it is dropped. This matters: in stg_wait_times each local
    field reads the naive ``local_time`` of the FROM clause, not the TIME the
    same SELECT has just named ``local_time``, and a chain of ``withColumn``
    calls that wrote the text first and took the date from it would get wrong
    dates. The fields, in dbt's order:

    - ``local_time``: ``HH:mm:ss.SSSSSS`` text, silver's form of dbt's TIME
    - ``observed_at_local``: ``yyyy-MM-ddTHH:mm:ss.SSSSSS`` and the offset (rule 8)
    - ``local_date``, and ``day_of_week``: ISO, Monday 1 to Sunday 7 (rule 5;
      Spark's ``dayofweek`` starts at Sunday)
    - ``hour_of_day``, and ``slot_index``: the quarter hour of the day, 0 to 95,
      with dbt's ``floor`` (rule 9)

    A zone that names a fixed offset fails the query (``checked_zone``).
    """
    from pyspark.sql import functions as F

    instant = F.col(ts_col)
    local = F.col(LOCAL_VALUE)
    naive = F.convert_timezone(F.lit("UTC"), checked_zone(tz_col), instant.cast("timestamp_ntz"))
    # dbt's offset is datediff('minute', UTC wall time, local wall time): the
    # minute boundaries between the two, which share their seconds, so it is
    # the zone's offset at that instant. Cast to a timestamp in the UTC session,
    # the local wall time reads as an instant that many minutes away.
    offset = F.floor(F.unix_seconds(local.cast("timestamp")) / 60) - F.floor(
        F.unix_seconds(instant) / 60
    )
    fields = {
        "local_time": F.date_format(local, "HH:mm:ss.SSSSSS"),
        "observed_at_local": F.concat(
            F.date_format(local, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"), iso_offset_suffix(offset)
        ),
        "local_date": local.cast("date"),
        "day_of_week": F.extract(F.lit("DAYOFWEEK_ISO"), local).cast("int"),
        "hour_of_day": F.hour(local).cast("int"),
        "slot_index": (F.hour(local) * 4 + F.floor(F.minute(local) / 15)).cast("int"),
    }
    # withColumns adds all the fields at once, each computed from the frame
    # before it, so none can read another's result.
    return frame.withColumn(LOCAL_VALUE, naive).withColumns(fields).drop(LOCAL_VALUE)


def is_stale(age_minutes: Column | str, stale_after_minutes: float) -> Column:
    """dbt's ``is_stale``: older than ``stale_after_minutes``, or over 5 minutes ahead (rule 6).

    ``coalesce(..., true)``: a source without a time (a NULL age) counts as stale.
    ``stale_after_minutes`` comes from Settings, as the warehouse passes it to dbt.
    """
    from pyspark.sql import functions as F

    age = _column(age_minutes)
    late = age > F.lit(stale_after_minutes)
    ahead = age < F.lit(-AHEAD_MINUTES)
    return F.coalesce(late | ahead, F.lit(True))


def is_outlier(wait_minutes: Column | str, max_wait_minutes: float) -> Column:
    """dbt's ``is_outlier``: a wait below 0 or above ``max_wait_minutes``; never NULL (rule 6)."""
    from pyspark.sql import functions as F

    wait = _column(wait_minutes)
    return F.coalesce((wait < F.lit(0)) | (wait > F.lit(max_wait_minutes)), F.lit(False))


def is_unknown(
    wait_minutes: Column | str, is_open: Column | str, source_updated_at: Column | str
) -> Column:
    """dbt's ``is_unknown``: the wait, the open state or the source time is missing (rule 6).

    ``IS NULL`` is never NULL itself, so dbt needs no coalesce here.
    """
    return (
        _column(wait_minutes).isNull()
        | _column(is_open).isNull()
        | _column(source_updated_at).isNull()
    )


def dbt_var(name: str) -> Any:
    """A variable from the ``vars`` of the dbt project the warehouse is built with.

    The warehouse passes some variables to dbt from Settings (such as
    ``stale_after_minutes``); dbt takes the rest from ``dbt_project.yml``, such
    as ``max_wait_minutes``, and silver reads the same file so both use one
    value. The project is found as the warehouse build finds it
    (``RQ_DBT_PROJECT_DIR`` first). Raises ``KeyError`` for a variable the file
    does not set.
    """
    from ridequeues.warehouse import _project_dir  # the lookup dbt's own runs use

    path = _project_dir() / "dbt_project.yml"
    project = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    variables = project.get("vars") or {}
    if name not in variables:
        raise KeyError(f"{path} sets no dbt var {name!r}")
    return variables[name]


def _column(column: Column | str) -> Column:
    from pyspark.sql import functions as F

    return F.col(column) if isinstance(column, str) else column
