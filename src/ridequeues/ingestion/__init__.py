"""Typed API collection and immutable raw data landing."""

from ridequeues.ingestion.collector import CollectionCycle, ParkResult, collect_cycle
from ridequeues.ingestion.parsing import parse_parks, parse_wait_times
from ridequeues.ingestion.storage import (
    COLLECTION_LOG_SCHEMA,
    PARKS_SCHEMA,
    WAIT_TIMES_SCHEMA,
    initialize_raw,
    write_collection_log,
    write_parks,
    write_wait_times,
)

__all__ = [
    "COLLECTION_LOG_SCHEMA",
    "PARKS_SCHEMA",
    "WAIT_TIMES_SCHEMA",
    "CollectionCycle",
    "ParkResult",
    "collect_cycle",
    "initialize_raw",
    "parse_parks",
    "parse_wait_times",
    "write_collection_log",
    "write_parks",
    "write_wait_times",
]
