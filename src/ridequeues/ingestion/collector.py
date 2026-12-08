"""Polite independent park collection, daily catalogue caching, and audit logs."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import random
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import httpx
from filelock import FileLock

from ridequeues.config import Settings
from ridequeues.ingestion.parsing import as_utc, parse_parks, parse_wait_times
from ridequeues.ingestion.storage import (
    initialize_raw,
    write_collection_log,
    write_evidence,
    write_parks,
    write_wait_times,
)

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class ParkResult:
    cycle_id: str
    park_id: int
    observed_at: datetime
    http_status: int | None
    ride_count: int
    duration_ms: float
    error: str | None
    is_demo: bool = False
    snapshot_path: str | None = None

    @property
    def success(self) -> bool:
        """True only when both the snapshot and its audit row were published."""
        return self.error is None

    @property
    def snapshot_written(self) -> bool:
        return self.snapshot_path is not None


@dataclass(frozen=True)
class CollectionCycle:
    cycle_id: str
    park_results: list[ParkResult]
    catalogue_error: str | None = None
    expected_parks: int = 0

    @property
    def successes(self) -> int:
        return sum(result.success for result in self.park_results)

    @property
    def failures(self) -> int:
        return len(self.park_results) - self.successes

    @property
    def ride_count(self) -> int:
        return sum(result.ride_count for result in self.park_results)

    @property
    def snapshots_written(self) -> int:
        """Includes durable snapshots whose separate audit publication failed."""
        return sum(result.snapshot_written for result in self.park_results)

    @property
    def all_failed(self) -> bool:
        return bool(self.park_results) and self.successes == 0


@dataclass(frozen=True)
class ReceivedResponse:
    response: httpx.Response
    observed_at: datetime


class CollectionRequestError(Exception):
    def __init__(self, message: str, http_status: int | None, observed_at: datetime) -> None:
        super().__init__(message)
        self.http_status = http_status
        self.observed_at = observed_at


def _replace_state(path: Path, value: dict[str, Any]) -> None:
    """Mutable operational state is separate from immutable raw evidence."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def pace_request(settings: Settings) -> None:
    """Serialize request starts across processes sharing this data directory."""
    settings.state_dir.mkdir(parents=True, exist_ok=True)
    state = settings.state_dir / "request_pacing.json"
    with FileLock(str(settings.state_dir / "request_pacing.lock"), timeout=120):
        last_started = 0.0
        if state.exists():
            try:
                last_started = float(json.loads(state.read_text(encoding="utf-8"))["started"])
            except (ValueError, TypeError, KeyError):
                # A damaged pacing state must still incur the normal delay.
                last_started = time.time()
        # Cap a clock rollback to one configured pause, never hours of sleep.
        delay = min(
            settings.request_delay_seconds,
            max(0.0, last_started + settings.request_delay_seconds - time.time()),
        )
        if delay:
            time.sleep(delay)
        _replace_state(state, {"started": time.time()})


def retry_after_seconds(value: str | None, now: datetime) -> float | None:
    if value is None:
        return None
    try:
        seconds = float(value)
        if seconds >= 0 and seconds < float("inf"):
            return seconds
    except ValueError:
        pass
    try:
        timestamp = parsedate_to_datetime(value)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=UTC)
        return max(0, (timestamp.astimezone(UTC) - as_utc(now)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


def _request(
    client: httpx.Client,
    settings: Settings,
    url: str,
    user_agent: str,
    cycle_id: str,
    park_id: int | None,
) -> ReceivedResponse:
    started = time.monotonic()
    for attempt in range(settings.max_retries + 1):
        pace_request(settings)
        requested_at = datetime.now(UTC)
        http_status: int | None = None
        retry_after: float | None = None
        try:
            response = client.get(
                url,
                headers={"User-Agent": user_agent, "Accept": "application/json"},
                timeout=settings.request_timeout_seconds,
                follow_redirects=False,
            )
            observed_at = datetime.now(UTC)
            http_status = response.status_code
            try:
                write_evidence(
                    response.content,
                    {
                        "url": url,
                        "cycle_id": cycle_id,
                        "park_id": park_id,
                        "attempt": attempt + 1,
                        "requested_at": requested_at.isoformat(),
                        "observed_at": observed_at.isoformat(),
                        "http_status": http_status,
                        "headers": dict(response.headers),
                        "sha256": hashlib.sha256(response.content).hexdigest(),
                    },
                    settings,
                    observed_at,
                    cycle_id,
                    park_id,
                )
            except Exception as exc:
                # Preserve known receipt details even if local evidence storage fails.
                raise CollectionRequestError(
                    f"Response evidence write failed: {exc}", http_status, observed_at
                ) from exc
            if 200 <= http_status < 300:
                return ReceivedResponse(response, observed_at)
            retryable = http_status == 429 or 500 <= http_status < 600
            message = f"HTTP {http_status} from {url}"
            if http_status in {429, 503}:
                retry_after = retry_after_seconds(response.headers.get("Retry-After"), observed_at)
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            observed_at = datetime.now(UTC)
            retryable = True
            message = f"{type(exc).__name__}: {exc}"
        except httpx.RequestError as exc:
            raise CollectionRequestError(
                f"{type(exc).__name__}: {exc}", None, datetime.now(UTC)
            ) from exc

        if not retryable or attempt == settings.max_retries:
            raise CollectionRequestError(message, http_status, observed_at)
        backoff = retry_after if retry_after is not None else 2.0**attempt + random.uniform(0, 0.5)
        remaining = settings.retry_budget_seconds - (time.monotonic() - started)
        if backoff + settings.request_delay_seconds > remaining:
            raise CollectionRequestError(
                f"{message}; retry deferred (Retry-After/backoff exceeds retry budget)",
                http_status,
                observed_at,
            )
        time.sleep(backoff)
    raise AssertionError("Unreachable retry loop")


def _refresh_catalogue(
    client: httpx.Client,
    settings: Settings,
    user_agent: str,
    cycle_id: str,
) -> None:
    """Use one shared daily cache, only advancing it after successful raw landing."""
    from ridequeues.registry import sync_catalogue

    settings.state_dir.mkdir(parents=True, exist_ok=True)
    cache_path = settings.state_dir / "catalogue.json"
    with FileLock(str(settings.state_dir / "catalogue.lock"), timeout=180):
        if cache_path.exists():
            try:
                cache = json.loads(cache_path.read_text(encoding="utf-8"))
                cached_at = as_utc(datetime.fromisoformat(cache["observed_at"]))
                age = (datetime.now(UTC) - cached_at).total_seconds()
                if (
                    0
                    <= age
                    < min(settings.catalogue_max_age_hours, settings.registry_refresh_hours) * 3600
                ):
                    parse_parks(cache["payload"], cached_at)
                    sync_catalogue(settings, cache["payload"], cached_at)
                    return
            except (ValueError, TypeError, KeyError):
                LOGGER.warning("Ignoring invalid catalogue cache; fetching fresh catalogue")
        received = _request(
            client, settings, f"{settings.api_base_url}/parks.json", user_agent, cycle_id, None
        )
        payload = received.response.json()
        rows = parse_parks(payload, received.observed_at)
        write_parks(rows, settings, received.observed_at, cycle_id)
        sync_catalogue(settings, payload, received.observed_at)
        _replace_state(
            cache_path, {"observed_at": received.observed_at.isoformat(), "payload": payload}
        )


def collect_cycle(settings: Settings, client: httpx.Client | None = None) -> CollectionCycle:
    """Fetch each selected park once, isolating failures and retaining each response."""
    if settings.is_demo or (settings.data_dir / "demo.json").exists():
        raise ValueError(
            "Live collection requires RQ_IS_DEMO=false and a separate live data directory"
        )
    from ridequeues.ingestion.contracts import initialize_optional_raw
    from ridequeues.registry import record_cycle, selected_park_ids

    user_agent = settings.collector_user_agent()
    initialize_raw(settings)
    initialize_optional_raw(settings)
    cycle_id = uuid.uuid4().hex
    owns_client = client is None
    active_client = client if client is not None else httpx.Client()
    results: list[ParkResult] = []
    catalogue_error: str | None = None
    park_ids: list[int] = []
    completed = False

    def heartbeat(event: str, status: str, active_park_id: int | None = None) -> None:
        try:
            record_cycle(
                settings,
                {
                    "cycle_id": cycle_id,
                    "event": event,
                    "status": status,
                    "expected_parks": len(park_ids),
                    "attempted_parks": len(results),
                    "successful_parks": sum(result.success for result in results),
                    "failed_parks": sum(not result.success for result in results),
                    "active_park_id": active_park_id,
                    "expected_park_ids": park_ids,
                },
            )
        except Exception:
            LOGGER.exception("Cycle heartbeat could not be written; collection continues")

    try:
        try:
            _refresh_catalogue(active_client, settings, user_agent, cycle_id)
        except Exception as exc:
            catalogue_error = f"{type(exc).__name__}: {exc}"
            LOGGER.warning(
                "Catalogue refresh failed; park collection continues: %s", catalogue_error
            )

        park_ids = selected_park_ids(settings)
        heartbeat("cycle_started", "running")

        for park_id in park_ids:
            heartbeat("park_started", "running", park_id)
            started = time.perf_counter()
            observed_at = datetime.now(UTC)
            http_status = None
            ride_count = 0
            error: str | None = None
            snapshot_path: str | None = None
            try:
                received = _request(
                    active_client,
                    settings,
                    f"{settings.api_base_url}/parks/{park_id}/queue_times.json",
                    user_agent,
                    cycle_id,
                    park_id,
                )
                observed_at, http_status = received.observed_at, received.response.status_code
                rows = parse_wait_times(received.response.json(), park_id, observed_at, cycle_id)
                snapshot_path = str(
                    write_wait_times(rows, settings, park_id, observed_at, cycle_id)
                )
                ride_count = len(rows)
            except Exception as exc:
                if isinstance(exc, CollectionRequestError):
                    observed_at, http_status = exc.observed_at, exc.http_status
                error = f"{type(exc).__name__}: {exc}"
            result = ParkResult(
                cycle_id=cycle_id,
                park_id=park_id,
                observed_at=observed_at,
                http_status=http_status,
                ride_count=ride_count,
                duration_ms=(time.perf_counter() - started) * 1000,
                error=error,
                snapshot_path=snapshot_path,
            )
            # Disk failures are reported per park too; unaffected parks still run.
            try:
                write_collection_log([asdict(result)], settings, park_id, observed_at, cycle_id)
            except Exception as exc:
                result = ParkResult(
                    **{
                        **asdict(result),
                        "error": f"{error + '; ' if error else ''}Audit log write failed: {exc}",
                    }
                )
            record = json.dumps(asdict(result), default=str, ensure_ascii=False)
            # Successful results are already durable in raw/collection_log. Errors, including
            # a failed audit write (then the log is the only record), stay visible.
            if result.error:
                LOGGER.warning(record)
            else:
                LOGGER.debug(record)
            results.append(result)
            heartbeat("park_finished", "running")
        completed = True
    finally:
        state = "complete" if all(result.success for result in results) else "partial_failure"
        if results and all(not result.success for result in results):
            state = "failed"
        if not completed:
            state = "interrupted"
        heartbeat("cycle_finished", state)
        if owns_client:
            active_client.close()
    return CollectionCycle(cycle_id, results, catalogue_error, len(park_ids))
