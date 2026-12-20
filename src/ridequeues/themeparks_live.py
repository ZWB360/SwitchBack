"""ThemeParks.wiki v1 live enrichment: operational status, Lightning Lane, Single Rider, shows, GPS."""

from __future__ import annotations

import logging
import math
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from ridequeues.config import Settings
from ridequeues.enrichment import (
    SCHEDULES_URL,
    _cache,
    _cached,
    _distance_km,
    _fetch,
    _normalized_name,
)
from ridequeues.registry import list_parks

LOGGER = logging.getLogger(__name__)

LIVE_CACHE_TTL = timedelta(seconds=60)
CHILDREN_CACHE_TTL = timedelta(days=7)
MAPPING_CACHE_TTL = timedelta(days=7)
MAX_MATCH_DISTANCE_KM = 15.0


def _strip_park_suffix(norm: str) -> str:
    return norm[:-4] if norm.endswith("park") and len(norm) > 4 else norm


def _normalize_ride_name(name: str) -> str:
    """Normalize ride/show names across Queue-Times and ThemeParks.wiki (strip ™, ®, ©, ℠)."""
    cleaned = name
    for sym in ("\u2122", "\u00ae", "\u00a9", "\u2120"):
        cleaned = cleaned.replace(sym, "")
    cleaned = cleaned.replace("&", " and ")
    return _normalized_name(cleaned)


def resolve_themeparks_entity_id(
    settings: Settings,
    park_id: int,
    *,
    client: httpx.Client | None = None,
    allow_network: bool = True,
) -> str | None:
    """Resolve a Queue-Times ``park_id`` to a coordinate-verified ThemeParks.wiki park UUID."""
    cache_key = f"themeparks_park_map:{park_id}"
    cached = _cached(settings, cache_key, MAPPING_CACHE_TTL)
    if isinstance(cached, dict) and "entity_id" in cached:
        val = cached["entity_id"]
        return str(val) if isinstance(val, str) and val else None

    parks = list_parks(settings)
    park = next((p for p in parks if int(p["park_id"]) == park_id), None)
    if park is None:
        return None

    owns_client = client is None
    active = client or httpx.Client()
    try:
        directory = _cached(settings, "schedule_directory", timedelta(days=7))
        if directory is None:
            if not allow_network:
                return None
            directory, observed = _fetch(settings, active, f"{SCHEDULES_URL}/destinations")
            if not isinstance(directory, dict) or not isinstance(
                directory.get("destinations"), list
            ):
                return None
            _cache(settings, "schedule_directory", directory, observed)

        candidates = [
            cand
            for dest in directory.get("destinations", [])
            for cand in dest.get("parks", [])
            if isinstance(cand, dict) and isinstance(cand.get("name"), str)
        ]
        names = {
            _normalized_name(park[k])
            for k in ("source_name", "display_name")
            if isinstance(park.get(k), str) and park[k].strip()
        }
        stripped_names = {_strip_park_suffix(n) for n in names}

        matches = [c for c in candidates if _normalized_name(c["name"]) in names]
        if not matches:
            matches = [
                c
                for c in candidates
                if _strip_park_suffix(_normalized_name(c["name"])) in stripped_names
            ]
        if not matches:
            matches = [
                c
                for c in candidates
                if len(_normalized_name(c["name"])) >= 6
                and any(
                    _normalized_name(c["name"]) in target or target in _normalized_name(c["name"])
                    for target in stripped_names
                    if len(target) >= 6
                )
            ]

        park_lat = park.get("lat")
        park_lon = park.get("lon")
        park_coords: tuple[float, float] | None = (
            (float(park_lat), float(park_lon))
            if isinstance(park_lat, (int, float))
            and isinstance(park_lon, (int, float))
            and math.isfinite(park_lat)
            and math.isfinite(park_lon)
            else None
        )

        best_id: str | None = None
        best_dist = float("inf")
        for cand in matches:
            try:
                entity_id = str(uuid.UUID(str(cand["id"])))
            except (KeyError, ValueError):
                continue
            meta = _cached(settings, f"schedule_entity:{entity_id}", timedelta(days=30))
            if meta is None:
                if not allow_network:
                    continue
                meta, observed = _fetch(settings, active, f"{SCHEDULES_URL}/entity/{entity_id}")
                _cache(settings, f"schedule_entity:{entity_id}", meta, observed)
            if not isinstance(meta, dict) or meta.get("entityType") != "PARK":
                continue
            loc = meta.get("location") or {}
            lat, lon = loc.get("latitude"), loc.get("longitude")
            if (
                park_coords is not None
                and isinstance(lat, (int, float))
                and isinstance(lon, (int, float))
                and math.isfinite(lat)
                and math.isfinite(lon)
            ):
                dist = _distance_km(park_coords[0], park_coords[1], float(lat), float(lon))
                if dist <= MAX_MATCH_DISTANCE_KM and dist < best_dist:
                    best_dist = dist
                    best_id = entity_id
            elif len(matches) == 1 and best_id is None:
                best_id = entity_id

        _cache(settings, cache_key, {"entity_id": best_id}, datetime.now(UTC))
        return best_id
    except Exception as exc:
        LOGGER.debug("ThemeParks.wiki park mapping failed for park %s: %s", park_id, exc)
        return None
    finally:
        if owns_client:
            active.close()


def _format_price(price_obj: Any) -> str | None:
    if not isinstance(price_obj, dict):
        return None
    formatted = price_obj.get("formatted")
    if isinstance(formatted, str) and formatted.strip():
        return formatted.strip()
    amount = price_obj.get("amount")
    currency = price_obj.get("currency")
    if isinstance(amount, (int, float)) and isinstance(currency, str):
        return f"{currency} {amount / 100:.2f}"
    return None


def parse_themeparks_live(payload: Any) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse ``/v1/entity/{id}/live`` into ``(attractions, shows)``."""
    if not isinstance(payload, dict) or not isinstance(payload.get("liveData"), list):
        return [], []

    attractions: list[dict[str, Any]] = []
    shows: list[dict[str, Any]] = []
    for item in payload["liveData"]:
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        if not isinstance(name, str) or not name.strip():
            continue
        entity_type = str(item.get("entityType") or "").upper()
        status = str(item.get("status") or "UNKNOWN").upper()
        raw_queue = item.get("queue")
        queue: dict[str, Any] = raw_queue if isinstance(raw_queue, dict) else {}

        if entity_type == "SHOW":
            raw_showtimes_val = item.get("showtimes")
            raw_showtimes: list[Any] = (
                raw_showtimes_val if isinstance(raw_showtimes_val, list) else []
            )
            times = [
                st["startTime"]
                for st in raw_showtimes
                if isinstance(st, dict) and isinstance(st.get("startTime"), str)
            ]
            shows.append(
                {
                    "entity_id": str(item.get("id") or ""),
                    "name": name,
                    "normalized_name": _normalize_ride_name(name),
                    "status": status,
                    "showtimes": times[:12],
                    "last_updated": item.get("lastUpdated"),
                }
            )
            continue

        if entity_type not in {"ATTRACTION", ""}:
            continue

        raw_standby = queue.get("STANDBY")
        standby: dict[str, Any] = raw_standby if isinstance(raw_standby, dict) else {}
        standby_wait = standby.get("waitTime")
        raw_single = queue.get("SINGLE_RIDER")
        single: dict[str, Any] = raw_single if isinstance(raw_single, dict) else {}
        single_wait = single.get("waitTime")

        lightning_lane: dict[str, Any] | None = None
        for kind in ("RETURN_TIME", "PAID_RETURN_TIME", "BOARDING_GROUP"):
            qobj = queue.get(kind)
            if not isinstance(qobj, dict):
                continue
            state = qobj.get("state") or qobj.get("allocationStatus")
            if state is None and not qobj.get("returnStart"):
                continue
            lightning_lane = {
                "kind": kind,
                "state": str(state).upper() if state is not None else "UNKNOWN",
                "return_start": qobj.get("returnStart"),
                "return_end": qobj.get("returnEnd"),
                "price_formatted": _format_price(qobj.get("price")),
            }
            break

        attractions.append(
            {
                "entity_id": str(item.get("id") or ""),
                "name": name,
                "normalized_name": _normalize_ride_name(name),
                "status": status,
                "standby_wait": int(standby_wait) if isinstance(standby_wait, int) else None,
                "single_rider_wait": int(single_wait) if isinstance(single_wait, int) else None,
                "lightning_lane": lightning_lane,
                "last_updated": item.get("lastUpdated"),
            }
        )

    return attractions, shows


def parse_themeparks_children(payload: Any) -> dict[str, tuple[float, float]]:
    """Map entity_id and normalized ride name -> ``(lat, lon)`` from ``/entity/{id}/children``."""
    if not isinstance(payload, dict) or not isinstance(payload.get("children"), list):
        return {}
    coords: dict[str, tuple[float, float]] = {}
    for child in payload["children"]:
        if not isinstance(child, dict):
            continue
        loc = child.get("location")
        if not isinstance(loc, dict):
            continue
        lat, lon = loc.get("latitude"), loc.get("longitude")
        if not (
            isinstance(lat, (int, float))
            and isinstance(lon, (int, float))
            and math.isfinite(lat)
            and math.isfinite(lon)
            and -90 <= lat <= 90
            and -180 <= lon <= 180
        ):
            continue
        pair = (float(lat), float(lon))
        eid = child.get("id")
        if isinstance(eid, str) and eid:
            coords[eid] = pair
        name = child.get("name")
        if isinstance(name, str) and name.strip():
            coords[_normalize_ride_name(name)] = pair
    return coords


def merge_themeparks_enrichment(
    rides: list[dict[str, Any]],
    attractions: list[dict[str, Any]],
    coords: dict[str, tuple[float, float]],
) -> tuple[list[dict[str, Any]], int]:
    """Overlay ThemeParks.wiki status, Single Rider, Lightning Lane, and GPS onto ride rows."""
    by_norm = {a["normalized_name"]: a for a in attractions}
    matched_count = 0
    enriched: list[dict[str, Any]] = []
    for ride in rides:
        row = dict(ride)
        name = str(row.get("ride_name") or "")
        norm = _normalize_ride_name(name)
        tp = by_norm.get(norm)
        if tp is not None:
            matched_count += 1
            row["operating_status"] = tp["status"]
            row["single_rider_wait"] = tp["single_rider_wait"]
            row["lightning_lane"] = tp["lightning_lane"]
            # Prefer ThemeParks.wiki standby wait if Queue-Times left it unknown while operating.
            if (
                row.get("wait_minutes") is None
                and tp["status"] == "OPERATING"
                and tp["standby_wait"] is not None
            ):
                row["wait_minutes"] = tp["standby_wait"]
                row["is_open"] = True
            pair = coords.get(tp["entity_id"]) or coords.get(norm)
        else:
            row["operating_status"] = "OPERATING" if row.get("is_open") else "CLOSED"
            row["single_rider_wait"] = None
            row["lightning_lane"] = None
            pair = coords.get(norm)

        if pair is not None:
            row["ride_lat"], row["ride_lon"] = pair
        else:
            row["ride_lat"], row["ride_lon"] = None, None
        enriched.append(row)
    return enriched, matched_count


def enrich_live_rides_with_themeparks(
    settings: Settings,
    park_id: int,
    rides: list[dict[str, Any]],
    *,
    client: httpx.Client | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], bool]:
    """Fetch cached (60s) ThemeParks.wiki live data + (7d) GPS children and merge onto ``rides``.

    Returns ``(enriched_rides, shows, used_themeparks)``. Never raises on network errors.
    """
    if not settings.themeparks_live_enabled or settings.is_demo:
        defaulted = [
            {
                **r,
                "operating_status": "OPERATING" if r.get("is_open") else "CLOSED",
                "single_rider_wait": None,
                "lightning_lane": None,
                "ride_lat": None,
                "ride_lon": None,
            }
            for r in rides
        ]
        return defaulted, [], False

    owns_client = client is None
    active = client or httpx.Client()
    try:
        entity_id = resolve_themeparks_entity_id(settings, park_id, client=active)
        if not entity_id:
            merged, _ = merge_themeparks_enrichment(rides, [], {})
            return merged, [], False

        live_key = f"themeparks_live:{entity_id}"
        live_payload = _cached(settings, live_key, LIVE_CACHE_TTL)
        if live_payload is None:
            live_payload, observed = _fetch(
                settings, active, f"{SCHEDULES_URL}/entity/{entity_id}/live"
            )
            _cache(settings, live_key, live_payload, observed)

        children_key = f"themeparks_children:{entity_id}"
        children_payload = _cached(settings, children_key, CHILDREN_CACHE_TTL)
        if children_payload is None:
            try:
                children_payload, observed = _fetch(
                    settings, active, f"{SCHEDULES_URL}/entity/{entity_id}/children"
                )
                _cache(settings, children_key, children_payload, observed)
            except Exception as exc:
                LOGGER.debug("ThemeParks.wiki children fetch failed for %s: %s", entity_id, exc)
                children_payload = {}

        attractions, shows = parse_themeparks_live(live_payload)
        coords = parse_themeparks_children(children_payload)
        for show in shows:
            pair = coords.get(show["entity_id"]) or coords.get(show["normalized_name"])
            show["lat"], show["lon"] = pair if pair else (None, None)

        merged, matched = merge_themeparks_enrichment(rides, attractions, coords)
        return merged, shows, matched > 0 or bool(shows)
    except Exception as exc:
        LOGGER.debug("ThemeParks.wiki live enrichment skipped for park %s: %s", park_id, exc)
        merged, _ = merge_themeparks_enrichment(rides, [], {})
        return merged, [], False
    finally:
        if owns_client:
            active.close()
