from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import httpx
import pytest

from ridequeues.config import Settings
from ridequeues.history import (
    PARK_SLUGS,
    import_daily_history,
    parse_daily_history,
    read_daily_history,
)

BODY = (
    b"date,crowd_level,average_wait_min,samples\n2026-01-02,Light,12,30\n2026-01-04,Busy,700,20\n"
)


def test_daily_history_preserves_grain_gaps_outliers_and_provenance() -> None:
    rows = parse_daily_history(
        BODY,
        park_id=6,
        retrieved_at=datetime(2026, 9, 10, tzinfo=UTC),
        source_url="https://ropedropnews.com/parks/magic-kingdom/crowd-calendar.csv",
        start=date(2026, 1, 1),
    )
    assert [row["local_date"] for row in rows] == [date(2026, 1, 2), date(2026, 1, 4)]
    assert rows[1]["is_wait_outlier"] is True
    assert rows[0]["retrieved_at"].tzinfo is UTC
    assert rows[0]["provider"] == "Rope Drop News" and rows[0]["is_demo"] is False
    assert "ride_id" not in rows[0] and "observed_at" not in rows[0]


@pytest.mark.parametrize(
    "body",
    [
        b"<html>No CSV</html>",
        b"date,crowd_level,average_wait_min,samples\n2026-01-01,Light,nan,20\n",
        b"date,crowd_level,average_wait_min,samples\n2026-01-01,Light,10,-2\n",
        BODY + b"2026-01-02,Light,12,30\n",
        b"date,crowd_level,average_wait_min,samples\n2027-01-01,Light,10,20\n",
    ],
)
def test_daily_history_rejects_invalid_source_rows(body: bytes) -> None:
    with pytest.raises(ValueError):
        parse_daily_history(
            body,
            park_id=6,
            retrieved_at=datetime(2026, 9, 10, tzinfo=UTC),
            source_url="https://ropedropnews.com/test.csv",
            start=date(2026, 1, 1),
        )


def test_daily_history_import_is_cached_isolated_and_contact_private(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path,
        contact_email="private-contact@ridequeues.dev",
        enrichment_request_delay_seconds=0,
    )
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        assert settings.contact_email not in str(request.headers)
        return httpx.Response(200, content=BODY, headers={"Content-Type": "text/csv"})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        first = import_daily_history(settings, date(2026, 1, 1), client=client)
        before = {p: p.read_bytes() for p in (tmp_path / "enrichment").rglob("*") if p.is_file()}
        import_daily_history(settings, date(2026, 1, 1), client=client)
    assert len(requests) == len(PARK_SLUGS)
    assert all(row["rows"] == 2 for row in first["parks"].values())
    assert all(path.read_bytes() == body for path, body in before.items())
    assert not settings.raw_dir.exists()
    rows = read_daily_history(settings, 6)
    assert len(rows) == 2 and rows[0]["retrieved_at"].tzinfo is not None


def test_daily_history_failed_provider_keeps_evidence_and_continues(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, data_dir=tmp_path, enrichment_request_delay_seconds=0)

    def respond(request: httpx.Request) -> httpx.Response:
        return (
            httpx.Response(503, content=b"unavailable")
            if "magic-kingdom" in str(request.url)
            else httpx.Response(200, content=BODY)
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = import_daily_history(settings, date(2026, 1, 1), client=client)
    assert result["parks"]["6"]["error"]
    assert result["parks"]["5"]["rows"] == 2
    assert len(list((tmp_path / "enrichment/history/evidence").rglob("*.csv"))) == 7


def test_daily_history_rejects_demo_dataset(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="live dataset"):
        import_daily_history(Settings(_env_file=None, data_dir=tmp_path, is_demo=True))
