"""Behavioral tests for durable preferences, notifications, planning, and reports."""

from concurrent.futures import ThreadPoolExecutor
from datetime import date
from io import BytesIO
from zipfile import ZipFile

import pandas as pd
import pytest

from ridequeues.alerts import evaluate_watch_rules, operational_alerts
from ridequeues.config import Settings
from ridequeues.dashboard.panels.planning import published_operating_windows
from ridequeues.planner import VisitWindow, build_itinerary
from ridequeues.preferences import PreferenceStore, WatchRule
from ridequeues.reporting import weekly_report_bundle


def test_preferences_keep_profiles_and_datasets_separate(tmp_path):
    demo = PreferenceStore(tmp_path / "demo")
    live = PreferenceStore(tmp_path / "live")
    demo.update(
        "family",
        {"favorite_parks": [160, 6, 160], "favorite_rides": {"160": [12, 12]}},
        "test.favorites",
    )
    assert demo.get("family").favorite_parks == [6, 160]
    assert demo.get("family").favorite_rides == {"160": [12]}
    assert live.get("family").favorite_parks == []
    assert demo.get("default").favorite_parks == []
    assert demo.audit()[-1]["action"] == "test.favorites"
    assert not (tmp_path / "demo" / "raw").exists()
    with pytest.raises(ValueError):
        demo.update("../outside", {"favorite_parks": [1]})
    with pytest.raises(ValueError):
        demo.update("family", {"favorite_parks": [-1]})
    with pytest.raises(ValueError):
        demo.update("family", {"contact_email": "not-a-preference"})


def test_concurrent_profile_updates_do_not_lose_documents(tmp_path):
    store = PreferenceStore(tmp_path)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(
            pool.map(
                lambda value: store.update(f"profile{value}", {"favorite_parks": [value + 1]}),
                range(8),
            )
        )
    assert len(store.profiles()) == 9
    assert len(store.audit()) == 8
    for value in range(8):
        assert store.get(f"profile{value}").favorite_parks == [value + 1]


def test_failed_atomic_replace_preserves_previous_preferences(tmp_path, monkeypatch):
    store = PreferenceStore(tmp_path)
    store.update("default", {"favorite_parks": [6]})
    import ridequeues.preferences as module

    def interrupted_replace(source, target):
        raise PermissionError("simulated interrupted publish")

    monkeypatch.setattr(module.os, "replace", interrupted_replace)
    with pytest.raises(PermissionError):
        store.update("default", {"favorite_parks": [160]})
    assert store.get().favorite_parks == [6]
    assert len(store.audit()) == 1


def observation(marker="first", *, opened=True, wait=15, stale=False):
    return {
        "park_id": 6,
        "ride_id": 10,
        "ride_name": "River Rapids",
        "is_open": opened,
        "wait_minutes": wait,
        "source_updated_at": marker,
        "is_stale": stale,
        "is_outlier": False,
    }


def test_wait_alert_only_fires_on_threshold_entry_and_ignores_stale():
    rule = WatchRule(park_id=6, ride_id=10, kind="wait_below", threshold_minutes=20)
    alerts, state = evaluate_watch_rules([rule], [observation(stale=True)], {})
    assert alerts == [] and state == {}
    alerts, state = evaluate_watch_rules([rule], [observation()], {})
    assert len(alerts) == 1
    assert "15 minutes" in alerts[0]["message"]
    assert evaluate_watch_rules([rule], [observation()], state)[0] == []
    assert evaluate_watch_rules([rule], [observation("second", wait=10)], state)[0] == []
    _, state = evaluate_watch_rules([rule], [observation("third", wait=30)], state)
    assert len(evaluate_watch_rules([rule], [observation("fourth", wait=20)], state)[0]) == 1


def test_reopening_requires_a_fresh_known_closure():
    rule = WatchRule(park_id=6, ride_id=10, kind="reopened")
    alerts, state = evaluate_watch_rules([rule], [observation()], {})
    assert alerts == []
    alerts, state = evaluate_watch_rules([rule], [observation("closed", opened=False)], state)
    assert alerts == []
    alerts, state = evaluate_watch_rules([rule], [observation("open_again")], state)
    assert len(alerts) == 1
    assert "after a previously observed closure" in alerts[0]["message"]
    assert evaluate_watch_rules([rule], [observation("open_again")], state)[0] == []


def test_unknown_operating_status_cannot_trigger_a_reopening():
    rule = WatchRule(park_id=6, ride_id=10, kind="reopened")
    alerts, state = evaluate_watch_rules([rule], [observation(opened=None, wait=None)], {})
    assert alerts == [] and state == {}
    assert evaluate_watch_rules([rule], [observation("known_open")], state)[0] == []


def test_operational_alerts_distinguish_empty_feed_staleness_and_build_lag():
    alerts = operational_alerts(
        [
            {"park_name": "Empty Park", "rides_seen": 0, "stale_rides": 0, "age_now_minutes": 1},
            {
                "park_name": "Delayed Park",
                "rides_seen": 10,
                "stale_rides": 3,
                "age_now_minutes": 45,
            },
        ],
        60,
    )
    assert len(alerts) == 4
    assert alerts[0]["park"] == "Warehouse"
    assert any("no ride entries" in item["message"] for item in alerts)
    assert any("3 of 10" in item["message"] for item in alerts)


def test_operational_alerts_skip_paused_and_explain_unattempted_parks():
    alerts = operational_alerts(
        [
            {"park_name": "Paused", "expected_poll": False, "age_now_minutes": 900},
            {"park_name": "New", "expected_poll": True, "has_been_attempted": False},
        ]
    )
    assert len(alerts) == 1
    assert alerts[0]["park"] == "New"
    assert "no recorded collection attempt" in alerts[0]["message"]


def test_itinerary_respects_priority_breaks_and_operating_bounds():
    rows = [
        {"ride_id": 1, "slot_index": 36, "predicted_wait_minutes": 10},
        {"ride_id": 2, "slot_index": 36, "predicted_wait_minutes": 5},
        {"ride_id": 2, "slot_index": 39, "predicted_wait_minutes": 8},
        {"ride_id": 3, "slot_index": 48, "predicted_wait_minutes": 1},
        {"ride_id": 3, "slot_index": 52, "predicted_wait_minutes": 15},
        {"ride_id": 4, "slot_index": 69, "predicted_wait_minutes": 60},
    ]
    itinerary, missing = build_itinerary(
        rows,
        [1, 2, 3, 4, 5],
        VisitWindow(8 * 60, 19 * 60),
        [VisitWindow(12 * 60, 13 * 60)],
        activity_minutes=10,
        transition_minutes=10,
        park_hours=VisitWindow(9 * 60, 18 * 60),
    )
    assert [item["ride_id"] for item in itinerary] == [1, 2, 3]
    assert itinerary[1]["suggested_time"] == "09:45"
    assert itinerary[2]["suggested_time"] == "13:00"
    assert missing == [4, 5]
    for earlier, later in zip(itinerary, itinerary[1:], strict=False):
        assert earlier["end_minute"] <= later["start_minute"]
    with pytest.raises(ValueError):
        VisitWindow(600, 500)


def test_itinerary_preserves_split_operating_windows_and_exact_target_minutes():
    rows = [
        {"ride_id": 1, "slot_index": 44, "start_minute": 11 * 60 + 7, "predicted_wait_minutes": 30},
        {"ride_id": 2, "slot_index": 47, "predicted_wait_minutes": 20},
        {"ride_id": 2, "slot_index": 52, "predicted_wait_minutes": 25},
    ]
    plan, missing = build_itinerary(
        rows,
        [1, 2],
        VisitWindow(9 * 60, 18 * 60),
        activity_minutes=10,
        transition_minutes=10,
        operating_windows=[VisitWindow(9 * 60, 12 * 60), VisitWindow(13 * 60, 18 * 60)],
    )
    assert missing == []
    assert plan[0]["suggested_time"] == "11:07"
    assert plan[1]["suggested_time"] == "13:00"
    assert build_itinerary(rows, [1], VisitWindow(9 * 60, 18 * 60), operating_windows=[])[1] == [1]


def test_schedule_constraints_require_valid_explicit_operating_intervals(tmp_path, monkeypatch):
    base = {
        "verified": True,
        "entry_type": "OPERATING",
        "opens_at": "2026-09-10T09:00:00-04:00",
        "closes_at": "2026-09-10T18:00:00-04:00",
    }
    rows = [
        {**base, "interval_valid": False},
        {**base, "entry_type": "INFO", "interval_valid": True},
        {**base, "verified": False, "interval_valid": True},
    ]
    monkeypatch.setattr("ridequeues.enrichment.schedules_for_park", lambda *args: rows)
    park = pd.Series({"park_id": 6, "timezone": "America/New_York"})
    settings = Settings(data_dir=tmp_path, is_demo=False)
    assert published_operating_windows(settings, park, date(2026, 9, 10))[0] is None
    rows.append({**base, "interval_valid": True})
    windows, _ = published_operating_windows(settings, park, date(2026, 9, 10))
    assert windows == [VisitWindow(9 * 60, 18 * 60)]


def test_weekly_report_is_offline_escaped_and_carries_provenance():
    park = {
        "park_id": 6,
        "park_name": "<script>unsafe</script>",
        "is_demo": True,
        "timezone": "America/New_York",
    }
    daily = pd.DataFrame([{"local_date": "2026-09-01", "avg_wait_minutes": 20}])
    content = weekly_report_bundle(
        park,
        date(2026, 8, 26),
        date(2026, 9, 1),
        {"observations": 1},
        daily,
        pd.DataFrame([{"ride_name": "River Rapids", "availability_pct": 90}]),
        pd.DataFrame([{"rides_seen": 1}]),
    )
    with ZipFile(BytesIO(content)) as archive:
        assert set(archive.namelist()) == {
            "report.html",
            "manifest.json",
            "daily.csv",
            "ride_availability.csv",
            "health.csv",
        }
        report = archive.read("report.html").decode()
        assert "SYNTHETIC DEMONSTRATION" in report
        assert "<script>unsafe</script>" not in report
        assert "&lt;script&gt;unsafe&lt;/script&gt;" in report
        assert "Powered by Queue-Times.com" in report
        assert 'src="https://cdn.plot.ly/' not in report
        assert '"is_demo": true' in archive.read("manifest.json").decode()
        assert "is_demo" in archive.read("daily.csv").decode()


def test_csv_exports_keep_dataset_identity_without_mutating_display_data(monkeypatch):
    from ridequeues.dashboard import components

    calls = []
    monkeypatch.setattr(components.st, "session_state", {"active_is_demo": True})
    monkeypatch.setattr(
        components.st, "download_button", lambda *args, **kwargs: calls.append(args)
    )
    displayed = pd.DataFrame([{"ride_name": "River Rapids", "wait_minutes": 15}])
    components.download(displayed, "board.csv")
    assert "is_demo" not in displayed
    assert calls[0][1].decode().splitlines()[-1] == "River Rapids,15,True"
    components.st.session_state["active_is_demo"] = False
    components.download(displayed, "live-board.csv")
    assert calls[1][1].decode().splitlines()[-1] == "River Rapids,15,False"
