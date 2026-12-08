"""Dashboard regression tests, including real published-warehouse integration."""

from __future__ import annotations

import ast
import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from streamlit.testing.v1 import AppTest
from support import link_or_copy, skip_unless_required

from ridequeues.config import Settings
from ridequeues.dashboard.app import PAGES, dashboard_environment, dataset_directory
from ridequeues.dashboard.components import timestamp
from ridequeues.dashboard.data import DashboardData
from ridequeues.preferences import PreferenceStore
from ridequeues.warehouse import published_database

ROOT = Path(__file__).resolve().parents[1]


def test_utc_timestamp_labels_preserve_the_instant():
    assert timestamp("2026-09-09T07:00:00-07:00") == "09 Sep 2026, 14:00 UTC"
    assert timestamp("2026-09-09T16:00:00+02:00") == "09 Sep 2026, 14:00 UTC"
    assert timestamp("2026-09-09T14:00:00") == "09 Sep 2026, 14:00 UTC"


def test_dashboard_queries_force_utc_session_and_dataframe(tmp_path):
    database = tmp_path / "timezone.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("SET TimeZone = 'America/Los_Angeles'")
        connection.execute("""
            create table test_instants as
            select timestamptz '2026-09-09 07:00:00-07:00' as observed_at
        """)
    data = DashboardData(database)
    frame = data.read("""
        select current_setting('TimeZone') as session_timezone, observed_at,
            extract(hour from observed_at) as observed_hour
        from test_instants
    """)
    assert frame.iloc[0]["session_timezone"] == "UTC"
    assert frame.iloc[0]["observed_hour"] == 14
    assert str(frame["observed_at"].dt.tz) == "UTC"
    assert timestamp(frame.iloc[0]["observed_at"]) == "09 Sep 2026, 14:00 UTC"


def test_dataset_directories_stay_isolated(monkeypatch, tmp_path):
    monkeypatch.setenv("RQ_DATA_DIR", str(tmp_path / "demo"))
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    monkeypatch.delenv("RQ_DATA_ROOT", raising=False)
    assert dataset_directory(True) == tmp_path / "demo"
    assert dataset_directory(False) == tmp_path / "live"
    monkeypatch.setenv("RQ_DATA_ROOT", str(tmp_path / "mounted"))
    assert dataset_directory(False) == tmp_path / "mounted" / "live"


def test_paired_model_skill_uses_matching_weighted_errors(tmp_path):
    database = tmp_path / "paired-models.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("""
            create table mart_forecast_comparison as
            select * from (values
                (6,1,30,'seasonal',10,5.0,10.0),
                (6,2,30,'seasonal',90,2.0,1.0)
            ) x(park_id,ride_id,horizon_minutes,model_name,comparison_points,model_mae_minutes,persistence_mae_minutes)
        """)
    summary = DashboardData(database).forecast_paired_summary(6, []).iloc[0]
    assert summary["comparison_points"] == 100
    assert summary["model_mae_minutes"] == pytest.approx(2.3)
    assert summary["persistence_mae_minutes"] == pytest.approx(1.9)
    assert summary["skill_vs_persistence_pct"] == pytest.approx(-21.05263158)


def test_empty_dataset_is_actionable_and_attributed(monkeypatch, tmp_path):
    monkeypatch.setenv("RQ_DASHBOARD_PASSWORD", "")
    monkeypatch.setenv("RQ_DATA_DIR", str(tmp_path / "empty-demo"))
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    monkeypatch.setenv("RQ_DATA_ROOT", str(tmp_path))
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=20).run()
    assert not app.exception
    assert any("SAMPLE DEMO" in notice.value for notice in app.info)
    assert any("No published data yet" in block.value for block in app.markdown)
    assert any("ridequeues demo" in code.value for code in app.code)
    assert any("Powered by Queue-Times.com" in block.value for block in app.markdown)
    app.radio(key="dataset").set_value("Live data").run()
    assert not app.exception
    assert any("ridequeues collect" in code.value for code in app.code)
    assert not any("SAMPLE DEMO" in notice.value for notice in app.info)


def test_private_dashboard_requires_correct_password(monkeypatch, tmp_path):
    monkeypatch.setenv("RQ_DASHBOARD_PASSWORD", "test-private-credential")
    monkeypatch.setenv("RQ_DATA_DIR", str(tmp_path / "private-demo"))
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=20).run()
    assert not app.exception
    assert not app.radio
    assert not any("SAMPLE DEMO" in notice.value for notice in app.info)
    assert any("Powered by Queue-Times.com" in block.value for block in app.markdown)
    app.text_input(key="access_password").set_value("wrong-password")
    app.button[0].click().run()
    assert any("not recognized" in error.value for error in app.error)
    assert not app.radio
    app.text_input(key="access_password").set_value("test-private-credential")
    app.button[0].click().run()
    assert not app.exception
    assert not app.error
    assert app.radio(key="dataset")
    assert "access_password" not in app.session_state
    assert any("No published data yet" in block.value for block in app.markdown)


def test_dotenv_settings_work_without_mutating_process_environment(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    for key in (
        "RQ_DATA_DIR",
        "RQ_DATA_ROOT",
        "RQ_IS_DEMO",
        "RQ_DASHBOARD_PASSWORD",
        "RQ_PARK_SELECTION_MODE",
    ):
        monkeypatch.delenv(key, raising=False)
    (tmp_path / ".env").write_text(
        f"RQ_DATA_DIR={tmp_path.as_posix()}/demo\nRQ_DATA_ROOT={tmp_path.as_posix()}/mounted\n"
        "RQ_IS_DEMO=true\nRQ_DASHBOARD_PASSWORD=file-test-password\nRQ_PARK_SELECTION_MODE=all\n",
        encoding="utf-8",
    )
    before = {key: value for key, value in os.environ.items() if key.startswith("RQ_")}
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()
    assert not app.radio
    app.text_input(key="access_password").set_value("file-test-password")
    app.button[0].click().run()
    assert not app.exception and not app.error
    assert app.radio(key="dataset").value == "Sample demo"
    app.radio(key="dataset").set_value("Live data").run()
    assert not app.exception and not app.error
    assert {key: value for key, value in os.environ.items() if key.startswith("RQ_")} == before
    environment = dashboard_environment()
    assert dataset_directory(True, environment) == tmp_path / "demo"
    assert dataset_directory(False, environment) == tmp_path / "mounted" / "live"
    monkeypatch.setenv("RQ_DASHBOARD_PASSWORD", "environment-test-password")
    assert dashboard_environment()["RQ_DASHBOARD_PASSWORD"] == "environment-test-password"


def test_board_search_is_a_literal_bound_parameter(tmp_path):
    database = tmp_path / "published.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.execute("""
            create table mart_live_board as select
                1 as park_id, 10 as ride_id, 'River Rapids' as ride_name,
                'Adventure' as land_name, 'ride' as ride_type,
                true as is_open, 15 as wait_minutes, false as is_stale,
                false as is_outlier, true as include_in_comparison,
                5 as wait_change_15m, 20 as predicted_wait_30m, 4 as prediction_support,
                10 as prediction_lower, 30 as prediction_upper,
                current_timestamp as source_updated_at, current_timestamp as observed_at,
                1 as source_age_minutes
        """)
        connection.execute("""
            insert into mart_live_board
            select * replace(2 as park_id, null::boolean as is_open, null::integer as wait_minutes)
            from mart_live_board
        """)
    data = DashboardData(database)
    assert len(data.board(1, search="Rapids")) == 1
    assert data.board(1, search="' OR 1=1 --").empty
    assert data.board(1, status="Closed").empty
    assert len(data.board(1, status="Open", fresh_only=True)) == 1
    assert data.board(2, status="Closed").empty
    assert data.board(2, status="Open").empty
    unknown = data.board(2, status="Unknown")
    assert unknown.iloc[0]["status"] == "Unknown"
    assert unknown["wait_minutes"].isna().all()
    assert data.overview(2).iloc[0]["unknown_rides"] == 1
    with duckdb.connect(str(database), read_only=True) as connection:
        assert connection.execute("select count(*) from mart_live_board").fetchone()[0] == 2


@pytest.fixture
def demo_publication(monkeypatch):
    directory = ROOT / "data" / "demo"
    try:
        database = published_database(Settings(data_dir=directory, is_demo=True))
    except FileNotFoundError:
        skip_unless_required("demo", "Run ridequeues demo before dashboard integration tests")
    if database is None or not Path(database).exists():
        skip_unless_required("demo", "Run ridequeues demo before dashboard integration tests")
    monkeypatch.setenv("RQ_DATA_DIR", str(directory))
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    monkeypatch.delenv("RQ_DATA_ROOT", raising=False)
    monkeypatch.setenv("RQ_DASHBOARD_PASSWORD", "")
    return DashboardData(Path(database))


@pytest.mark.parametrize("page", PAGES)
def test_every_dashboard_page_renders_published_demo(demo_publication, page):
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=60).run()
    app.radio(key="navigation").set_value(page).run()
    assert not app.exception, [error.message for error in app.exception]
    assert not app.error, [error.value for error in app.error]
    assert len(app.title) == 1
    assert any("SAMPLE DEMO" in notice.value for notice in app.info)
    assert any("Powered by Queue-Times.com" in block.value for block in app.markdown)


def test_park_switch_and_empty_ride_selection(demo_publication):
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=60).run()
    parks = demo_publication.parks()
    second_id = int(parks.iloc[1]["park_id"])
    app.selectbox(key="park_Sample demo").set_value(second_id).run()
    assert not app.exception
    assert not app.error
    assert any(str(parks.iloc[1]["park_name"]) in block.value for block in app.markdown)
    app.radio(key="navigation").set_value("Ride explorer").run()
    app.multiselect(key=f"rides_explorer_{second_id}").set_value([]).run()
    assert not app.exception
    assert any("Select one or more rides" in notice.value for notice in app.info)


@pytest.mark.parametrize("park_id", [1, 4, 6, 51, 56, 64, 160, 275])
def test_each_monitored_park_has_a_sorted_readable_board(demo_publication, park_id):
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=60).run()
    app.selectbox(key="park_Sample demo").set_value(park_id).run()
    assert not app.exception
    assert not app.error
    assert len(app.metric) >= 4
    board = demo_publication.board(park_id, status="Open", fresh_only=True)
    waits = board["wait_minutes"].dropna().tolist()
    assert waits == sorted(waits, reverse=True)
    shorter = demo_publication.board(park_id, status="Open", fresh_only=True, sort="Shortest waits")
    waits = shorter["wait_minutes"].dropna().tolist()
    assert waits == sorted(waits)


def test_workbench_filters_enforce_scope(demo_publication):
    data = demo_publication
    park_id = int(data.parks().iloc[0]["park_id"])
    bounds = data.bounds(park_id).iloc[0]
    start = bounds["first_date"].date()
    end = bounds["last_date"].date()
    ride_id = int(data.rides(park_id).iloc[0]["ride_id"])
    frame = data.records(park_id, [ride_id], start, end, False, False, 123)
    assert 0 < len(frame) <= 123
    assert set(frame["park_id"]) == {park_id}
    assert set(frame["ride_id"]) == {ride_id}
    assert not frame["is_stale"].any()
    assert not frame["is_outlier"].any()
    assert frame["is_demo"].all()
    assert all(
        datetime.fromisoformat(value).tzinfo is not None for value in frame["observed_at_local"]
    )


@pytest.fixture
def isolated_product_app(demo_publication, monkeypatch, tmp_path):
    """Share immutable analytical bytes, but keep every preference write isolated."""
    directory = tmp_path / "demo"
    versions = directory / "warehouse" / "versions"
    versions.mkdir(parents=True)
    source = Path(demo_publication.database)
    before = (source.stat().st_size, source.stat().st_mtime_ns)
    link_or_copy(source, versions / source.name)
    (directory / "warehouse" / "current.json").write_text(
        json.dumps(
            {
                "version": source.stem,
                "database": source.name,
                "is_demo": True,
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setenv("RQ_DATA_DIR", str(directory))
    monkeypatch.setenv("RQ_IS_DEMO", "true")
    app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=60).run()
    store = PreferenceStore(directory)
    yield app, store
    assert (source.stat().st_size, source.stat().st_mtime_ns) == before
    assert store.directory.resolve().is_relative_to(tmp_path.resolve())


def test_profile_favorites_and_opt_in_watch_rule_persist(isolated_product_app):
    app, store = isolated_product_app
    app.radio(key="navigation").set_value("Watchlist & alerts").run()
    assert not app.exception and not app.error
    favorites = next(
        item for item in app.multiselect if item.label == "Favorite rides in this park"
    )
    database = published_database(Settings(data_dir=store.directory.parent, is_demo=True))
    park_id = int(app.selectbox(key="park_Sample demo").value)
    first_id = int(DashboardData(Path(database)).rides(park_id).iloc[0]["ride_id"])
    favorites.set_value([first_id]).run()
    next(item for item in app.button if item.label == "Save favorite rides").click().run()
    assert store.get().favorite_rides
    next(item for item in app.button if item.label == "Add local watch rule").click().run()
    assert not app.exception and not app.error
    assert len(store.get().watch_rules) == 1
    assert store.audit()[-1]["action"] in {"watch_rule.created", "watch_rules.evaluated"}


def test_personal_plan_and_weekly_report_workflows(isolated_product_app):
    app, store = isolated_product_app
    app.radio(key="navigation").set_value("Trip planner").run()
    assert not app.exception and not app.error
    next(item for item in app.button if item.label == "Save this plan").click().run()
    assert not app.exception and not app.error
    assert len(store.get().plans) == 1
    plan = store.get().plans[0]
    assert plan["is_demo"] is True
    assert plan["warehouse_version"].endswith(".duckdb")
    assert plan["rows"]
    app.radio(key="navigation").set_value("Data workbench").run()
    next(item for item in app.button if item.label == "Prepare weekly report").click().run()
    assert not app.exception and not app.error
    assert any(item.label == "Download weekly report ZIP" for item in app.get("download_button"))


def test_live_management_forms_validate_and_persist_audited_changes(demo_publication, tmp_path):
    from ridequeues.registry import audit_history, list_parks, list_ride_overrides, sync_catalogue

    settings = Settings(_env_file=None, data_dir=tmp_path / "live", is_demo=False)
    payload = json.loads((ROOT / "tests" / "fixtures" / "parks.json").read_text(encoding="utf-8"))
    sync_catalogue(settings, payload, datetime.now(UTC))
    script = f"""
import streamlit as st
import pandas as pd
from datetime import date
from pathlib import Path
from ridequeues.dashboard.data import DashboardData
from ridequeues.dashboard.views.park_directory import park_directory
st.session_state['active_data_directory'] = {settings.data_dir.as_posix()!r}
st.session_state['active_is_demo'] = False
st.session_state['active_profile'] = 'ui-test'
park_directory(DashboardData(Path({Path(demo_publication.database).as_posix()!r})), pd.Series(dtype=object), date.today(), date.today())
"""
    app = AppTest.from_string(script, default_timeout=30).run()
    next(item for item in app.selectbox if item.label == "Manage park").set_value(160).run()
    next(item for item in app.button if item.label == "Save park changes").click().run()
    assert any("Add a reason" in item.value for item in app.error)
    next(item for item in app.text_input if item.label == "Display name").set_value(
        "Curated Efteling"
    )
    next(item for item in app.text_input if item.label == "Reason for this change").set_value(
        "UI integration test"
    )
    next(item for item in app.checkbox if item.label == "Collect this park").set_value(False)
    next(item for item in app.button if item.label == "Save park changes").click().run()
    assert not app.exception and not app.error
    saved = next(park for park in list_parks(settings) if park["park_id"] == 160)
    assert saved["display_name"] == "Curated Efteling" and saved["enabled"] is False
    assert saved["source_name"] == "Efteling"
    next(item for item in app.text_input if item.label == "Ride type").set_value("Food")
    next(item for item in app.checkbox if item.label == "Include in park comparisons").set_value(
        False
    )
    next(item for item in app.text_input if item.label == "Curation evidence / reason").set_value(
        "Verified non-ride source category"
    )
    next(item for item in app.button if item.label == "Save ride curation").click().run()
    assert not app.exception and not app.error
    override = list_ride_overrides(settings)[0]
    assert override["ride_type"] == "Food" and not override["include_in_comparison"]
    assert all(
        event["actor"] == "ui-test"
        for event in audit_history(settings)
        if event["action"] != "sync"
    )


def test_scheduled_job_outcomes_show_failures_without_private_paths(tmp_path):
    state = tmp_path / "state"
    state.mkdir()
    (state / "job-backup.json").write_text(
        json.dumps(
            {
                "status": "failed",
                "last_success_at": "2026-09-10T09:00:00+00:00",
                "elapsed_seconds": 12.5,
                "error": "Permission denied: 'C:\\private\\archives\\failed.zip'",
                "result": {"archive": "C:\\private\\archives\\verified-snapshot.zip"},
            }
        ),
        encoding="utf-8",
    )
    (state / "job-enrichment.json").write_text(
        json.dumps(
            {
                "status": "succeeded",
                "last_success_at": "2026-09-10T09:10:00+00:00",
                "elapsed_seconds": 8,
                "result": {
                    "degraded": True,
                    "errors": ["Weather source unavailable"],
                    "historical_summary_failures": 2,
                    "schedule_invalid_entries": 4,
                },
            }
        ),
        encoding="utf-8",
    )
    script = f"""
import streamlit as st
from ridequeues.dashboard.panels.operations import operational_status
st.session_state['active_data_directory'] = {tmp_path.as_posix()!r}
st.session_state['active_is_demo'] = False
st.session_state['active_profile'] = 'default'
operational_status()
"""
    app = AppTest.from_string(script, default_timeout=30).run()
    assert not app.exception and not app.error
    frame = next(item.value for item in app.dataframe if "recorded_status" in item.value)
    backup = frame.loc[frame["job"] == "Backup"].iloc[0]
    enrichment = frame.loc[frame["job"] == "Enrichment"].iloc[0]
    assert backup["recorded_status"] == "Failed"
    assert backup["verified_archive"] == "verified-snapshot.zip"
    assert "Permission denied" in backup["details"] and "private" not in backup["details"]
    assert "09:00 UTC" in backup["last_success_at"]
    assert backup["elapsed_seconds"] == 12.5
    assert enrichment["recorded_status"] == "Partial enrichment"
    assert enrichment["source_failure_records"] == 3
    assert "4 invalid schedule entries" in enrichment["details"]
    assert "Weather source unavailable" in enrichment["details"]
    assert "No recorded run" in frame["recorded_status"].tolist()
    assert any("not a process-liveness check" in item.value for item in app.caption)


def test_scheduled_job_outcomes_empty_and_unreadable_records_are_actionable(tmp_path):
    from ridequeues.dashboard.panels.operations import scheduled_job_outcomes

    settings = Settings(_env_file=None, data_dir=tmp_path, is_demo=False)
    empty = scheduled_job_outcomes(settings)
    assert len(empty) == 3 and (empty["recorded_status"] == "No recorded run").all()
    settings.state_dir.mkdir()
    (settings.state_dir / "job-models.json").write_text("invalid-json", encoding="utf-8")
    frame = scheduled_job_outcomes(settings)
    assert frame.loc[frame["job"] == "Models", "recorded_status"].iloc[0] == "Unreadable outcome"


def test_scheduled_job_outcomes_label_a_deferred_cycle(tmp_path):
    from ridequeues.dashboard.panels.operations import scheduled_job_outcomes

    settings = Settings(_env_file=None, data_dir=tmp_path, is_demo=False)
    settings.state_dir.mkdir()
    reason = (
        "Builds are paused by cleanup-apply pid 7 until 2026-10-22 07:15 UTC: "
        "cleanup-apply of manifest 699658b1c2d3"
    )
    (settings.state_dir / "job-models.json").write_text(
        json.dumps({"status": "deferred", "result": {"deferred": reason}}), encoding="utf-8"
    )
    frame = scheduled_job_outcomes(settings)
    models = frame.loc[frame["job"] == "Models"].iloc[0]
    assert models["recorded_status"] == "Deferred (builds paused)"
    assert "paused" in models["details"]
    assert models["details"] == reason


def test_scheduled_job_outcomes_report_pending_backup_uploads(tmp_path):
    state = tmp_path / "state"
    state.mkdir()
    (state / "job-backup.json").write_text(
        json.dumps(
            {
                "status": "succeeded",
                "last_success_at": "2026-09-24T09:00:00+00:00",
                "elapsed_seconds": 3,
                "result": {
                    "archive": "C:\\private\\backups\\state\\20260924T090000_abcd1234.zip",
                    "pending_uploads": 2,
                    "upload_error": "ClientAuthenticationError: C:\\private\\backup-sp.pem",
                },
            }
        ),
        encoding="utf-8",
    )
    script = f"""
import streamlit as st
from ridequeues.dashboard.panels.operations import operational_status
st.session_state['active_data_directory'] = {tmp_path.as_posix()!r}
st.session_state['active_is_demo'] = False
st.session_state['active_profile'] = 'default'
operational_status()
"""
    app = AppTest.from_string(script, default_timeout=30).run()
    assert not app.exception and not app.error
    frame = next(item.value for item in app.dataframe if "recorded_status" in item.value)
    backup = frame.loc[frame["job"] == "Backup"].iloc[0]
    assert backup["details"].startswith("2 archive(s) awaiting upload.")
    assert "ClientAuthenticationError" in backup["details"]
    assert "private" not in backup["details"]
    assert backup["verified_archive"] == "20260924T090000_abcd1234.zip"


STRUCTURE_BASELINE = ROOT / "tests" / "fixtures" / "dashboard_structure.json"
STRUCTURE_HEADINGS = {"title", "header", "subheader"}
STRUCTURE_NODES = {
    "tab",
    # The Block proto's oneof field is named "expandable", but Streamlit's
    # testing API wraps it in an `Expander` (or `Status`, for iconed
    # expanders) node whose public `.type` is "expander"/"status". The
    # dashboard uses `st.expander` extensively, so the proto name would
    # silently miss every expander's label.
    "expander",
    "status",
    "form",
    "button",
    "download_button",
    "checkbox",
    "toggle",
    "radio",
    "selectbox",
    "multiselect",
    "slider",
    "select_slider",
    "number_input",
    "text_input",
    "text_area",
    "date_input",
    "time_input",
}


def _structure_text(value: object) -> str:
    # Demo dates and park ids vary between builds; structure should not.
    return re.sub(r"\d+", "#", "" if value is None else str(value))


def _attribute(node: object, name: str) -> object:
    try:
        return getattr(node, name)
    except Exception:
        return None


def page_structure(app: AppTest) -> list[list[str]]:
    """Headings, containers, and widgets in render order, excluding data values."""
    rows = []
    for area, block in (("sidebar", app.sidebar), ("main", app.main)):
        for node in block:
            kind = str(_attribute(node, "type") or "")
            if kind in STRUCTURE_HEADINGS:
                rows.append([area, kind, _structure_text(_attribute(node, "value"))])
            elif kind in STRUCTURE_NODES:
                rows.append(
                    [
                        area,
                        kind,
                        _structure_text(_attribute(node, "label")),
                        _structure_text(_attribute(node, "key")),
                    ]
                )
    return rows


def test_dashboard_page_structure_matches_baseline(demo_publication):
    observed = {}
    for page in PAGES:
        app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=60).run()
        app.radio(key="navigation").set_value(page).run()
        assert not app.exception, [error.message for error in app.exception]
        observed[page] = page_structure(app)
    if os.environ.get("RQ_UPDATE_DASHBOARD_STRUCTURE") == "1":
        STRUCTURE_BASELINE.write_text(
            json.dumps(observed, indent=1, ensure_ascii=False) + "\n", encoding="utf-8"
        )
    assert observed == json.loads(STRUCTURE_BASELINE.read_text(encoding="utf-8"))


def test_pages_and_panels_never_import_the_shell():
    package = ROOT / "src" / "ridequeues" / "dashboard"
    modules = [
        *(package / "views").glob("*.py"),
        *(package / "panels").glob("*.py"),
        package / "selectors.py",
        package / "session.py",
    ]
    assert len(modules) >= 16
    for path in modules:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = {node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom)}
        imported |= {
            alias.name
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        }
        assert "ridequeues.dashboard.app" not in imported, path


def test_navigation_lists_every_registered_page_once():
    from ridequeues.dashboard.app import VIEWS

    assert list(VIEWS) == PAGES
