"""Scheduled job outcomes and operational status."""

from __future__ import annotations

import re
from typing import Any

import pandas as pd
import streamlit as st

from ridequeues.config import Settings
from ridequeues.dashboard.components import empty, table, timestamp
from ridequeues.dashboard.session import _context


def _job_error_summary(value: object) -> str:
    """Keep a short diagnostic without publishing private filesystem locations."""
    text = " ".join(str(value or "").split())
    text = re.sub(r"(['\"])(?:[A-Za-z]:[\\/]|/)[^'\"]*\1", "[path]", text)
    text = re.sub(r"(?:[A-Za-z]:[\\/]|(?<![:/])/(?!/))[^\s'\"<>]+", "[path]", text)
    return text[:157] + "..." if len(text) > 160 else text


def scheduled_job_outcomes(settings: Settings) -> pd.DataFrame:
    """Read completed-job evidence; this does not probe process liveness."""
    from ridequeues.operations import job_status

    rows: list[dict[str, Any]] = []
    for name, label in (("models", "Models"), ("enrichment", "Enrichment"), ("backup", "Backup")):
        try:
            record = job_status(settings, name)
        except (OSError, ValueError):
            record = {"status": "unreadable", "error": "The saved outcome could not be read."}
        result = record.get("result") if isinstance(record.get("result"), dict) else {}
        assert isinstance(result, dict)
        errors = result.get("errors", [])
        errors = errors if isinstance(errors, list) else [errors]
        failures = len(errors) + int(result.get("historical_summary_failures") or 0)
        invalid = int(result.get("schedule_invalid_entries") or 0)
        status = str(record.get("status", "not_recorded"))
        partial = name == "enrichment" and bool(result.get("degraded") or failures or invalid)
        labels = {
            "not_recorded": "No recorded run",
            "succeeded": "Partial enrichment" if partial else "Succeeded",
            "failed": "Failed",
            "running": "Running (last recorded)",
            "unreadable": "Unreadable outcome",
            "deferred": "Deferred (builds paused)",
        }
        details = _job_error_summary(record.get("error") or (errors[0] if errors else ""))
        if status == "deferred":
            details = _job_error_summary(result.get("deferred"))
        if invalid:
            details = f"{invalid} invalid schedule entries excluded. {details}".strip()
        pending = int(result.get("pending_uploads") or 0) if name == "backup" else 0
        if pending:
            reason = _job_error_summary(result.get("upload_error") or "")
            details = " ".join(
                part for part in (f"{pending} archive(s) awaiting upload.", reason, details) if part
            )
        archive = (
            result.get("archive") if name == "backup" and record.get("last_success_at") else None
        )
        basename = str(archive).replace("\\", "/").rsplit("/", 1)[-1] if archive else ""
        rows.append(
            {
                "job": label,
                "recorded_status": labels.get(status, status),
                "last_success_at": timestamp(record["last_success_at"])
                if record.get("last_success_at")
                else "No successful run recorded",
                "elapsed_seconds": record.get("elapsed_seconds"),
                "source_failure_records": failures if name == "enrichment" and result else None,
                "details": details,
                "verified_archive": basename,
            }
        )
    return pd.DataFrame(rows)


def operational_status(*, compact: bool = False) -> None:
    """Worker status is read outside the immutable DB so failures stay visible."""
    from ridequeues.registry import latest_cycle
    from ridequeues.warehouse import read_build_status

    settings, _, _ = _context()
    build = read_build_status(settings)
    if build.get("status") == "failed":
        st.error(
            f"The latest warehouse build failed during {build.get('stage', 'processing')}. This dashboard continues to show the previous validated publication. Open Data health for worker status."
        )
    if compact:
        return
    with st.expander("Collection and build workers", expanded=True):
        cycle = latest_cycle(settings)
        if cycle:
            expected = int(cycle.get("expected_parks", 0))
            attempted = int(cycle.get("attempted_parks", 0))
            succeeded = int(cycle.get("successful_parks", 0))
            failed = int(cycle.get("failed_parks", 0))
            cols = st.columns(3)
            cols[0].metric("Parks attempted", f"{attempted}/{expected}")
            cols[1].metric("Successful feeds", succeeded)
            cols[2].metric("Failed feeds", failed)
            st.progress(
                min(1.0, attempted / expected) if expected else 0.0,
                text=f"Cycle status: {cycle.get('status', 'unknown')}",
            )
            if expected > attempted and cycle.get("status") != "running":
                st.warning(
                    f"{expected - attempted} enabled park(s) were not attempted in the last completed cycle."
                )
            if failed:
                st.warning(
                    "A successful HTTP response is separate from source freshness. Failed park requests remain visible while the next cycle retries normally."
                )
            st.caption(f"Last collector heartbeat: {cycle.get('observed_at', 'unavailable')}")
        else:
            empty("No collection-worker heartbeat is recorded for this dataset yet.")
        if build:
            st.markdown(
                f"**Warehouse:** {build.get('status', 'unknown')} · {build.get('stage', 'unknown')}"
            )
            st.caption(
                f"Started {build.get('started_at', 'unavailable')} · Completed {build.get('completed_at', 'in progress')} · Elapsed {build.get('elapsed_seconds', 'not recorded')} seconds"
            )
            st.caption(
                f"Incremental: {build.get('incremental', False)} · Historical marts refreshed: {build.get('history_refreshed', False)}"
            )
        else:
            st.caption("No independent build-worker status is available yet.")
    with st.expander("Latest scheduled job outcomes", expanded=True):
        st.caption(
            "These are saved job outcomes, not a process-liveness check. A recorded running state can outlive its process. Duration describes the most recently completed attempt. Retained result fields and the last successful time may come from an earlier successful run."
        )
        outcomes = scheduled_job_outcomes(settings)
        if (outcomes["recorded_status"] == "No recorded run").all():
            empty(
                "No scheduled model, enrichment or backup outcomes have been recorded for this dataset yet."
            )
        table(
            outcomes,
            {
                "job": "Job",
                "recorded_status": "Last recorded status",
                "last_success_at": "Last successful run · UTC",
                "elapsed_seconds": st.column_config.NumberColumn(
                    "Last completed duration · s", format="%.1f"
                ),
                "source_failure_records": "Last result source failures",
                "details": "Error / source details",
                "verified_archive": "Last verified backup",
            },
            155,
        )
        st.caption(
            "A partial enrichment run may still publish useful data. Source failures count reported errors and failed daily-history feeds; invalid schedule entries are shown separately. Backup names refer to archives verified before publication; this panel does not re-verify stored archive bytes."
        )
    with st.expander("Enrichment availability and source status"):
        from ridequeues.enrichment import enrichment_status

        statuses = enrichment_status(settings)
        if statuses:
            table(
                pd.DataFrame(statuses),
                {
                    "key": "Dataset",
                    "source": st.column_config.LinkColumn("Source"),
                    "state": "Status",
                    "observed_at": "Last update",
                    "detail": "Details",
                },
                320,
            )
        else:
            empty("Weather, calendar and operating-hour enrichment has not been collected yet.")
