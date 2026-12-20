"""Portable weekly report artifacts assembled from SQL-aggregated data."""

from __future__ import annotations

import io
import json
from datetime import UTC, date, datetime
from html import escape
from typing import Any
from zipfile import ZIP_DEFLATED, ZipFile

import pandas as pd
import plotly.graph_objects as go


def weekly_report_bundle(
    park: dict[str, Any],
    start: date,
    end: date,
    summary: dict[str, Any],
    daily: pd.DataFrame,
    reliability: pd.DataFrame,
    health: pd.DataFrame,
) -> bytes:
    """Return an offline HTML report plus CSV evidence and a provenance manifest."""
    name = str(park["park_name"])
    is_demo = bool(park.get("is_demo"))
    mode = (
        "SYNTHETIC DEMONSTRATION — not actual park history"
        if is_demo
        else "Collected posted queue observations"
    )
    generated = datetime.now(UTC).isoformat()
    figure = go.Figure()
    if not daily.empty:
        figure.add_trace(
            go.Scatter(
                x=daily["local_date"],
                y=daily["avg_wait_minutes"],
                name="Average posted wait",
                line={"color": "#007f79", "width": 3},
            )
        )
    figure.update_layout(
        template="plotly_white",
        title="Daily posted wait",
        yaxis_title="Minutes",
        xaxis_title="Park-local date",
        height=360,
    )
    chart_html = figure.to_html(full_html=False, include_plotlyjs=True)
    body = f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>SwitchBack weekly report · {escape(name)}</title><style>
body{{font:16px system-ui,sans-serif;background:#f5f7fa;color:#172d42;max-width:1100px;margin:40px auto;padding:24px;line-height:1.6}}
h1,h2{{letter-spacing:-.035em}}.notice{{padding:16px;background:#e5f3ef;border-left:4px solid #007f79}}
table{{border-collapse:collapse;width:100%;font-size:13px;background:white}}th,td{{padding:8px;border:1px solid #dce5ec;text-align:left}}
.scroll{{overflow:auto}}a{{color:#007f79}}footer{{margin-top:32px;border-top:1px solid #dce5ec;padding-top:16px}}
</style><h1>{escape(name)} · Weekly queue report</h1><p>{start.isoformat()} through {end.isoformat()} · {escape(str(park.get("timezone", "")))}</p>
<div class="notice">{escape(mode)}</div><p>Generated {escape(generated)}. The included CSV files are the evidence for this report.</p>
{chart_html}<h2>Daily evidence</h2><div class="scroll">{daily.to_html(index=False, escape=True)}</div>
<h2>Ride availability</h2><div class="scroll">{reliability.to_html(index=False, escape=True)}</div>
<h2>Collection health</h2><div class="scroll">{health.to_html(index=False, escape=True)}</div>
<h2>How to interpret these metrics</h2><p>Posted waits are provider estimates, not measured guest waiting time. Unavailable time is inferred from observed ride statuses during inferred operating periods; it does not establish a closure cause. Missing or stale readings are not zero-minute waits. Queue pressure is an empirical percentile within each ride's own recorded history and does not measure attendance. Forecasts, where available in the app, require separate sample-support and chronological-validation review.</p>
<footer><a href="https://queue-times.com/">Powered by Queue-Times.com</a> · SwitchBack analytical report</footer></html>"""
    manifest = {
        "report": "weekly_park_report",
        "park_id": int(park["park_id"]),
        "park_name": name,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "is_demo": is_demo,
        "generated_at": generated,
        "source": "https://queue-times.com/",
        "summary": summary,
    }
    output = io.BytesIO()
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        archive.writestr("report.html", body.encode("utf-8"))
        archive.writestr(
            "manifest.json", json.dumps(manifest, indent=2, default=str).encode("utf-8")
        )
        for filename, frame in [
            ("daily.csv", daily),
            ("ride_availability.csv", reliability),
            ("health.csv", health),
        ]:
            export = frame.copy()
            export["is_demo"] = is_demo
            archive.writestr(filename, export.to_csv(index=False).encode("utf-8"))
    return output.getvalue()
