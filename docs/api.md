# Read-only application API

Start the API independently with `uv run ridequeues api`, or enable
`RQ_API_ENABLED=true` in the supervisor. The local address is
**http://localhost:8502**; interactive OpenAPI documentation is at **/docs**.
Each request opens a short read-only connection to one immutable DuckDB
publication. Database paths, raw response JSON, and arbitrary SQL are not exposed.

| Endpoint | Purpose |
| --- | --- |
| `GET /health` | Publication readiness; HTTP 503 before a warehouse exists. |
| `GET /v1/parks` | Parks, with optional country, continent, and search filters. |
| `GET /v1/parks/{park_id}/rides` | Current ride board, status and posted waits. |
| `GET /v1/parks/{park_id}/daily` | Daily park analytics. |
| `GET /v1/parks/{park_id}/observations` | Bounded ride observations; optional ride and date filters. |
| `GET /v1/parks/{park_id}/forecasts` | Published seasonal ride forecast windows. |
| `GET /v1/parks/{park_id}/forecast-horizons` | Current 15/30/60-minute predictions by named model. |
| `GET /v1/parks/{park_id}/forecast-evaluation` | Chronological model error, interval coverage, and sample support. |
| `GET /v1/data-health` | Park collection and source-health metrics. |

The generated `/docs` page is the exact parameter/schema reference. Observation
pages allow at most 5,000 rows, bounded offsets, and a maximum 366-day query
interval. Requests bind SQL parameters. Responses include publication version,
build time, demo/live identity, count, data, and Queue-Times attribution. Times
are ISO 8601 UTC. A cached response is private and lasts at most 30 seconds.

```powershell
Invoke-RestMethod http://localhost:8502/health
Invoke-RestMethod 'http://localhost:8502/v1/parks?continent=North%20America'
Invoke-RestMethod http://localhost:8502/v1/parks/16/rides
```

Set `RQ_API_KEY` to require `X-API-Key` on data endpoints. `/health` stays public
for readiness checks. The API key and optional `RQ_DASHBOARD_PASSWORD` are separate
credentials; neither is printed by the application. Keep the default loopback
bind for local use. For a public deployment, configure HTTPS and authenticated
access at the host or reverse proxy. Interactive schema documentation remains
available but data endpoints still require the configured key.

Railway's dashboard service exposes its assigned `PORT`. Enabling the local
8502 API does not automatically publish a second Railway domain or port; configure
an appropriate proxy/service topology explicitly. Docker's live override maps
both endpoints to the host loopback interface.
