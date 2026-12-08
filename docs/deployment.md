# Hosting RideQueues

The repository includes Docker, Railway configuration, a process supervisor, and
a persistent-volume layout. A hosting account is still needed; no external
service or billing resource is created by building this project.

## Railway: one service and one volume

1. Push the project to a Git repository accessible to Railway and create a service
   from it. Select the Dockerfile build and the service settings below. The included
   `railway.toml` retains the equivalent legacy config-as-code settings.
2. Attach a persistent volume at **`/data`**. Raw observations cannot be recovered
   after a lost ephemeral disk.
3. For a showcase, set `RQ_DATA_DIR=/data/demo`, `RQ_IS_DEMO=true`, and
   `RQ_DATA_ROOT=/data`. First startup generates the demonstration history.
4. Set `RQ_DASHBOARD_PASSWORD` as a private environment variable if you want the
   shared-password gate before generating a domain. This is a small private
   showcase gate, not a multi-user identity system. Use the provider's HTTPS URL.
5. Leave `PORT` under Railway's control. The supervisor passes it to Streamlit;
   `/_stcore/health` is the health endpoint. First startup can take 300 seconds.

| Service setting | Value |
| --- | --- |
| Build | Dockerfile at `Dockerfile` |
| Start command | `python -m ridequeues.service` |
| Health-check path | `/_stcore/health` |
| Health-check timeout | 300 seconds |
| Replicas | 1 |
| Restart policy | On failure, up to 5 retries |
| Shutdown/draining grace | 75 seconds |

As checked on 2026-09-09, Railway's [configuration reference](https://docs.railway.com/config-as-code/reference)
marks config-as-code deprecated, with legacy-file support through 2026-12-01.
Use the explicit service settings above for new services, or Railway's current
Infrastructure as Code workflow. A checked-in TOML file alone does not create
a service, attach its volume, or set its private variables.

For live ingestion, configure:

| Variable | Value |
| --- | --- |
| `RQ_DATA_DIR` | `/data/live` |
| `RQ_DATA_ROOT` | `/data` |
| `RQ_IS_DEMO` | `false` |
| `RQ_ENABLE_COLLECTOR` | `true` |
| `RQ_CONTACT_EMAIL` | Your real contact email (Queue-Times only) |
| `RQ_PARK_SELECTION_MODE` | `all` |
| `RQ_SEPARATE_MODEL_WORKER` | `true` |
| `RQ_ENABLE_ENRICHMENT` | `true` |
| `RQ_WEATHER_ENABLED` | `true` |
| `RQ_WEATHER_ARCHIVE_START` | `2026-01-01` |
| `RQ_ENABLE_BACKUPS` | `true` |
| `RQ_BACKUP_DIR` | `/data/backups` |
| `RQ_DASHBOARD_PASSWORD` | Optional private access password |

The supervisor runs the dashboard, raw collection, independent model refresh,
hourly enrichment, and daily backups against one volume. The model worker also
runs a daily dbt quality gate. It stops remaining children if a worker exits so
the host can restart the service; Linux shutdown signals dbt process groups too.
Empty live installations show setup guidance until polls arrive. Disable
scale-to-zero/sleep for continuous collection.

The optional FastAPI server defaults to loopback port 8502. Publishing Railway's
assigned dashboard `PORT` does not also publish the API. Leave `RQ_API_ENABLED`
false on Railway unless you configure an appropriate private connection or
HTTPS proxy and API authentication. See [API documentation](api.md).

Keep **one replica**. Do not split the DuckDB writer and dashboard into services
with unrelated volumes. The image excludes `.env`, databases, raw history, and
development caches. The optional `spark` target adds Java; the default image
runs the Python pipeline without it.

Check its [volume documentation](https://docs.railway.com/volumes) for current
runtime-volume behavior. Provider prices and quotas are not hard-coded.

## Docker Compose or a VPS

```bash
docker compose up --build dashboard
```

Use Docker Compose 2.24 or later: the optional `.env` file declaration uses
[`env_file.required`](https://docs.docker.com/compose/how-tos/environment-variables/set-environment-variables/).
This binds to localhost:8501 and uses a named data volume. Set
`RQ_DASHBOARD_PASSWORD` in `.env` or the shell to enable the dashboard password
gate in Compose. A reverse proxy can
provide HTTPS on a VPS. To add persistent Dagster daemon/webserver services,
populate `.env` with your contact and run:

```bash
docker compose --profile live up --build
```

The daemon/webserver share Dagster state and data volumes. Their administrative
UI binds to localhost:3000. The dashboard can select the live dataset on the
shared volume. Dagster owns separate five-minute collection/model refresh, hourly
enrichment, 04:15 UTC quality, and 04:45 UTC backup schedules; do not simultaneously
enable the lightweight workers.

Compose mounts `parks.yml` into both Dagster services, so park selection edits
apply on the next cycle. After editing application code, dbt SQL, or seeds, rerun
Compose with `--build` to replace the image. Keep the named data volume when
recreating containers. `docker compose down` retains it; `down --volumes` removes
the collected history and Dagster state.

## Live Compose supervisor

To run the complete live application without Dagster, populate `.env` using the
example and run from the repository root:

```bash
docker compose -f docker-compose.yml -f deploy/compose.live.yml up --build -d dashboard
```

The live override switches the dashboard to `/data/live`, enables the independent
workers, and maps ports 8501 and 8502 to host loopback. Docker
[merges the override](https://docs.docker.com/compose/how-tos/multiple-compose-files/merge/)
with the base file; paths are relative to the root base file. Keep its named
volume, and copy backups to off-host storage. Use this command or the Dagster
profile, because both would otherwise own the same collection schedule.

## Windows desktop

`deploy/run-local.ps1 -Detached` starts the hidden application from its virtual
environment. `deploy/install-startup.ps1` installs a current-user sign-in task
with failure restart; it does not need a stored Windows password. The repository
must remain at its current path. Reinstall after moving it and remove the old
project's task with its matching removal script. See [operations](operations.md)
for stop, removal, logs, and recovery checks.

## Readiness boundaries

The YAML/TOML manifests were parsed, and the Dockerfile and service settings were
checked against the local runtime configuration. A container image build and remote deployment have not
been executed in the development environment because Docker is unavailable.
Before sharing a deployment, verify its initial bootstrap, health endpoint,
dashboard login if enabled, restart, and volume persistence on the target host.

The health endpoint measures the web process. Data health and `ridequeues test`
measure collection freshness; a healthy server does not prove an updating source.
Back up the complete data volume and curate the ride basket before using metrics
for operational decisions. For larger scale, explicitly move raw data to object
storage and SQL to an external warehouse. Snowflake macros help model portability,
but loading and dashboard serving still need corresponding infrastructure.
