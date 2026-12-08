# Implemented features and further extensions

The September 10 expansion implements the previously proposed application and
operating backlog. The live catalogue contains 141 provider parks; new catalogue
entries are discovered automatically. The eight-park demo remains synthetic.

| Capability | Delivered behavior | Evidence to inspect |
| --- | --- | --- |
| Global ingestion | All available catalogue parks, independent failures, paced requests, registry pauses, complete cycle heartbeats | Park directory, Data health, immutable poll evidence |
| Incremental processing | Lossless Parquet compaction, manifest-driven append cache, affected-key repair, separate frequent and hourly marts | Incremental/full equivalence tests; warm live publication measured 27.6 seconds versus 166 seconds before the change |
| Metadata curation | Audited park geography/timezone and ride classification/comparison overrides; original values retained | Directory forms and audit history |
| Public context | Hourly weather and January-onward ERA5 backfill, national/regional holiday metadata, conservatively matched published hours | Source/coverage panels and enrichment status |
| Forecasting | 15/30/60-minute persistence, seasonal, and adaptive estimates with chronological evaluation and explicit sample support | Forecast evaluation marts and trip-planner panel |
| Personal planning | Local profiles, favorite rides, priorities, must-dos, saved plans, breaks, configurable buffers, operating intervals | Trip planner and Watchlist & alerts |
| Local alerts | Wait thresholds, reopening detection, deduplication and recovery state, in-app history | Watchlist & alerts; no email or push delivery is configured |
| Reporting and API | Weekly HTML/CSV ZIP reports, bounded CSV workbench exports, read-only FastAPI with optional API key | Workbench exports and localhost:8502/docs |
| Recovery | Separate supervised workers, daily incremental checksummed backups uploaded to Azure Blob Storage, safe local and remote restore, Windows sign-in task scripts | Worker state, backup ledger and manifests, remote restore and rebuild validation |
| Cloud infrastructure | Terraform-managed Azure storage, lifecycle tiering, certificate service principal with container-scoped access, budget alert | `infra/azure/` walkthrough; CI validates the configuration |
| Hosting | Single-volume Docker/Railway configuration, persistent Dagster alternative, optional shared dashboard password | Deployment guide; a remote account/service has not been provisioned |
| Retention cleanup | Manual, preview-first removal of old build reports, interrupted build files, stale restart log copies, and nominated scratch datasets. Apply accepts only the reviewed manifest digest, revalidates every target, and yields the writer lock to builds; holds protect chosen versions | `cleanup-preview`, `cleanup-apply`, `cleanup-hold` in operations; not yet run against live data |
| Quieter service logs | Successful per-park results at DEBUG, failures at WARNING, httpx request lines suppressed; one shared setup for CLI and service | Logging tests; the live service picks this up at its next restart |
| Fail-closed CI | Four jobs (test, Azurite, Terraform, Spark on Java 17) on a pinned Ubuntu 24.04 runner; the test, Spark and Azure jobs fail instead of skipping when their requirement (demo, Spark, Azurite) is missing; Spark Parquet timestamps are UTC microseconds | All four jobs pass on the module 2 branch; see the [validation record](validation.md#module-2-repository-hygiene) |
| Page-per-module dashboard | Each of the ten pages in its own module, shared panels separate, navigation from one page registry; behavior unchanged | Page-structure test and import-direction guard |

The historic ride backfill requested from January is limited by available source
exports. The initial public import adds 210 daily park summaries for seven parks
from August 10 onward; it does not manufacture earlier ride observations.
See [historical data](historical_data.md) and [validation](validation.md).

## Useful next extensions

* Provision a persistent cloud host, then verify recovery on that host. The
  off-device backup destination exists (Azure Blob Storage, September 2026).
  Windows sign-in recovery still depends on this PC being on and signed in.
* Accumulate multiple weeks of live observations and captured forecast vintages.
  Evaluate real forecast skill by park, ride, horizon, and season before claiming
  an improvement; demo accuracy is not evidence of live prediction quality.
* Add an authorized historical ride export when a provider makes one available.
  Preserve its provenance and sampling grain separately.
* Add actual pedestrian routing only when ride coordinates/path data and usable
  licensing are available. Current walking buffers are explicit user estimates.
* Add authenticated accounts and opt-in external notifications for a public,
  multi-user product. Current profiles share local application state.
* For larger deployments, move raw history itself to object storage and load
  the modeled schema into an external warehouse. Snowflake
  SQL profiles alone do not provide that infrastructure.
