# Presenting the project

A short walkthrough for a technical interview or portfolio review:

1. Open the dashboard's **Live data** mode and Park directory. Show all 141
   provider parks, a fresh queue feed, a successful empty feed, and an unknown
   source state. Explain why a successful request and usable data are different.
2. Open Ride explorer, Park patterns, Downtime, and Compare parks. Show source
   timestamps, gaps, basket coverage, and the distinction between posted waits,
   inferred operating behavior, and actual guest waiting time.
3. Switch to the labeled **Sample demo**, open Trip planner, and compare
   persistence, seasonal, and adaptive estimates. Show chronological held-out
   errors and paired-origin comparisons. Persistence can win; model complexity
   is not automatically an improvement.
4. Create a local profile, favorite rides, configure an in-app threshold/reopening
   watch, and save a plan with priorities and a break. Show the explicit fallback
   when live seasonal history is insufficient.
5. In Data workbench, export a weekly HTML/CSV report bundle. Open the read-only
   API documentation on localhost:8502/docs and show the same versioned dataset.
6. Open Data health and the registry audit. Explain independent collection/model
   workers, immutable evidence, incremental repair of late/repeated readings,
   safe publication, and the tested backup/restore path.
7. Open `infra/azure/` and the backup walkthrough. Explain incremental archives
   against a ledger, upload confirmation by size and MD5, count-based retention,
   storage tiering, and why unattended jobs use a certificate service principal
   instead of a person's MFA sign-in. Show the Terraform plan and the recorded
   restore-from-Azure test.
8. Show source context: all 141 parks have hourly weather, including January onward
   ERA5 reanalysis; published schedules are verified by name and geography.
   Invalid schedule intervals remain flagged. External daily park history stays
   separate from ride-level facts and has explicit limited coverage.

## Resume bullet drafts

* Built a Python/Parquet/DuckDB/dbt/Dagster data platform ingesting all 141 public
  theme-park feeds with immutable evidence, audited metadata curation, independent
  workers, incremental repair, and atomic analytical publication; reduced a warm
  local warehouse refresh from 166 seconds to 27.6 seconds at the measured workload.
* Delivered a ten-view Streamlit application with queue trends, downtime analysis,
  park comparisons, trip planning, local alerts, attributed weather/calendar
  enrichment, exportable reports, and a documented read-only FastAPI service.
* Implemented 15/30/60-minute model comparisons with chronological validation,
  point-in-time feature availability, calibrated residual ranges, and explicit
  cold-start behavior; verified a full source backup restore and warehouse rebuild.
* Replaced 30 GB of same-disk full backups with daily incremental, checksummed
  archives uploaded to Azure Blob Storage, with infrastructure in Terraform and a
  certificate-authenticated service principal limited to one container; verified
  by restoring 2.5 million files from Azure and rebuilding a warehouse that matched
  19.5 million live raw readings.

Use measured facts and your own contribution wording. These are project bullets,
not claims of paid production usage, prediction improvements, attendance modeling,
or a deployed cloud application; only backup storage runs in Azure. See [validation](validation.md) for current test
results and [deployment](deployment.md) for the remaining target-host step.
