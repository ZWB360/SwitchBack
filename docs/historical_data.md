# Historical data and provenance

The requested start date is **January 1, 2026**. Coverage depends on the source
and data grain; an old weather record cannot substitute for a ride wait.

| Dataset | Actual available coverage in this project | Grain and limitation |
| --- | --- | --- |
| Queue-Times live collection | From local collection beginning September 9, 2026; global expansion September 10 | Ride observations and every collection attempt. No earlier records are invented. |
| RopeDropNews crowd calendars | 210 imported rows across seven parks, August 10 through September 9, 2026, on the initial September 10 import | Daily park-average posted waits and sample counts. These never enter the ride observation fact table. |
| Open-Meteo ERA5 archive | 839,232 downloaded hourly rows across all 141 parks, January 1 through September 5, 2026; subsequent daily gaps resume automatically | Hourly reconstructed weather, with actual download time retained. Check Enrichment status for completed coverage and provider errors. |
| Nager.Date holidays | Supported park countries, 2026 and 2027 | Country calendars with regional scope retained; not a complete local events calendar. |
| Synthetic demonstration | 28 generated days, eight parks | Clearly labeled simulation, separate from every live source. |

The [Queue-Times API guide](https://queue-times.com/pages/api) documents current
five-minute snapshots and a park catalogue. Although the provider describes a
historical database, its free documented API exposes no date-range history
endpoint. January-to-present ride history could not be obtained through that API.

The [RopeDropNews open-data project](https://github.com/RopeDropNews/theme-park-open-data)
publishes downloadable crowd-calendar CSVs under CC BY 4.0. The importer uses
explicit verified mappings for Magic Kingdom, EPCOT, Hollywood Studios, Animal
Kingdom, Disneyland, California Adventure, and Epic Universe. On the initial
request, those endpoints returned about one month, not the entire requested year.
Source evidence, retrieval time, SHA-256, per-park coverage, and parse errors are
stored alongside normalized daily Parquet. Missing dates remain missing.

```bash
uv run ridequeues history --since 2026-01-01
uv run ridequeues enrich
```

The hourly enrichment worker repeats these imports with caching and resumes
missing weather archive dates. Inspect `state/history_status.json`, the
`enrichment/history` directory, and the dashboard's context/health panels. Source
errors affect that park/provider independently and do not discard previous data.

Published third-party historical dataset links were also checked, but sampled
files required sign-in and no accessible year-to-date 2026 ride archive was
validated. The project does not bypass access restrictions or scrape historical
pages as a substitute for a supported export. An authorized provider export can
be added as a new typed ingestion adapter with its own source identity, license,
evidence, and timestamp semantics.

See [enrichment sources](enrichment_sources.md) for weather/calendar attribution,
service terms, and point-in-time availability. Backtests cannot use a January
weather reconstruction downloaded in September as if it were known in January.
