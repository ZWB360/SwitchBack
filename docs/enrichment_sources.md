# Registry and public enrichment

Queue collection and enrichment run independently. The registry tracks every park
in the provider catalogue, including parks that have not yet produced a queue
snapshot. `RQ_PARK_SELECTION_MODE=all` enables automatic selection of new parks;
`yaml` preserves the explicit IDs in `parks.yml`. Explicit pauses survive catalogue
refreshes. Park and ride overrides require an actor and reason, retain source
values, and append an audit event. Demo datasets reject these live mutations.

The operational databases are `state/registry.sqlite` and
`state/enrichment.sqlite` under `RQ_DATA_DIR`. Back up these alongside raw data:
they contain pauses, curation, collection heartbeats, and resumable enrichment
cursors. Immutable Parquet snapshots remain under `raw/park_registry`,
`raw/ride_overrides`, `raw/cycle_log`, `raw/weather`, `raw/holidays`, and
`raw/operating_hours`. Optional schema evolution adds versioned empty schema files
without changing old evidence. Collection heartbeats update after every attempted
park; start and finish summaries are also appended to Parquet.

## Running it

Set these variables for a live dataset, then run the command from the repository
root. Weather is disabled by default in `Settings`; holidays are enabled by
default. The archive start defaults to January 1 of the current UTC year.

```dotenv
RQ_DATA_DIR=data/live
RQ_PARK_SELECTION_MODE=all
RQ_WEATHER_ENABLED=true
RQ_WEATHER_ARCHIVE_START=2026-01-01
RQ_WEATHER_REFRESH_MINUTES=60
RQ_ENRICHMENT_REQUEST_DELAY_SECONDS=2
RQ_HOLIDAYS_ENABLED=true
```

```bash
uv run ridequeues enrich
uv run ridequeues enrich --no-archive
uv run ridequeues enrichment-watch
```

The registry must first be synchronized by queue collection, or bootstrapped from
the existing validated `state/catalogue.json` through `registry.sync_catalogue`.
An empty registry produces no park weather requests. The command reports counts
and independent provider/park errors. Rerunning resumes missing archive days and
uses cached forecasts, holiday years, and published schedules. Run one enrichment
worker for a data directory; provider request starts are paced across processes.

All enrichment requests identify the application with
`RideQueues/0.2 (public data enrichment)`. The configured private queue collector
contact is never sent to these providers. Response bodies and retrieval metadata
are retained under `raw/enrichment_evidence`, including unsuccessful HTTP
responses. Requests retry transient failures with bounded backoff; a long
`Retry-After` defers the affected request.

## Weather

[Open-Meteo's forecast API](https://open-meteo.com/en/docs) supplies hourly
temperature, precipitation, weather codes, and wind speed. Requests explicitly
select UTC Unix timestamps, Celsius, millimetres, and kilometres per hour. The
application requests up to 16 forecast days and seven recent days, refreshes the
forecast cache hourly by default, and preserves missing values.

[Open-Meteo's historical weather API](https://open-meteo.com/en/docs/historical-weather-api)
supplies ERA5 reanalysis. This is reconstructed historical weather, not park
measurements or historical queue waits. The collector requests `models=era5`
from the configured start through five days before today, validates the complete
hourly interval, and advances its coverage cursor only after durable publication.

`valid_at` is the weather hour. `observed_at` and `available_at` are the actual
response receipt time. A January weather row downloaded in September therefore
becomes available in September. It must not be presented as a feature known to a
January forecast. Historical backtests require `available_at <= forecast_origin`;
the weather archive cannot manufacture historical forecast availability. Rows
retain `dataset_kind=forecast` or `reanalysis` and the source endpoint. Request
parameters and the provider's returned grid coordinates remain in raw evidence;
the normalized row coordinates identify the requested park location.

Suspect source geography is flagged for review. Enrichment skips flagged parks
rather than choosing replacement coordinates or timezones. A reviewed override
can correct effective metadata while preserving source values and an audit trail.
Weather read APIs filter UTC dates; convert to the park timezone for local views.

Attribute displayed weather to Open-Meteo. Its current
[free API terms](https://open-meteo.com/en/terms) require noncommercial use and
CC-BY 4.0 attribution, with limits below 10,000 calls/day, 5,000/hour, and
600/minute. Large time ranges may count as multiple API calls. Request pacing and
caches reduce load but are not an account-wide quota meter. Recheck provider
terms and choose suitable access before a commercial deployment or larger scope.

## Holidays

[Nager.Date's public API](https://date.nager.at/api/v3/AvailableCountries) provides
the supported-country catalogue. Holiday data is fetched from
`/api/v3/PublicHolidays/{year}/{countryCode}` and cached for 30 days. The
application collects each selected country's years from the archive start
through next year; unsupported countries remain explicitly unavailable.

National scope, regional subdivisions, and provider entry types are preserved.
A regional observance is not automatically assigned to a park: subdivision
metadata is not sufficiently complete for that inference. This is not a complete
school-holiday, local-event, or park-special-event calendar. All rows retain the
provider and actual retrieval/availability timestamps. Attribute calendars to
Nager.Date, and display regional entries with their scope.

## Published operating hours

[ThemeParks.wiki's documented API](https://github.com/ThemeParks/ThemeParks_Python)
provides destination/entity metadata and published schedules. The collector
requires one normalized exact-name match against the source name or an audited
display-name override, and verified provider coordinates within five kilometres
of the park. Ambiguous names, missing entities, suspect geography,
and coordinate disagreements remain unmapped. It does not guess provider IDs.

The directory is cached seven days, entity metadata 30 days, and schedules six
hours. The UI read API returns schedules retrieved within the last 24 hours.
`verified=true` describes the cross-provider entity match; it does not claim
direct confirmation from a park operator. Label the display **Published operating
hours · matched provider**, attribute ThemeParks.wiki, and retain the exact entity
schedule URL and receipt time.

Only explicit `OPERATING` intervals with `interval_valid=true` can constrain a
plan. Malformed individual entries remain in raw evidence with
`interval_valid=false`, `validation_error`, and their original `payload_json`;
other valid entries from the same response remain usable. Original inconsistent
dates are never silently advanced to a later day. Null info/closed intervals are
preserved without fabricating opening or closing times. The current documented
[schedule types](https://themeparks.github.io/parksapi/enums/ScheduleTypeEnum.html)
also include `EXTRA_HOURS`, `INFO`, `PRIVATE_EVENT`, and `TICKETED_EVENT`; these do
not automatically mean general admission. Unknown types remain evidence. Missing
entries do not prove that a park is closed. Offset-aware timestamps are checked
against the supplied IANA timezone and local calendar date. Valid intervals and
parseable but inconsistent timestamps are stored in UTC, with the latter clearly
flagged as unusable. Published hours can change after collection.

## Verification boundary

Recorded Queue-Times and published-schedule fixtures, mocked HTTP responses,
restart/concurrency tests, malformed payload tests, and point-in-time timestamp
tests cover these interfaces. Bounded public API schema probes verified the
Open-Meteo forecast, Nager.Date, and ThemeParks.wiki response shapes on September
10, 2026. A complete live archive backfill is an operational job: inspect its
reported coverage and errors instead of interpreting successful unit tests as a
claim of downloaded data.
