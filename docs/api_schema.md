# Queue-Times API discovery

Phase 1, verified on **2026-09-09 UTC** (2026-09-08 in America/Los_Angeles).
This document describes the saved live responses and distinguishes observations
from provider guarantees. The implementation now follows these discovery findings;
see the [README](../README.md) for the complete application and run commands.

## Evidence and scope

Fetched the [park catalogue](https://queue-times.com/parks.json) once, then fetched
`https://queue-times.com/parks/{park_id}/queue_times.json` once for each of the eight
selected parks. Every request returned HTTP 200 with
`Content-Type: application/json; charset=utf-8`, without authentication.

The catalogue was received at `2026-09-09T03:39:33.3430572+00:00`. Queue responses
were received between `2026-09-09T03:40:17.4877202+00:00` and
`2026-09-09T03:40:33.2688537+00:00`. Requests were sequential, with a two-second
pause before each park request. The one-off discovery User-Agent was
`RideQueues/0.1 (manual API schema discovery)`. No scheduled collection was running
during this discovery capture.

All nine unmodified JSON response bodies are in
[discovery/20260909T033932Z/](discovery/20260909T033932Z/). The
[manifest](discovery/20260909T033932Z/manifest.json) records URLs, request and
receipt times, status codes, response headers, User-Agent, and SHA-256 hashes.
The [profile](discovery/20260909T033932Z/profile.json) is derived from those bodies
and records field types, missing/null counts, and per-park measurements.

The catalogue contains **17 groups and 141 parks**. The eight queue responses
contain **51 lands and 311 ride entries**. These are one-time counts, not fixed
limits. Only the eight selected parks' queue schemas were inspected; the other
133 parks' queues were not fetched. No HTML was used as a park or wait-data source;
web reading was limited to API guidance and investigating usage terms.

## API guidance, terms, and request policy

The [official API guidance](https://queue-times.com/pages/api), read on the
verification date, describes a free live API, a five-minute data refresh cadence,
and UTC timestamps. It requires a prominent linked attribution:
**[Powered by Queue-Times.com](https://queue-times.com/)**. Sponsorship is invited,
not required. The future dashboard must render this visible link in a shared
footer on every page, including empty-data and error states.

**No numeric request quota or minimum inter-request interval is stated on that
guidance page.** A five-minute source refresh is not a published requests-per-minute
limit. No `Retry-After` or rate-limit headers appeared in the nine successful
responses. Neither observation establishes unlimited access. The catalogue's
observed cache policy was `max-age=300, public`; each queue response used
`max-age=60, public`. HTTP cache lifetime is distinct from source refresh cadence.

A search-indexed **Terms of Content Use** notice on
[ordinary site pages](https://queue-times.com/en-US/parks/66/rides/6237) describes
personal, non-commercial website use; restricts substitute, competing, and
revenue-harming uses; and prohibits bypassing automated-access controls. This
notice appeared in search results but was not exposed in subsequent live text
extraction. No separate, stable API terms page was identified. Its scope relative
to the explicit API invitation is not resolved by the API guide. This discovery
does not establish a commercial redistribution license. The intended local
analysis can be developed against the documented JSON interface; commercial
redistribution would need that scope clarified with the provider.

The following **project policies** informed the implemented collector; they are
not claims about a provider quota:

- Poll each selected park every 300 seconds. Use sequential requests and a
  configurable delay of **2 seconds** between requests, including retry attempts.
  Eight parks produce 96 routine queue requests/hour, excluding retries.
- Coordinate pacing across concurrent local collector processes; a separate
  per-process sleep alone would allow overlapping runs to multiply request rate.
  Cache the catalogue locally and refresh it daily or explicitly on demand.
- Use bounded exponential backoff with jitter for 5xx responses and timeouts.
  Honor `Retry-After` on 429/503 responses, accepting seconds or an HTTP date;
  defer the park if the requested pause exceeds the cycle's retry budget. Do not
  bypass blocks, repeatedly retry ordinary 4xx responses, or disable TLS checks.
- Require a real contact address in configuration for the production collector's
  descriptive User-Agent. The manual discovery agent above did not invent one.
- Use JSON endpoints exclusively for data collection. Keep attribution visible
  when these data are displayed, and revisit the guidance if provider policy changes.

## Confirmed wire schema

Types below are JSON types. Every listed field was present and non-null in every
applicable sampled object, and no additional fields appeared. This does **not**
prove future non-nullability, requiredness, ID stability, or an exhaustive schema
for all parks. Arrays can be empty. Names contain Unicode; decode JSON as UTF-8.

### `GET /parks.json`

Root: an **array of park-group objects**, with no enclosing metadata or pagination
object in the observed response.

| Path | Observed type | Meaning / handling |
| --- | --- | --- |
| `[].id` | integer | Park-group ID; a separate namespace from park IDs. |
| `[].name` | string | Provider's group label; not always an actual operator. |
| `[].parks` | array of objects | Parks assigned to this group. |
| `[].parks[].id` | integer | Park ID used in the queue endpoint. |
| `[].parks[].name` | string | Display name from the provider. |
| `[].parks[].country` | string | Free-text label; for example `England`, not an ISO code. |
| `[].parks[].continent` | string | Present in all 141 parks; omitted from the initial assumptions. |
| `[].parks[].latitude` | **string** | Decimal coordinate encoded as text. |
| `[].parks[].longitude` | **string** | Decimal coordinate encoded as text. |
| `[].parks[].timezone` | string | IANA-style timezone identifier supplied by the provider. |

The park object has no `operator` or `group_id` field. To populate the requested
dimension, carry the enclosing group's ID and name while flattening the catalogue.
For Efteling and Phantasialand, that name is `Other`; do not pretend it identifies
their actual operator. Preserve source coordinates before converting to numbers
for modeled `lat`/`lon` columns. Treat catalogue geography as source metadata,
not independently verified geography.

### `GET /parks/{park_id}/queue_times.json`

Root: an **object with `lands` and `rides` arrays**.

| Path | Observed type | Meaning / handling |
| --- | --- | --- |
| `lands` | array of objects | Land/group containers; empty for Tokyo DisneySea. |
| `lands[].id` | integer | Land ID. |
| `lands[].name` | string | Land/group label, not necessarily a physical themed land. |
| `lands[].rides` | array of objects | Entries associated with that land/group. |
| `rides` | array of objects | Entries outside the supplied land/group containers. |
| either ride location: `id` | integer | API ride/queue-entry ID. |
| either ride location: `name` | string | Entry display name. |
| either ride location: `is_open` | boolean | Reported open status, with no closure reason. |
| either ride location: `wait_time` | integer | Posted wait in minutes; observed range 0–120. |
| either ride location: `last_updated` | string | ISO 8601 timestamp, always `YYYY-MM-DDTHH:MM:SS.000Z` in this capture. |

Flatten **both** ride locations, attaching `park_id` from the requested URL.
Nested entries inherit their enclosing land ID and name. Top-level entries have
no supplied land; use null land attributes in normalized rows, rather than
inventing a source land. The queue body contains **no park ID, park name, timezone,
response timestamp, operating hours, or historical readings**.

`last_updated` maps to `source_updated_at`, parsed as a timezone-aware datetime
and normalized to UTC. Generate `observed_at` when the full response is received,
before parsing/writing, and attach the same value to all rows from that response.
Never substitute the HTTP `Date` header, file timestamp, or source timestamp for
collector receipt time. The discovery manifest's `received_at_utc` is the receipt
marker measured immediately after the download command completed; its clock also
includes that command's output-file handling.

Different rides within one park can have different `last_updated` values. The
guide does not define whether that field changes on every upstream check or only
when a state changes. One sample cannot establish either behavior.

## Verified default park selection

IDs and exact API names below come from the
[saved catalogue](discovery/20260909T033932Z/parks.json). Each ID also returned a
successful queue response.

| Requested park | ID | Exact API name | Group ID / name | API timezone |
| --- | ---: | --- | --- | --- |
| Efteling | 160 | Efteling | 9 / Other | Europe/Berlin |
| Europa-Park | 51 | Europa-Park | 17 / Europa-Park | Europe/Berlin |
| Phantasialand | 56 | Phantasialand | 9 / Other | Europe/Berlin |
| Disneyland Paris | 4 | Disneyland Park Paris | 2 / Walt Disney Attractions | Europe/Paris |
| Alton Towers | 1 | Alton Towers | 6 / Merlin Entertainments | Europe/London |
| Islands of Adventure | 64 | Islands Of Adventure At Universal Orlando | 12 / Universal Parks & Resorts | America/New_York |
| Magic Kingdom | 6 | Disney Magic Kingdom | 2 / Walt Disney Attractions | America/New_York |
| Tokyo DisneySea | 275 | Tokyo DisneySea | 2 / Walt Disney Attractions | Asia/Tokyo |

“Disneyland Paris” is interpreted here as **Disneyland Park Paris, ID 4**. The
catalogue separately lists **Disney Adventure World Paris, ID 28**. There is no
single resort-wide queue endpoint identified by this discovery; ID 28 is not
included in the eight-park default. No guessed numeric IDs were supplied in the
request, so these are verified selections rather than corrections to supplied IDs.

Efteling's source timezone really is `Europe/Berlin`, even though its country is
`Netherlands`. Retain the source value; do not silently replace it with
`Europe/Amsterdam` based on country. Later timezone conversions must use an IANA
timezone database and retain offset-aware instants. Geography corrections, if
needed, belong in explicit, documented overrides rather than rewritten raw data.

### Ride placement observed in the eight responses

| Park ID | Lands | Rides inside lands | Top-level rides | Total entries |
| ---: | ---: | ---: | ---: | ---: |
| 160 | 7 | 43 | 0 | 43 |
| 51 | 17 | 38 | 0 | 38 |
| 56 | 7 | 34 | 0 | 34 |
| 4 | 5 | 42 | 0 | 42 |
| 1 | 3 | 45 | 3 | 48 |
| 64 | 5 | 27 | 1 | 28 |
| 6 | 7 | 43 | 1 | 44 |
| 275 | 0 | 0 | 34 | 34 |
| **Total** | **51** | **272** | **39** | **311** |

## Recorded sample payloads

These are **abridged, valid JSON excerpts from the saved responses**. Entries were
omitted for readability; retained values were not fabricated or changed. The
linked source files contain the full original bodies.

Catalogue excerpt from [parks.json](discovery/20260909T033932Z/parks.json):

```json
[
  {
    "id": 9,
    "name": "Other",
    "parks": [
      {
        "id": 160,
        "name": "Efteling",
        "country": "Netherlands",
        "continent": "Europe",
        "latitude": "51.650278",
        "longitude": "5.048056",
        "timezone": "Europe/Berlin"
      }
    ]
  }
]
```

Mixed placement excerpt from
[Alton Towers](discovery/20260909T033932Z/queue_times_1.json):

```json
{
  "lands": [
    {
      "id": 88,
      "name": "Cbeebies Land",
      "rides": [
        {
          "id": 15076,
          "name": "Big Fun Showtime",
          "is_open": false,
          "wait_time": 0,
          "last_updated": "2026-09-09T03:39:29.000Z"
        }
      ]
    }
  ],
  "rides": [
    {
      "id": 17522,
      "name": "CARGO GLOBAL EATS Street food",
      "is_open": false,
      "wait_time": 0,
      "last_updated": "2026-09-09T03:39:29.000Z"
    }
  ]
}
```

Top-level-only excerpt from
[Tokyo DisneySea](discovery/20260909T033932Z/queue_times_275.json):

```json
{
  "lands": [],
  "rides": [
    {
      "id": 13559,
      "name": "Anna and Elsa's Frozen Journey",
      "is_open": true,
      "wait_time": 120,
      "last_updated": "2026-09-09T03:36:09.000Z"
    }
  ]
}
```

For the DisneySea example, receipt time was
`2026-09-09T03:40:33.2688537+00:00`, approximately **264.27 seconds after** its
source timestamp. Those two instants must remain separate in raw rows.

## Corrections, omissions, and implications

The proposed endpoints, outer nesting, and five ride fields were correct.
Discovery adds the following details that affect implementation:

1. **Coordinates are JSON strings**, and parks also contain `continent`. Groups
   and lands each have their own `id` and `name`. Group labels include `Other`;
   they are not an authoritative operator dimension.
2. **Top-level rides are populated in practice**, not merely a theoretical edge
   case. Ignoring them would lose 39 entries in these samples, including every
   Tokyo DisneySea entry. Both paths have the same observed ride field types.
3. **A “ride” is an API entry, not necessarily one physical ride.** Alton Towers
   includes a food outlet, exhibition, and bar among its top-level entries.
   Efteling exposes Danse Macabre (`14114`) and Danse Macabre Single-rider
   (`14163`) separately. Keep every raw entry, but use an explicit, curated
   inclusion/type mapping for physical-ride comparisons, stable baskets, and
   operating-hours denominators. The API has no ride-type or queue-type field.
4. **Zero wait does not imply closure.** Nine entries were open with zero wait.
   All sampled closed entries had zero wait, but that is an observation rather
   than a guaranteed invariant. Preserve `is_open` independently of wait minutes.
5. **Old timestamps can coexist with HTTP success and open status.** At Islands
   of Adventure, entry `17607` reported open with
   `last_updated = 2026-09-06T15:41:30.000Z`, approximately **59.98 hours** before
   receipt. Its park also had entries updated about four minutes before receipt.
   Disneyland Paris's source timestamps were about 5.67 hours old during this
   nighttime capture. Evaluate freshness per entry; an old closed nighttime
   snapshot is not proof of a broken feed. One poll cannot prove that a timestamp
   has stopped advancing, or establish the cause of age.
6. **Raw observations and distinct source readings are different grains.** No
   duplicate ride IDs appeared within or across the eight captured responses.
   This does not prove global uniqueness or lifecycle stability. The provider
   does not guarantee that `(ride_id, last_updated)` uniquely determines all
   fields across time. Preserve every poll for the requested dedup rule and
   surface conflicting payloads for the same source key rather than hiding them.
7. **Missing business attributes cannot be recovered from these responses.**
   There are no operating schedules, closure reasons, seasonal/retired flags,
   physical-ride types, measured waits, attendance, or historical/backfill
   parameters. Inferring hours and downtime requires repeated observations;
   absence of an entry alone does not prove retirement. Lost collection history
   cannot be reconstructed from these two live endpoints.

Posted waits are reported estimates, not measured experience; they cannot tell
us how long a particular guest waited or quantify operator padding. Availability,
downtime, seasonal closure, and crowd indices will be documented inferences, not
directly supplied facts.

## Validation completed and phase-2 handoff

Verified all nine saved-body SHA-256 hashes, parsed every body as JSON, and profiled
all observed objects. All 311 ride timestamps parsed with explicit UTC offsets.
There were no missing/null fields, duplicate sampled ride IDs, or wait values
outside 0–600 in this capture. These are discovery checks; no collector test suite
had been implemented at that point. The completed offline suite is now in `tests/`.

Phase 2 should reuse these recordings as offline parsing fixtures, including
mixed and top-level-only placement. Add deliberately modified fixtures for nulls,
missing fields, schema changes, malformed timestamps, 429/5xx responses, timeouts,
and outliers; identify those as synthetic rather than recorded. Validate required
types with Pydantic v2, require aware timestamps, preserve unexpected fields in
the raw evidence, and report schema problems per park. A numeric wait outlier
must remain available for quality flags, not cause silent row loss.

The original path ending in `{HHMMSS}.parquet` can collide when concurrent cycles
write the same park in the same second. Before landing data, phase 2 must resolve
that with a collision-safe filename suffix and atomic publication, while retaining
the requested `park_id`/UTC `dt` Hive partitions. Successful empty responses also
need a snapshot artifact and collection-log row, even when there are no ride rows.

The subsequent implementation includes the collector, Parquet landing,
`collection_log`, configuration, tests, warehouse, and dashboard. The user later
authorized completion through all phases without review stops.

[Powered by Queue-Times.com](https://queue-times.com/)
