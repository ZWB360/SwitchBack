# Recorded source fixtures

The initial JSON fixtures are unchanged copies of verified API discovery captured
on 2026-09-09 UTC. The original response headers, receipt timestamps, hashes, and
usage guidance are recorded in `docs/discovery/20260909T033932Z/manifest.json` and
`docs/api_schema.md`.

- `parks.json`: the complete 141-park catalogue.
- `queue_times_mixed.json`: Alton Towers, ID 1; both nested and top-level rides.
- `queue_times_top_level.json`: Tokyo DisneySea, ID 275; empty lands array.

Tests use an in-memory HTTP transport and never contact Queue-Times.com.

`themeparks_efteling_excerpt.json` is an abridged, unchanged two-entry excerpt
from `https://api.themeparks.wiki/v1/entity/30713cf6-69a9-47c9-a505-52bb965f01be/schedule`,
received on 2026-09-10 UTC with HTTP 200 and the generic
`RideQueues/0.2 (public data enrichment)` User-Agent. The matched park entity
reported 51.649515, 5.043776 and `Europe/Amsterdam`. It is a published third-party
schedule, not a claim of direct official confirmation.

`queue_times_bellewaerde_unknown.json` and `queue_times_walibi_unknown.json` are
complete HTTP 200 response bodies retained by the live collector on 2026-09-10 at
07:42:09.834531 UTC and 07:42:17.824482 UTC respectively. Sources are
`https://queue-times.com/parks/276/queue_times.json` and
`https://queue-times.com/parks/14/queue_times.json`. They contain 36 and 16 rides
with explicit null status and wait values. These are unknown provider values,
never evidence of zero waits or a closed ride. Tests also cover explicit null
source update times while continuing to reject absent required keys.

`themeparks_carowinds_mixed.json` is the complete retained HTTP 200 schedule
response from `https://api.themeparks.wiki/v1/entity/24cdcaa8-0500-4340-9725-992865eb18d6/schedule`
on 2026-09-10. Its 14 entries contain four valid and ten inconsistent intervals,
mostly same-date midnight closing timestamps earlier than their evening opening.
The fixture preserves those source dates unchanged. Tests verify that valid days
remain available while invalid intervals are flagged and excluded from planning.
