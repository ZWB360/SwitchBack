# Park coverage and management

The live configuration collects **all 141 parks in the Queue-Times catalogue**
verified September 10, 2026, including all 69 entries tagged North America.
This covers every available provider feed, not every operating theme park.
Empty or seasonal feeds stay visible without invented rides or opening status.

`RQ_PARK_SELECTION_MODE=all` automatically discovers newly listed provider parks.
The collector refreshes catalogue metadata daily and synchronizes an audited
SQLite registry. Park directory displays available metadata even before a park
produces a queue observation.

Use **Park directory** in **Live data** to search by region, country, operator,
and name, inspect geography, pause/resume collection, or curate metadata.
Changes require an actor and reason and retain the original provider values.
Explicit pauses persist across catalogue refreshes. Ride metadata forms allow
classification and comparison-basket inclusion; missing classifications remain
visible. Collection changes take effect at the next cycle; model changes appear
after publication. Pausing never deletes historical data.

For a manually limited selection, set `RQ_PARK_SELECTION_MODE=yaml` and edit
`parks.yml`:

```yaml
parks:
  - id: 16
    name: Disneyland
    enabled: true
```

Use numeric IDs from the [provider catalogue](https://queue-times.com/parks.json),
not newly invented IDs. Names are human-readable labels. The collector rereads
selection each cycle. A file baked into a container requires image replacement
to receive edits; the Compose configurations mount this file directly.

The **Sample demo** remains eight parks with simulated history. Selecting Live
data shows the global registry. Neither switching modes nor adding a park can
create missing historical observations.

At two-second shared request pacing, 141 requests take at least 4.7 minutes,
plus network/retry time. The five-minute interval is a target; the lightweight
runner does not overlap cycles when one exceeds it. Collection and model refresh
now have separate workers. Inspect cycle expected/attempted/successful counts,
source freshness, and worker status in Data health. A successful request does not
mean an upstream ride timestamp is fresh.

See [operations](operations.md) for startup and [historical data](historical_data.md)
for actual backfill availability.
