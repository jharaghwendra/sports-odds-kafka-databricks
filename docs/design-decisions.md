# Design decisions

Each record states the context, the decision and its consequences. The table-level specification that follows
from these decisions is in [`../schemas/bronze-silver-gold.md`](../schemas/bronze-silver-gold.md).

| # | Decision | Status |
|---|---|---|
| [DD-01](#dd-01-unity-catalog-layout) | One catalog per environment; one schema per medallion layer | Accepted |
| [DD-02](#dd-02-bronze-is-an-immutable-kafka-log) | Bronze is an immutable, append-only copy of every Kafka record | Accepted |
| [DD-03](#dd-03-json-parsing-in-bronze-contract-validation-in-silver) | Bronze checks only JSON parsing; Silver enforces the contract | Accepted |
| [DD-04](#dd-04-silver-holds-valid-rows-only-invalid-rows-go-to-quarantine) | Silver holds valid rows only; every invalid record goes to quarantine | Accepted |
| [DD-05](#dd-05-quarantine-reason-codes) | Fixed quarantine reason codes | Accepted |
| [DD-06](#dd-06-deduplication-by-event_id-on-kafka-time) | Deduplicate by `event_id` with a watermark on Kafka time, not event time | Accepted |
| [DD-07](#dd-07-current-state-ordering) | Current state ordered by `producer_sequence`, then event time, then offset | Accepted |
| [DD-08](#dd-08-price-rule-for-suspended-selections) | `decimal_price > 1` always, including suspended selections | Accepted |
| [DD-09](#dd-09-fields-outside-the-contract) | No Silver columns without a contract field (corners removed) | Accepted |
| [DD-10](#dd-10-odds-metrics-use-a-fixture-dimension) | Odds metrics get sport/competition from a fixture dimension | Accepted |
| [DD-11](#dd-11-trading-kpis-and-feed-health-are-separate) | Invalid-event counts belong to feed health, not trading KPIs | Accepted |
| [DD-12](#dd-12-lateness-ordering-and-latency-definitions) | Lateness and ordering measured relative to the stream; latency on Kafka time | Accepted |
| [DD-13](#dd-13-consumer-lag-monitoring) | Consumer lag from pipeline/query progress metrics, not consumer groups | Accepted |
| [DD-14](#dd-14-physical-layout) | Liquid clustering instead of partitioning | Accepted |
| [DD-15](#dd-15-producer_sequence-semantics) | `producer_sequence` is per fixture, shared across both topics | Accepted |

---

## DD-01: Unity Catalog layout

**Context.** Environments must be isolated, and the Free Edition workspace offers a single workspace.

**Decision.** One catalog per environment, `sports_odds_dev` and `sports_odds_prod`, each with three layer schemas
(`bronze`, `silver`, `gold`) plus `ops` for operational tables such as the pipeline event log. Table names do not
repeat the layer (`sports_odds_dev.silver.livegame_events`, not `silver.silver_livegame_events`). The Asset Bundle
manages the schemas and the pipeline. The catalog is a prerequisite, created once per environment, because on
Free Edition catalogs on Default Storage can only be created in the UI. Both targets use identical schema names;
the dev target uses development pipeline settings without `mode: development`, which would prefix the schema
names.

**Consequences.** Environment isolation comes from catalogs and grants. In a multi-workspace setup the same
layout maps one-to-one onto separate workspaces. BI users get `USE` + `SELECT` on `gold` only.

## DD-02: Bronze is an immutable Kafka log

**Context.** Kafka retention is 7 days. Replay, audit and reprocessing need the original records for longer.

**Decision.** `bronze.sports_events` stores every Kafka record exactly once, keyed by
`(kafka_topic, kafka_partition, kafka_offset)`: the raw value as text, the key, the headers and the Kafka
metadata. Rows are never updated or deleted by the pipeline. Malformed records are kept.

**Consequences.** Silver and Gold can be rebuilt from Bronze without Kafka. Lineage from any Gold row back to the
exact Kafka record is always possible.

## DD-03: JSON parsing in Bronze, contract validation in Silver

**Context.** The original spec put `invalid_contract` in Bronze, while validation was described as a Silver
responsibility.

**Decision.** Bronze sets `parse_status` to `parsed` or `invalid_json` only, and extracts a few fields
best-effort (`event_type`, `event_id`, `fixture_id`, `schema_version`, `provider_event_time`,
`producer_sequence`), all nullable. All contract and business rules run in Silver.

**Consequences.** Bronze ingestion never fails or drops data because of content. Rule changes affect only Silver
and can be re-applied to historical Bronze data.

## DD-04: Silver holds valid rows only; invalid rows go to quarantine

**Context.** The original Silver tables carried `is_valid` and `quarantine_reason`, which made it unclear whether
invalid rows lived in Silver, quarantine, or both.

**Decision.** Every Bronze record is routed to **exactly one** of `silver.livegame_events`,
`silver.liveodds_events` or `silver.sports_events_quarantine`. Silver event tables contain only rows that pass
every rule, so `is_valid` and `quarantine_reason` are removed from them.

**Consequences.** Downstream consumers never filter out invalid rows. Reconciliation is a simple invariant:

```text
bronze records = livegame rows + liveodds rows + duplicates removed + quarantine rows
```

## DD-05: Quarantine reason codes

**Decision.** Quarantine rows carry an array of every failed rule (`quarantine_reasons`) and the first one
(`primary_reason`). The codes are fixed:

| Reason code | Rule failed | Producer fault that triggers it |
|---|---|---|
| `invalid_json` | Value is not a JSON object | `invalid_json` |
| `unknown_event_type` | `event_type` missing, not `livegame`/`liveodds`, or not matching the topic | — |
| `unsupported_schema_version` | `schema_version` is not `1.0` | `wrong_schema_version` |
| `missing_event_id` | `event_id` missing or empty | — |
| `missing_fixture_id` | `fixture_id` missing or empty | `missing_fixture_id` |
| `missing_required_field` | Any other field required by the contract is missing | — |
| `invalid_event_time` | `provider_event_time` missing or not a timestamp | — |
| `invalid_sequence` | `producer_sequence` missing or below 1 | — |
| `invalid_status` | Live-game `status` not in `scheduled`, `live`, `suspended`, `finished` | `unknown_status` |
| `negative_clock` | `clock_seconds` below 0 | `negative_clock` |
| `negative_score` | A score below 0 | — |
| `invalid_price` | `decimal_price` missing or not above 1.0 | `non_positive_price` |

**Consequences.** Every producer fault has an expected reason code, so end-to-end tests can compare the
`synthetic-fault` Kafka header with the quarantine result row by row.

## DD-06: Deduplication by `event_id` on Kafka time

**Context.** A watermark on **event time** makes Spark's stateful deduplication silently **drop** records whose
event time is older than the watermark. That would lose late events, which contradicts DD-02/DD-04 ("never
silently drop").

**Decision.** Silver deduplicates on `event_id` with `dropDuplicatesWithinWatermark`, using a **10-minute
watermark on `kafka_timestamp`** (broker append time). The first arrival (lowest offset) is kept.

**Consequences.**
- Late events (old event time, recent arrival) are kept and handled by sequencing (DD-07).
- Re-sends that arrive within 10 minutes of Kafka time are removed. The producer sends duplicates
  immediately, so this covers them.
- A duplicate arriving more than 10 minutes later would pass Silver. Current-state tables are still correct,
  because the same sequence never overwrites. History would contain it once more: an accepted, documented limit.
- Replays from Bronze keep the original `kafka_timestamp`, so deduplication behaves the same on reprocessing.

## DD-07: Current-state ordering

**Context.** The specs disagreed on the tie-break. Records can arrive duplicated, reordered or late.

**Decision.** For each key, the newest record wins, ordered by
`(producer_sequence, provider_event_time, source_offset)`. This is implemented as the `sequence_by` of an AUTO
CDC flow (SCD type 1).

**Consequences.** An older record can never overwrite a newer one, whatever the arrival order. All events of a
fixture share a partition (key = `fixture_id`), so the offset is a valid final tie-break.

## DD-08: Price rule for suspended selections

**Context.** The contract requires `decimal_price > 1` always, while the table spec said "positive when active".

**Decision.** Keep the contract as it is: `decimal_price > 1.0` **always**. A suspended selection carries its last
offered price, and `is_active = false` signals that it cannot be bet on.

**Consequences.** One rule (`invalid_price`) for all odds rows. Dashboards show the last price greyed out while a
selection is suspended. No contract version change needed.

## DD-09: Fields outside the contract

**Context.** Silver live-game had `home_corners` / `away_corners`, which no contract field supplies.

**Decision.** Remove them. Silver columns map one-to-one to contract fields plus lineage.

**Consequences.** Corners are a candidate for a future backward-compatible contract change (`schema_version`
`1.1`, optional fields), which would also demonstrate schema evolution.

## DD-10: Odds metrics use a fixture dimension

**Context.** `gold_bookmaker_live_metrics` groups by sport and competition, but odds events don't carry them.

**Decision.** Build the metrics as a **materialized view** that joins odds to a fixture dimension: the latest
`sport`, `competition`, `home_team` and `away_team` per `fixture_id` from `silver.livegame_events`. Odds for a
fixture with no valid live-game event yet are reported under `unknown`.

**Consequences.** No stream-stream join and no join state to manage. The view is recomputed on each pipeline
update, which is cheap at this data volume.

## DD-11: Trading KPIs and feed health are separate

**Context.** `invalid_events` in the bookmaker metrics could not be attributed to a sport when the payload lacked
`fixture_id` or could not be parsed.

**Decision.** Remove `invalid_events` from `gold.bookmaker_live_metrics`. Invalid and quarantined counts live in
`gold.pipeline_quality_metrics` (by topic). Quarantine rows still keep an `attributed_fixture_id` (payload
`fixture_id`, otherwise the Kafka key), so per-fixture drill-down remains possible.

**Consequences.** Trading KPIs describe valid market activity only; data-quality figures have one home.

## DD-12: Lateness, ordering and latency definitions

**Context.** "Late after the watermark" can't be counted if the watermark drops those rows. Synthetic event
times are in the past, so event-time-to-wall-clock latency is meaningless here.

**Decision.** Metrics are computed per `(kafka_topic, fixture)` stream, in Kafka offset order:

| Metric | Definition |
|---|---|
| `duplicate_events` | Valid record not written to Silver because deduplication removed it (its `event_id` already appeared at a lower offset). Re-sent *invalid* records are counted as quarantined, not as duplicates. |
| `out_of_order_events` | Record whose `producer_sequence` is lower than the highest sequence seen earlier for the same fixture and topic |
| `late_events` | Record whose `provider_event_time` is more than 10 minutes older than the latest event time seen earlier for the same fixture and topic. These are a subset of out-of-order events. |
| `processing_latency_ms` | `ingested_at - kafka_timestamp`: broker append to Databricks ingestion |

**Consequences.** All metrics are reproducible from Bronze, and independent of when the producer ran. In triggered
mode, processing latency is dominated by the trigger interval, which is the honest freshness figure.

## DD-13: Consumer-lag monitoring

**Context.** The Spark Kafka source tracks offsets in its checkpoint and does not commit them to a consumer
group, so broker-side lag tools show nothing.

**Decision.** Measure lag from the pipeline event log (`flow_progress`) and streaming query progress
(`avgOffsetsBehindLatest` / `maxOffsetsBehindLatest`). Also publish `gold.kafka_partition_progress` (latest
offset and timestamps per topic/partition) for dashboards. *The exact event-log fields available on serverless
are to be confirmed when monitoring is built.*

**Consequences.** Lag is visible without granting extra Kafka permissions. `kafka.group.id` is set only if ACLs
require it.

## DD-14: Physical layout

**Decision.** Use liquid clustering instead of Hive-style partitioning:

| Table | Cluster by |
|---|---|
| `bronze.sports_events` | `ingest_date`, `kafka_topic` |
| `silver.livegame_events`, `silver.liveodds_events`, `gold.live_fixture_history` | `fixture_id` |
| `silver.sports_events_quarantine` | `ingest_date` |
| `gold.bookmaker_live_metrics`, `gold.pipeline_quality_metrics` | `window_start` |
| Current-state tables | none (small) |

**Consequences.** No small-file problems from date partitions at low volume. Clustering keys can change later
without rewriting the table layout.

## DD-15: `producer_sequence` semantics

**Decision.** `producer_sequence` increases by exactly 1 for every event of a fixture, **across both topics**.
Within one topic the sequence still strictly increases, with gaps where the other topic's events sit.

**Consequences.** Ordering checks (DD-07, DD-12) compare sequences only within the same fixture and topic. A gap
inside one topic is expected and is not a data-quality issue.
