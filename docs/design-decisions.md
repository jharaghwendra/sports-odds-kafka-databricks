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
| [DD-16](#dd-16-pipeline-boundaries) | One pipeline per medallion layer, run in order by one Job | Accepted |
| [DD-17](#dd-17-kafka-provider-aiven) | Aiven Kafka (SASL/SCRAM + CA); one Bronze append flow per cluster; `kafka_cluster` lineage | Accepted |
| [DD-18](#dd-18-unique-fixture-ids-and-gold-scope) | Fixture IDs unique per producer run; Gold covers only those fixtures | Accepted |
| [DD-19](#dd-19-data-quality-checks-as-a-job-task) | Data-quality checks as a SQL task: record every result, fail the run, no retry | Accepted |
| [DD-20](#dd-20-dashboard-as-code) | One AI/BI dashboard, built in the UI, imported and bound into the bundle | Accepted |
| [DD-21](#dd-21-feed-contract-version-20) | Feed contract 2.0: match list, full and delta match updates with a header, match stop; odds, bet stops and settlements | Accepted; built in Phase 8 |
| [DD-22](#dd-22-match-updates-are-merged-in-silver) | Full updates and deltas are merged into complete match states in Silver | Accepted; built in Phase 8c |
| [DD-23](#dd-23-fresh-start-for-contract-20) | Fresh start for contract 2.0: all tables and both topics emptied, no version 1.0 data kept | Accepted; done 2026-12-29 |
| [DD-24](#dd-24-spark-structured-streaming-instead-of-lakeflow-pipelines) | Spark Structured Streaming jobs instead of Lakeflow pipelines | Accepted; built in Phase 8 |
| [DD-25](#dd-25-the-producer-plays-matches-second-by-second-and-paces-sending-with---speed) | The producer plays matches second by second (extra time, penalties, scenarios) and paces sending with `--speed` | Accepted; built in Phase 8b |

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
watermark on `kafka_timestamp`** (the Kafka record timestamp; with the topic default `CreateTime` this is the
producer's send time). One copy is kept: the first one Spark processes. The copies have identical payloads, so
only the lineage offset can differ when both arrive in the same micro-batch.

**Consequences.**
- Late events (old event time, recent arrival) are kept and handled by sequencing (DD-07).
- Re-sends that arrive within 10 minutes of Kafka time are removed. The producer sends duplicates
  immediately, so this covers them.
- A duplicate arriving more than 10 minutes later would pass Silver. Current-state tables are still correct,
  because the same sequence never overwrites. History would contain it once more: an accepted, documented limit.
- The copy kept is the first arrival, not necessarily the producer's original. When the original is itself late
  or reordered, its copy reaches Kafka first and is the one kept. Verified in Phase 4: of 7 duplicated
  `event_id`s, 4 kept the original and 3 kept the copy (their originals were 1 late and 2 reordered records).
  Either way the payload is identical and Silver holds exactly one row per `event_id`.
- Replays from Bronze keep the original `kafka_timestamp`, so deduplication behaves the same on reprocessing.
- Like every stateful streaming operator, deduplication drops a record whose `kafka_timestamp` is already
  behind the watermark, that is more than 10 minutes older than the newest Kafka time seen. Our producer sends in
  real time, so Kafka time only moves forward. A skewed source (one partition far behind the others) could lose
  valid records here. The reconciliation `bronze = silver + duplicates + quarantine` (DD-04) detects that case.

## DD-07: Current-state ordering

**Context.** The specs disagreed on the tie-break. Records can arrive duplicated, reordered or late.

**Decision.** For each key, the newest record wins, ordered by
`(producer_sequence, provider_event_time, source_offset)`. This is implemented as the `sequence_by` of an AUTO
CDC flow (SCD type 1).

The same sequence drives the SCD type 2 flow of `gold.live_fixture_history`. There, a late record is placed
between the versions it belongs to instead of being ignored. A new version starts only when the match state
changes (status, period, score, teams); clock, sequence and lineage changes update the open version in place.

**Consequences.** An older record can never overwrite a newer one, whatever the arrival order. All events of a
fixture share a partition (key = `fixture_id`), so the offset is a valid final tie-break.
- `__START_AT` / `__END_AT` of the history table take the type of the sequence: they are structs, read as
  `__START_AT.producer_sequence`.
- History granularity follows the feed: when one event carries two changes (a goal reported with the final
  whistle), they become one version. Verified in Phase 5 on `fx-20261226T132013-0003`.
- Verified in Phase 5 on a run with late, reordered and duplicate events: every current row equals the
  highest-sequence Silver event of its key, and the history versions have no gaps or overlaps.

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
Contract 2.0 (DD-21) adds corners, together with cards, as contract fields.

## DD-10: Odds metrics use a fixture dimension

**Context.** `gold_bookmaker_live_metrics` groups by sport and competition, but odds events don't carry them.

**Decision.** Build the metrics as a **materialized view** that joins odds to a fixture dimension. The
dimension is `gold.live_fixture_current`: it already holds the latest valid `sport` and `competition` per
`fixture_id`, so no second copy is built. Odds for a fixture with no valid live-game event yet are reported under
`unknown`.

**Consequences.** No stream-stream join and no join state to manage. The view is recomputed on each pipeline
update, which is cheap at this data volume. Serverless chooses a full recompute for the Gold views
(`calculated_at = current_timestamp()` is non-deterministic); at this volume it takes a few seconds.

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
| `processing_latency_ms` | `ingested_at - kafka_timestamp`: Kafka record time (producer send time under `CreateTime`) to Databricks ingestion |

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

## DD-16: Pipeline boundaries

**Context.** With Bronze and Silver in one pipeline, an unreachable Kafka cluster failed every update, so Silver
could only run through a manual table selection. A pipeline boundary isolates execution, but not data
dependency: Gold always needs Silver.

**Decision.** One pipeline per medallion layer, run in order by one Job:
- **Bronze ingest** (`sports_odds_bronze_ingest_<target>`): Kafka → `bronze.sports_events`;
- **Silver transform** (`sports_odds_silver_transform_<target>`): Bronze → Silver, reading Bronze as a stream;
- **Gold transform** (`sports_odds_gold_transform_<target>`): Silver → Gold. It reads the Silver event tables
  as streams for the AUTO CDC tables, and reads Bronze, Silver and quarantine in batch for the feed-health views;
- **Medallion Job** (`sports_odds_medallion_<target>`): `bronze_ingest → silver_transform → gold_transform →
  dq_checks`: three pipeline tasks and a SQL task (DD-19), with `depends_on`.

The names follow the medallion layers, listed first so pipelines sort in layer order, plus their role. Each layer
has its own code folder (`src/pipelines/<layer>/`), so every pipeline's code stays small and focused.

The Job orders pipelines, not tables: inside a pipeline, Lakeflow builds the table graph itself. This is the
pipeline-level version of a script-per-table Job, with far less configuration.

Job settings:
- `max_concurrent_runs: 1`, so two runs never write the same tables at once;
- retries and timeouts on every task (Bronze ingest: 1 retry; Silver and Gold: 2). The Job owns the retry loop: the
  Bronze pipeline's own automatic update retry is turned off (`pipelines.numUpdateRetryAttempts: 0`). With the
  default, one failing Job attempt ran six updates (about 14 minutes) while Kafka was unreachable;
- failure e-mails to the deploying user (no address committed);
- an hourly schedule, kept paused until it is needed;
- `silver_transform` has `run_if: ALL_DONE`, so Silver still processes what Bronze holds when Bronze ingest
  fails, e.g. while Kafka is unreachable. Gold keeps the default `ALL_SUCCESS`, so it never runs after a failed
  Silver update.

**Consequences.**
- Raw data keeps landing while later layers are broken, so nothing is lost to Kafka retention. Silver keeps
  processing what Bronze holds while Kafka is down.
- Each layer has its own run status and history, can be rerun alone, and can get its own schedule later.
- One extra serverless start per layer per run: acceptable at this data volume.
- If Silver fails, Gold keeps its last good data; the pipeline split isolates execution, not data dependency.
- Each pipeline has its own event log in `ops` (`pipeline_event_log`, `silver_event_log`, `gold_event_log`).
  Unity Catalog lineage links them.
- Deleting a pipeline drops the tables it owns. The ingest pipeline therefore keeps its Phase 3 resource key
  (renaming the key would re-create it) and has `lifecycle.prevent_destroy`.

## DD-17: Kafka provider: Aiven

**Context.** The Confluent Cloud trial ended, and its API key stopped working (`SaslAuthenticationException`).
Bronze already held 511 Confluent records, its only copy. Moving to a new cluster raised two problems:
- The Bronze stream's checkpoint stores Confluent offsets. The new topics have the same names but start at offset
  0, so the stream would stop with a data-loss error, and a full refresh would truncate Bronze.
- `(topic, partition, offset)` is no longer unique: the same position exists on both clusters.

**Decision.**
- **Provider:** Aiven for Apache Kafka (free plan), authentication **SASL_SSL with SCRAM-SHA-256**. Aiven signs
  its brokers with its own CA, so clients trust its `ca.pem`:
  - Databricks: secret `ca_pem`, passed as text (`kafka.ssl.truststore.type = PEM`, no file on serverless);
  - producer: `KAFKA_SSL_CA_LOCATION` points to the file.

  The mechanism is a setting (`kafka_sasl_mechanism`, `KAFKA_SASL_MECHANISM`), not code. SASL was chosen over
  client certificates: fewer secrets to store and rotate, and no private-key file on the laptop.
- **Topics:** the same names, `sports.livegame.v1` and `sports.liveodds.v1`, with 2 partitions (the free-plan
  limit), replication 2, 7 days retention and `delete` cleanup. Ordering is per fixture key, so the partition
  count does not affect correctness.
- **Bronze:** declared with `create_streaming_table` and filled by one append flow per cluster. The flow
  `kafka_aiven` has its own new checkpoint; the original flow's checkpoint (Confluent) is no longer used, and its
  records stay in the table.
- **Lineage:** new last column `kafka_cluster` in Bronze and quarantine, and `source_cluster` in the Silver event
  tables. Its value comes from the bundle variable `kafka_cluster` (`aiven`). NULL marks the Confluent records of
  Phase 3.

**Consequences.**
- No Bronze row was lost or read twice: Bronze holds 511 Confluent + 511 Aiven records.
- Verified per cluster:
  - Confluent: 511 = 497 valid + 7 quarantined + 7 duplicates;
  - Aiven: 511 = 499 + 6 + 6;
  - no `event_id` appears twice in Silver across both clusters, and every injected fault maps to its reason.
- Silver reconciliation and lineage joins must include the cluster (`<=>` when NULL is possible).
- Changing provider again only needs a new flow name, new secrets and a new `kafka_cluster` value.
- The simulator restarts fixture IDs (`fixture-0001`, …) and `producer_sequence` on every run. Silver is not
  affected, because new seeds give new `event_id`s. Gold keeps fixtures from different runs apart with unique
  fixture IDs (DD-18).
- `synthetic_fault` can list several faults (`late,reordered`), so checks test membership, not equality.
- The IP allowlist stays open: serverless has no fixed outbound IPs, and SASL plus TLS protect the connection.

## DD-18: Unique fixture IDs and Gold scope

**Context.** The simulator named fixtures `fixture-0001`, `fixture-0002`, … on every run and restarted
`producer_sequence` at 1. Gold keys on `fixture_id`, so two runs would share one current row. The second run's
early events have lower sequences than the first run's last ones and would be ignored: that run would never
appear in Gold.

**Decision.**
- **Producer:** fixture IDs are unique per run, built from the run's start time: `fx-<yyyymmddThhmmss>-0001`.
  The start time is already a CLI argument, so the same arguments still give the same IDs (deterministic replays).
  `--fixture-prefix` overrides the prefix. Market and selection IDs are derived from the fixture ID and follow it.
- **Gold scope:** Gold reads only fixtures whose ID starts with the bundle variable `gold_fixture_prefix` (`fx-`).
  The earlier test runs stay in Bronze and Silver and are excluded from the Gold match tables.
- **Feed health is not scoped:** `gold.pipeline_quality_metrics` and `gold.kafka_partition_progress` measure the
  feed and cover every Bronze record, from every cluster.

**Consequences.**
- Every run is its own set of fixtures in Gold: 6 fixtures and 18 selections after the first two `fx-` runs.
- On the older runs, the reused IDs inflate `out_of_order_events` and `late_events`: a new run's first events
  look out of order against the previous run. Read these two metrics on runs with unique IDs.
- Two runs with the same start time and prefix share fixture IDs again, so a new demo run needs a new start
  time (the default when `--start-time` is left out) or its own `--fixture-prefix`.

## DD-19: Data-quality checks as a Job task

**Context.** Phases 4 and 5 were verified with SQL run by hand: reconciliation, unique event IDs, the fault to
reason mapping, no Gold regression, a gap-free history. Nothing re-ran them on later data, and a broken invariant
would only show up in a dashboard. Lakeflow expectations check single rows; most of these checks compare tables.

**Decision.**
- A fourth Job task, `dq_checks`, after `gold_transform` (default `run_if: ALL_SUCCESS`, so it judges a
  complete, successful run). It is a **SQL task**: the file [`src/dq/dq_checks.sql`](../src/dq/dq_checks.sql) runs
  on the workspace's serverless SQL warehouse, which the bundle finds by name (variable `sql_warehouse_id`).
- Each check counts the rows that break one rule and writes a row to `ops.dq_check_results`. The last statement
  calls `raise_error` when any check of the run failed: the task fails, the run is red, and the Job's failure
  e-mail goes out. Results are written first, so a failed run still has its full record.
- Parameters are named markers (`:catalog`, `:run_id`, `:force_failure`). A repaired run keeps its `run_id`
  and replaces its own earlier rows.
- `max_retries: 0`: a failed check is a data problem, and a retry would give the same answer.
- The Job parameter `dq_force_failure` (default `false`) adds a check that always fails, to test the alert
  without breaking data.
- Checks are written against our invariants, not the producer: `silver_fault_reason_mapping` checks injected
  faults → quarantine only, because a real feed sends bad records without a fault header.

**Consequences.**
- Every Job run proves the guarantees of DD-04 to DD-07, DD-12 and DD-13 again, on all the data.
- `ops.dq_check_results` is the history of data quality, ready for a dashboard.
- The checks read whole tables. That takes seconds at this volume; at scale, they would be limited to recent
  data (for example the last day of `ingest_date`).
- The first check after a pause waits 1–2 minutes for the warehouse to start.
- Verified on Databricks: a normal run passed all 9 checks; a run with `dq_force_failure = true` recorded
  the 9 passes plus the forced failure, and failed the task.

## DD-20: Dashboard as code

**Context.** The Gold tables need a front end for the trading desk and for the engineers who run the feed. An AI/BI
dashboard file (`.lvdash.json`) is large and its format is not meant to be written by hand.

**Decision.**
- **One dashboard, "Sports Odds Live", with four pages:** Fixture board (current state and the SCD 2 history of a
  selected match), Odds monitor (current prices with the bookmaker margin, 5-minute market activity), Feed
  health (per Kafka cluster: valid / quarantined / duplicates, latency p95, partition completeness) and Data
  quality (the latest `dq_checks` run and passed / failed checks per run).
- **Built in the UI, then imported** with `databricks bundle generate dashboard` into
  `src/dashboards/sports_odds_dashboard.lvdash.json`, and **bound** to the bundle resource
  (`bundle deployment bind`), so the dashboard built in the UI stays the managed one, with the same ID.
- **Portable SQL:** datasets name `schema.table` only; `dataset_catalog: ${var.catalog}` sets the catalog per
  target. The warehouse comes from the `sql_warehouse_id` lookup (shared with DD-19).
- `parent_path` is the deploying user's home folder, where the dashboard was built: a different folder would
  make the deploy delete and re-create it.
- No refresh schedule: data only changes when the producer and the Job run, and the dashboard queries the
  warehouse when it is opened.
- Price history is left out: it exists only in Silver, and dashboards read Gold (DD-01). A
  `gold.live_odds_history` table would be the place for it.

**Consequences.**
- The dashboard is versioned and reviewed like the pipelines, and deploys to dev and prod from one file.
- Changes are made in the UI, then pulled back into the repo:
  `databricks bundle generate dashboard --resource sports_odds_dashboard --force`, then committed. Editing the
  JSON by hand is possible but not the normal path.
- The page `Data quality` reads `ops`; the other pages read `gold`. A business-only audience would get a copy
  without that page, or a separate dashboard.
- A first deploy to prod creates a second dashboard with the same name in the same folder; the prod target
  should then override `display_name`.
- Observed while building it: the closing prices (winner 1.01, losers 500) make the closing margin slightly
  negative, and the simulator's draw price does not converge at full time. Gold shows what the feed sent;
  the draw pricing is a producer follow-up.

## DD-21: Feed contract version 2.0

**Context.** In a typical bookmaker setup, an in-house feed-handler service consumes a sports data provider. It
writes the operational database, which match administration, wintip setting and settlement work on, and it
publishes the processed match and odds data to internal Kafka topics. The data platform reads those topics to
build the warehouse for BI and reporting. Contract 1.0 did not look like such a feed: one flat event per message,
a status without match stages, no cards or corners, a single market, and no bet stops or settlements. Questions
the trading desk asks (how long were markets suspended after a goal? how quickly were markets settled? how many
were void?) could not be answered.

**Decision.** The producer stands in for the feed handler's Kafka output. The message types follow the
publicly documented pattern of provider odds feeds (odds change, bet stop, bet settlement, match status),
with **synthetic data and our own generic names**: no provider payloads and no internal contracts of any
company.
- **Topics stay the same** (`sports.livegame.v1`, `sports.liveodds.v1`). The topic name is the channel, and
  `schema_version` (`2.0`) is the contract version. `event_type` (`livegame` / `liveodds`) stays; the new field
  `message_type` names the message within the topic.
- **Envelope** on every message: `event_id`, `event_type`, `message_type`, `schema_version`, `fixture_id`,
  `provider_event_time`, `producer_sequence`. The Kafka key stays `fixture_id`, and `producer_sequence` keeps
  its meaning (DD-15): +1 for every message of a fixture, across both topics. The one exception is the
  `match_list`, which lists several fixtures: it has no `fixture_id`, its Kafka key is `match_list` and its
  sequence is its own.
- **Live-game topic**, shaped like a live match-data feed. Four message types:

  | `message_type` | Carries | Sent |
  |---|---|---|
  | `match_list` | The matches the feed covers: per fixture `fixture_id`, teams, competition, scheduled start and `coverage_level` | Once, before the first match |
  | `lineup` | Both squads: per player `player_id`, `name`, `shirt_number`, `position` (`goalkeeper`, `defender`, `midfielder`, `forward`) and `starter` (true for the starting eleven, false for a substitute) | Once, right after the pre-match full update |
  | `match_update` | The match itself, in three variants (`feed_type`, below). Every one carries the **header** | Before, during and after the match |
  | `match_stop` | `stop_reason` (`ended`, `abandoned`): the feed stops covering the match | Last message of a match, after its last settlement |

  The three variants of `match_update`:

  | `feed_type` | Carries | Sent |
  |---|---|---|
  | `full` | The **whole** match state: header, `match_info` (teams and their three-letter abbreviations, country, competition, `knockout`, scheduled start, `weather`, `pitch_condition`, and from kick-off `attendance` and `kick_off_side`), `score`, `period_scores`, `penalty_score` (once a shootout has started), every `stats` value the match covers, and `incidents`: every incident so far that was not deleted, with corrections applied. More than 200 incidents are split into **pages** (`page`, `page_count`); every page repeats the rest of the state | Before kick-off (`update_reason = pre_match`), at every stage change between periods (`stage_change`) and as a re-send (`recovery`: at any time, and after the scout reconnects) |
  | `delta` | What happened in **one second**: the new `incidents` and the new totals they changed (`score` with `period_scores`, `penalty_score`, the changed `stats`). A delta with only the header is a clock tick (every minute), an added-time announcement or a stage change during play (interrupted and back) | During the match, whenever something changes |
  | `delta_update` | Incidents sent earlier, **corrected** (`incidents`: the same incident with details added later, the `player`, and for a goal its `goal_type` and `assist`) or **deleted** (`deleted_incidents`, as they were), with the corrected totals for a deleted counted incident | After a correction, a mistake or a VAR overturn |

- **The header** is the match as it is right now, on every `match_update`: `stage` (with `interruption_reason`
  while interrupted: `water_break`, `injury`, `weather`, `crowd_trouble`, `technical`, `other`), `match_clock`
  (`match_time` `54:12`, `match_minute`, `stoppage_minute`, `running`, and `added_minutes` once announced),
  `bet_status` (`not_started`, `open`, `stopped`: live betting as the odds feed left it), `scout_connected`,
  `coverage_level`, `coverage_status` (`unconfirmed` until the scout is confirmed, at kick-off at the latest),
  `covered_from` (`venue` or `tv`), `expected_latency` (`low` to `very_high`) and `var_available`.
- **Coverage level.** `basic` matches carry goals, cards, corners, penalties and the match flow (kick-offs,
  substitutions, VAR). `deep` matches, covered from the venue, also carry attacks, dangerous attacks, ball safe,
  shots (on and off target, blocked, woodwork), goalkeeper saves, free kicks, goal kicks, throw-ins, offsides,
  injuries, possession, and a **pitch position** (`x`, `y`, 0 to 100) for goals, shots, free kicks, corners and
  penalties awarded. A statistic that a match does not cover is **absent, never 0**, so Silver and Gold store
  NULL for it: "no data" must not read as "no shots".
- **Incidents.** Everything that happens on the pitch is an incident: `incident_id` (stable: the same when
  re-sent, corrected or deleted), `incident_type`, `side`, `match_clock` (running match time `54:12`, through
  stoppage time) and `recorded_at` (when it was entered at the source). Players are referred to by
  `player_id`, `name` and `shirt_number`; the `player_id` joins the lineup.

  | Incident type | Changes | Extra fields |
  |---|---|---|
  | `goal` | `score`, `period_scores`, `shots_on_target` | `goal_type` (`shot`, `header`, `free_kick`, `penalty`, `own_goal`) and `assist`, usually added by a correction; for an own goal `side` is the team it counts for and `player` is from the other team |
  | `yellow_card` | `yellow_cards` | |
  | `red_card`, `yellow_red_card` (a second yellow) | `red_cards`: both count as a red card | |
  | `corner` | `corners` | |
  | `penalty_awarded` | `penalties` | `penalty_reason` (`foul`, `handball`) |
  | `penalty_missed` | `shots_off_target` | `player` (the taker) |
  | `shootout_scored` | `penalty_score` | `player` (the taker) |
  | `shootout_missed` | nothing | `player` (the taker) |
  | `kick_off` | nothing | `side` is the team that kicks off the period |
  | `substitution` | nothing | `player_out`, `player_in` |
  | `var_review` | nothing | `var_subject` (`goal`, `penalty`, `red_card`), `reviewed_incident_id` |
  | `var_decision` | nothing | `var_subject`, `var_outcome` (`confirmed`, `overturned`), `reviewed_incident_id` |
  | deep only: `attack`, `dangerous_attack`, `shot_off_target`, `woodwork` (counts as off target), `shot_blocked`, `free_kick`, `goal_kick`, `throw_in`, `offside`, `injury` | the statistic of the same name | |
  | deep only: `shot_on_target` | `shots_on_target`, and `goalkeeper_saves` of the other team | |
  | deep only: `ball_safe` | nothing | |

  A deletion is sent for a card entered by mistake and for whatever VAR overturns (a goal, a red card or an
  awarded penalty): a `var_decision` first, then the `delta_update` with the deleted incident.
- **Entry time vs. send time.** `recorded_at` is when the incident was entered; `provider_event_time` is when
  the message was sent. They are normally equal. While the scout is offline (`scout_connected = false`) the
  feed holds every update back and sends it on reconnect, so those messages arrive minutes after
  `recorded_at`, with their original `match_clock`, followed by a recovery full update.
  Stages: `not_started`, `delayed` (kick-off is late), `first_half`, `half_time`, `second_half`, `ended`,
  `interrupted`, `abandoned`, and for a knockout match (`knockout = true`) that is level after 90 minutes:
  `awaiting_extra_time`, `extra_time_first_half`, `extra_time_half_time`, `extra_time_second_half`,
  `ended_after_extra_time`, and if still level `awaiting_penalties`, `penalties`, `ended_after_penalties`.
  `period_scores` has periods 1 and 2 (the halves) and 3 and 4 (the halves of extra time); penalties are not a
  period. `score` counts every goal of periods 1 to 4, never penalties. The clock shows 45:00 as minute 45 and
  46:00 as 45+1 (`match_minute` 45, `stoppage_minute` 1); in extra time it runs from 90 to 120. A temporary
  interruption is two header-only deltas, `interrupted` (with its reason) and back to the stage of the period;
  the match clock does not move while play is interrupted. An abandoned match is interrupted first (reason
  `weather`), then a full update with `abandoned` follows.
- **Live-odds topic**, two producers and nine message types. Every message names its `producer`: `prematch`
  prices the match before kick-off (and sends the confirmed settlements and fixture changes), `live` takes over
  at kick-off. At the **handover** the prematch producer sends one `odds_change` with every market
  `handed_over`; the live producer then sends the full set of markets.

  | `message_type` | Carries |
  |---|---|
  | `odds_change` | Only the markets that changed since the last message (status, price, `active` or main line); the full set at the handover, at each period kick-off, when markets reopen and in a recovery. Always a `match_status` (see below). Optional `betstop_reason` (why the last `bet_stop` happened, when it came without one), `betting_status` (`started` within 15 s of a reopen) and, from the prematch producer only, `expected_totals` and `expected_supremacy` |
  | `bet_stop` | Suspends every market of the fixture (`market_group = all`). The `reason` is optional: `possible_goal`, `goal`, `red_card`, `penalty`, `var_review`, `penalty_shootout`, `match_interrupted`, `feed_health` (scout offline; not about the match). Most in-play stops come without it, and the reason follows 4 to 10 s later on an `odds_change`. Optional `market_status`: `suspended` (default) or `deactivated` (abandoned match) |
  | `bet_settlement` | Per market and outcome: `result` `won` or `lost`, with an optional `void_factor` (`0.5`, `1.0`) and a `void_reason` (`draw`, `event_abandoned`). `certainty`: `live` (from the live producer at the end of the period) or `confirmed` (from the prematch producer 5 to 15 minutes after the match). `settlement_scope`: `market_decided` (settled early: an over or "both teams score" that a goal has decided), `half_time`, `full_time`, `after_extra_time`, `after_penalties` or `abandoned` |
  | `bet_settlement_rollback` | Takes back an earlier settlement of these markets (VAR cancelled the goal that decided them); the market is open again |
  | `bet_cancel` | Voids the bets on these markets, with a `void_reason` (`incorrect_odds`, `goal_entered_late`) and optionally only those placed between `start_time` and `end_time` |
  | `bet_cancel_rollback` | Takes back an earlier cancel (same markets and window) |
  | `fixture_change` | `change_type` `new` (the fixture is offered) or `start_time` (kick-off moved), with the `start_time` |
  | `alive` | Every 10 s per producer, `subscribed` true, or false at the first message after an outage. No `fixture_id`; Kafka key `producer-prematch` / `producer-live` |
  | `snapshot_complete` | Closes a recovery: every fixture of the producer has been re-sent in full (`recovery_id`). No `fixture_id` |

  Market status: `active`, `suspended`, `deactivated` (the period is over or the outcome is certain; no
  outcomes), `handed_over`, `settled` and `cancelled`. Only `active` and `suspended` markets carry outcomes.
  Each outcome has `outcome_id`, `price`, `probability` (4 decimals) and `active` (false above a price of 500).
  On `total` markets `is_main_line` marks the line whose over chance is closest to 50%.

  `match_status` repeats the match state on every `odds_change`, so a consumer of the odds topic alone knows the
  match: `event_status` (`not_started`, `live`, `ended`, `abandoned`, `closed` once settlements are confirmed),
  `stage`, `reporting` (false while the scout is offline), `score`, `period_scores` with a `period_type`
  (`regular_period`, `overtime`, `penalties`; the shootout is period 5), a `clock` while a period is on
  (`match_time`, which stops at the end of the period, `remaining_time_in_period` or `stoppage_time`, and
  `stoppage_time_announced`) and from kick-off the yellow, red, yellow-red and corner counts.

- **Markets** (10 markets, 23 outcomes):

  | `market_type` | Outcomes | Specifiers | Counts | Settled with scope |
  |---|---|---|---|---|
  | `1x2` | home, draw, away | none | 90 minutes + stoppage | `full_time` |
  | `double_chance` | home_draw, home_away, draw_away | none | 90 minutes + stoppage | `full_time` |
  | `draw_no_bet` | home, away (`void_factor` 1.0 on a draw) | none | 90 minutes + stoppage | `full_time` |
  | `total` | over, under | `total`: `1.5`, `2.5`, `3.5` (one market per line) | 90 minutes + stoppage | `market_decided` once enough goals are scored, else `full_time` |
  | `both_teams_score` | yes, no | none | 90 minutes + stoppage | `market_decided` once both teams scored, else `full_time` |
  | `ht_1x2` | home, draw, away | none | first half | `half_time` |
  | `ht_total` | over, under | `total`: `1.5` | first half | `market_decided` or `half_time` |
  | `to_qualify` | home, away | none | who goes through, after extra time and penalties | `full_time`, `after_extra_time` or `after_penalties` (knockout only) |

  As at most bookmakers, the 90-minute markets ignore extra time and penalties: a knockout match that is 1-1
  after 90 minutes settles `1x2` as a draw before extra time starts. During extra time only `to_qualify` is
  offered. Lines are half-goals (`^[0-9]+\.5$`), so a total market can never push. An abandoned match voids
  every market not yet settled; half-time markets settled before the abandonment keep their result.
- Prices stay above 1.0 while a market is suspended (DD-08): the last offered price is kept.
- **Contracts:** [`livegame-event.v2.schema.json`](../schemas/livegame-event.v2.schema.json) and
  [`liveodds-event.v2.schema.json`](../schemas/liveodds-event.v2.schema.json), with examples of every message
  type and feed type (including a paged full update, a late kick-off, a deep-coverage delta with several
  incidents, a clock tick, a correction, a deleted goal, a VAR review and decision, a substitution, an
  interruption, a scout disconnect and a penalty shootout) and of every odds message (pre-match, handover,
  changed markets, a late bet-stop reason, betting status, a cancelled market, the closed match, live, confirmed,
  early, abandoned and penalty settlements, a rollback, cancels with and without a window, a cancel rollback, a
  fixture change, `alive` and `snapshot_complete`) in [`schemas/examples/v2/`](../schemas/examples/v2/), 43 in all.
  Contract tests check that every example passes and that 120 broken copies of the examples fail.
- The shape (a match list, full and delta updates with a header on each, corrections, a match stop; two odds
  producers with a handover, changed-only odds, settlement certainty, cancels and rollbacks, alive and
  recovery) follows how live data and odds providers document their feeds; the names and fields here are our own.

**Consequences.**
- Bronze needs no change: it stores the raw value whatever its shape.
- Silver parses by `message_type` and `feed_type`, joins the pages of a full update, explodes the `incidents` of
  every update into one row each, merges the deltas (DD-22) and turns each odds message into one row per outcome.
- Some rules are too costly to express in JSON Schema and become Silver rules in Phase 8c: an outcome must
  belong to its market type (`over` only on `total` / `ht_total`), a settlement needs exactly one `won` per
  market that is not void, the score must equal the sum of the period scores, a full update's incidents must add
  up to its totals (deep statistics included), a correction or deletion must refer to an incident already
  received, a `var_decision` must follow a `var_review` of the same incident, every `player_id` must be in the
  fixture's lineup (on the other team for an own goal), possession must add up to 100, a home team's shots are
  in the half it attacks, and all pages of a full update must arrive. On the odds topic: after the handover only
  the live producer prices a fixture, a `confirmed` settlement must match the `live` one that was not rolled back,
  a rollback or cancel rollback must refer to an earlier settlement or cancel, and a `betstop_reason` must follow
  a `bet_stop` without a reason.
- One `odds_change` per update instead of one message per selection, and only with the markets that changed,
  so Silver must merge them into a market state (DD-22). In play prices move on almost every update, so most
  messages still carry most markets.
- A missing `alive` shows a producer outage: the consumer must treat the live prices as stale until the
  `snapshot_complete` of the recovery.
- The live-game topic sends both deltas and full updates, so the pipeline must merge partial updates and can
  still recover from a lost message. Deep-coverage matches send several hundred incidents each, most of them
  attacks, throw-ins and other open-play events.

## DD-22: Match updates are merged in Silver

**Context.** A `delta` or `delta_update` carries only what changed, so only a full update holds the whole state
of a match. Gold builds its current state (SCD 1) and its history (SCD 2) from complete rows. The merge could happen
in Gold, once per Gold table, or once in Silver.

**Decision.** Silver merges. Turning partial updates into complete, clean records is conforming work, which is
Silver's job; every Gold table then reads the same merged state.
- `silver.match_events` keeps every valid live-game message (match list, lineups, full updates, deltas,
  corrections, match stops), deduplicated (DD-06), with the header flattened into columns.
- `silver.match_state` holds the **complete state after each accepted message**: every field group, plus the
  sequence of the message each group came from.
- Merge rules:
  1. A field group takes its value from the **highest-sequence** message that carries it (DD-07 ordering).
  2. A full update carries every field group, so it updates all of them at once (its pages are joined first).
     The header is a field group too: every update sets stage, clock, bet status and coverage.
  3. A late message never overwrites a group that a higher-sequence message already set, but it still updates
     a group whose current value comes from a lower sequence.
  4. Until the first full update of a fixture arrives, the fixed details (teams, competition, scheduled start)
     are unknown (NULL); Gold shows them as `unknown`. The `match_list` fills them earlier.
- **Mechanism (DD-24):** a Structured Streaming job with `foreachBatch`. Each micro-batch is merged into a
  current-state table with Delta `MERGE`, where every field group has its own sequence column and is updated
  only when the incoming message has a higher sequence for that group:

  ```sql
  score_home     = CASE WHEN s.score_seq > t.score_seq THEN s.score_home ELSE t.score_home END,
  score_seq      = greatest(s.score_seq, t.score_seq)
  ```

  `MERGE` accepts one source row per key, so within a micro-batch the messages of a fixture are first reduced
  to the newest value per field group. The state after each message is computed with a window over the batch,
  starting from the stored state, and appended to `silver.match_state`. AUTO CDC was ruled out: it orders whole
  rows, so a late message could not update only the groups it is newer for (rule 3).
- **Incidents** get their own table, `silver.match_incidents`, one row per `incident_id`, merged with `MERGE` on
  `incident_id` and the sequence: an incident in a delta is inserted, a corrected incident in a `delta_update`
  updates it (the player, goal type and assist), a deleted one is marked deleted (soft delete: `is_deleted`,
  `deleted_at`, so Gold can count deletions and VAR overturns). Pitch positions are two columns. A full update
  lists the complete set across its pages: an incident missing from a newer full update is marked deleted, and
  one missing from Silver is inserted, so a lost delta is repaired here too. A correction or deletion that arrives before its incident (reordered) waits as a row with
  only the newer fields set, and the incident's fields fill in when it arrives (rule 3 per field).
- **Lineups** go to `silver.match_lineups`, one row per fixture and `player_id` (position, shirt number,
  starter). Squads are stable per team, so Gold can build a player dimension from them.
- **Statistics** are one field group per statistic in `silver.match_state` (a delta carries only the ones that
  changed). For a `basic` match the deep columns stay NULL.
- The **match list** goes to `silver.fixture_list` and every `match_stop` closes its fixture there
  (`stop_reason`, `stopped_at`).
- **Odds.** An `odds_change` carries only the markets that changed, so Silver also merges the odds:
  `silver.odds_market_state` holds one row per `market_id` (status, main line, the prices of its outcomes and
  the producer), merged with `MERGE` on `market_id` and the fixture's sequence like the match state (rule 3).
  A full set (handover, recovery) replaces every market of the fixture. Every message is also kept as an event:
  `odds_change_outcomes` (one row per outcome), `bet_stops` (with the reason from a later `betstop_reason`
  filled in), `bet_settlement_outcomes` (with `certainty`; a `confirmed` row replaces the `live` one),
  `bet_cancels` and the two rollback tables, and `producer_status` from `alive` and `snapshot_complete`.

**Consequences.**
- Gold reads complete rows, so its current-state and history logic stays close to contract 1.0.
- The merge keeps its state in a Delta table, not in hidden streaming state: it can be queried, and a rebuild
  from Bronze (new checkpoint, empty tables) reproduces it.
- A lost delta is corrected by the next full update, at the latest at the next stage change.
- New check for Phase 8e: the merged state of every ended match equals its final full update.

## DD-23: Fresh start for contract 2.0

**Context.** Bronze held more than 1,500 records of contract 1.0, from Confluent Cloud and from Aiven. Contract 1.0
has no stages, cards, corners, markets, bet stops or settlements, so converting it to 2.0 would mean inventing
data. The move to Structured Streaming (DD-24) adds a second reason: the new jobs cannot write into tables that
Lakeflow pipelines own, and deleting a pipeline drops its tables.

**Decision.** Start again from empty tables and empty topics, with version 2.0 data only. Done on 2026-12-29 in
the `dev` target:
1. The plain tables that no pipeline owned (`ops.dq_check_results`, `ops.bronze_sports_events_backup`) were
   dropped with SQL. No archive was kept.
2. `prevent_destroy` was removed from the Bronze pipeline, then `databricks bundle destroy -t dev` deleted the Job,
   the three pipelines with their streaming tables and materialized views, the dashboard, the schemas `bronze`,
   `silver`, `gold` and `ops`, and the bundle's workspace files. `SHOW SCHEMAS` afterwards listed only `default`
   and `information_schema`.
3. The topics `sports.livegame.v1` and `sports.liveodds.v1` were deleted and recreated on Aiven with the same
   settings (2 partitions, replication 2, 7 days retention, cleanup `delete`).

The catalog `sports_odds_dev` and the secret scope stay. The `prod` target was never deployed.

**Consequences.**
- Every table is rebuilt by the first contract 2.0 run. A version 1.0 record arriving later is quarantined as
  `unsupported_schema_version` (DD-05); there is no legacy path.
- The figures in DD-04 to DD-20 (for example 511 = 497 + 7 + 7) describe that earlier data. They remain the record
  of those phases; the data itself is gone.
- `kafka_cluster` lineage (DD-17) stays: every new record has the value `aiven`.
- The contract 1.0 schema files are removed in Phase 8c, together with the version 1.0 Silver code
  (`src/lakehouse/event_schemas.py`, `rules.py`) whose tests still read them. The producer moved to 2.0 in 8b.

## DD-24: Spark Structured Streaming instead of Lakeflow pipelines

**Context.** Phases 3 to 7 used Lakeflow Declarative Pipelines: streaming tables, AUTO CDC, expectations,
materialized views and checkpoints managed by the platform. That is little code, but it only runs on Databricks,
and AUTO CDC orders whole rows, so it cannot apply the per-field merge rule of DD-22. The goal is full control
over the streaming logic and processing code that also runs on other Spark platforms.

**Decision.**
- **Engine:** every layer is a PySpark **Structured Streaming** job, run as a task of the Databricks Job on
  serverless compute, with `Trigger.AvailableNow` (each run processes what is new, then stops, as before).
- **Checkpoints:** one per stream, in a Unity Catalog Volume, with a path per target and per stream. A checkpoint
  is never shared or reused.
- **Writes:**
  - Bronze: append through the Delta streaming sink. The checkpoint and the sink together write every Kafka
    record exactly once, also when a run is retried, so Bronze needs no `foreachBatch`.
  - Silver: append for events; `foreachBatch` with Delta `MERGE` for the merged match state (DD-22).
  - Gold: `foreachBatch` with `MERGE` for current state (SCD 1) and history (SCD 2), ordered by the DD-07 sequence.
    Metrics are rebuilt by batch steps.
- **Idempotent batches:** `foreachBatch` can run a batch again after a failure. `MERGE` with key and sequence
  conditions gives the same result when it runs twice. Appends inside `foreachBatch` use Delta's `txnAppId` /
  `txnVersion` (batch ID), so a repeated batch is skipped.
- **Code layout:**
  - `src/lakehouse/`: transformation functions, DataFrame in and DataFrame out, with no Databricks APIs. Unit-tested
    with a local Spark session.
  - `src/jobs/`: one small entry point per stream. It reads its settings (job parameters) and secrets (Databricks
    secrets here, environment variables elsewhere), then calls the functions.
  - The lakehouse code is built as its own wheel (`src/pyproject.toml`) by the bundle before every deploy, and
    installed on the tasks through the job's serverless environment.
- **Portable functions only** in the processing code. They run on Apache Spark 3.5+ with open-source Delta Lake:
  - standard JSON functions instead of `VARIANT` / `try_parse_json`: `json_object_keys` and `get_json_object` in
    Bronze, `from_json` with explicit schemas in Silver;
  - the Kafka login module class name comes from configuration, because Databricks uses a shaded name.
- **What replaces Lakeflow features:**
  - expectations: the Silver quarantine rules (DD-04, DD-05), fail-fast checks in code, and the DQ task (DD-19);
  - the pipeline event log: each task prints a run summary from its target table (Bronze: records added per topic
    and parse status, Kafka offsets read, the delay from Kafka to Bronze, the new total). A stream's own progress
    report is not used: on serverless it is not reliable with `AvailableNow`.
- **Platform layer, which stays Databricks:** Jobs, Asset Bundles, Unity Catalog, serverless compute, secrets,
  the SQL warehouse of the DQ task and the AI/BI dashboard.
- **Layer by layer (Phase 8c):** each layer is deployed and tested on the `connectivity.test` topic before the
  next one is written. `foreachBatch` and `MERGE` are proven with Silver, which needs them.
- **Phase 8c-0 result (Bronze, 2026-12-30):** on Free Edition serverless, environment version 4 (Spark 4.2.0):
  - a 2,332-record test load (17 broken JSON, 47 duplicates, 22 other invalid records) arrived exactly once, with
    every fault label intact; a second run with nothing new read 0 records;
  - a paced match (2,723 records over 45 minutes, `--speed 3`) with the job scheduled every 2 minutes: 22 runs,
    none skipped, offsets continuous, no record twice, records in Bronze about 1 minute after Kafka (52 to 69 s
    on average per run);
  - local and CI tests pin PySpark to 4.2, the serverless version; the Spark tests run in CI (Java 17) and are
    skipped on machines without Java.

**Consequences.**
- More code to own: checkpoints, merge conditions, SCD 2 logic and progress logging. In exchange, every rule is
  visible in code and covered by tests.
- The streaming and merge logic can run on EMR, Dataproc, Kubernetes or a laptop. Only the platform layer
  changes there: orchestration, catalog and secrets.
- The decisions that describe Lakeflow mechanics (DD-02, DD-06, DD-07, DD-10, DD-13, DD-16, DD-17) are updated as
  each layer is rebuilt. The Lakeflow version stays in the git history (PRs #6 to #9).
- Latency stays triggered, as before; the dashboard shows the state as of the last Job run. On serverless the
  schedule sets it: on average about half the interval, because records keep arriving between runs (a 2-minute
  schedule gave about 1 minute). Always-on streams (`processingTime`) are not available on serverless jobs.

## DD-25: The producer plays matches second by second and paces sending with --speed

**Context.** The first producer moved in 5-minute steps and sent a whole run at once. A real feed has no fixed
step: odds change every few seconds, the clock goes out every minute, and goals, cards and corners come at random
moments, each with its own follow-up (a bet stop, the change, the markets reopening). Matches also differ in
length: stoppage time, and in cup matches extra time and penalties.

**Decision.**
- **Timeline.** Each match is simulated second by second from a pre-match full update 10 minutes before kick-off
  to its `match_stop`. A `match_list` of all matches comes first. Everything that happens in one second goes out
  as one `delta`, like the real feed batches its events. Events happen at rates per 90 minutes (about 2.7 goals, 3.5 yellow cards, 10 corners and
  rarely a red card per match). A goal sends `bet_stop(goal)`, the score change 3 s later and reopens the markets
  60 s later. An `odds_change` follows every 5 to 15 s while markets are open, with only the markets that
  changed. Stoppage time is drawn per period.
  About half the matches are knockout matches (`--knockout-rate`); a level one goes to 2 x 15 minutes of extra
  time and, if still level, to a penalty shootout.
- **Prices** come from a Poisson goal model: the chance of every final score, from the current score and the
  minutes left, prices every market with a 5% margin. Price and settlement use the same rule per outcome, so they
  never disagree. A market whose outcome is already certain (over 1.5 after two goals) is suspended.
- **Odds feed.** Before kick-off the prematch producer sends a `fixture_change` (`new`), the full set of
  markets and every 2 minutes a small price drift (at most 5%). At kick-off it hands the markets over and the
  live producer takes over. Most in-play bet stops come without a reason, which follows 4 to 10 s later. A goal
  that decides an over or "both teams score" market settles it 20 s later (`market_decided`); if VAR then
  cancels the goal, a `bet_settlement_rollback` reopens it. Each period ends with its markets `deactivated` and
  a `live` settlement. 5 to 15 minutes after the match the prematch producer confirms every live settlement that
  was not rolled back and closes the match (`event_status` `closed`). Both producers send `alive` every 10 s.
- **Incidents** get an ID when they happen; the player of a goal or card (and a goal's type and assist) is added
  30 to 90 s later as a correction (`delta_update`). Every period starts with a `kick_off` incident. About four times a match, a dangerous attack stops bets (`possible_goal`)
  without a goal.
- **Players.** Each team has a fixed synthetic squad of 18 (built from the team name, so the same team has the
  same `player_id`s in every run), sent as a `lineup` before kick-off. The producer tracks who is on the pitch:
  a forward scores more often than a defender, a sent-off player leaves, a second yellow goes to a player who is
  already booked, and 3 to 5 substitutions per team come between minutes 55 and 85, in 2 or 3 windows
  (sometimes one at half time, one more in extra time).
- **More match events**, at rates per match:
  - a penalty (about 0.27): `bet_stop(penalty)` and `penalty_awarded`, the kick a minute later, scored 78% of
    the time (a goal with `goal_type = penalty`) or `penalty_missed`;
  - VAR (in matches with a video referee, `--var-rate`, 0.8): reviews 10% of goals (and every goal it cancels),
    15% of straight red cards and 25% of penalties, as a `var_review` and a `var_decision` about a minute later;
    an overturned incident is then deleted;
  - an interruption (`--interruption-rate`, 0.15 of matches): `bet_stop(match_interrupted)`, stage
    `interrupted` with a reason, play goes on 2 to 6 minutes later with the clock where it stopped;
  - added time is announced in the header when the clock reaches 45:00 or 90:00, and the referee plays up to
    45 seconds beyond it;
  - a late kick-off (`--delay-rate`, 0.1 of matches): stage `delayed` for 5 to 15 minutes, with pre-match prices
    going on;
  - in a shootout, every kick is an incident with its taker, scored or missed.
- **Coverage and context.** Half of the matches have deep coverage (`--deep-coverage-rate`): they also send the
  events of open play at rates per team per 90 minutes (about 50 attacks, 45 dangerous attacks, 40 ball safe, 22
  throw-ins, 11 free kicks, 8 goal kicks, 3 shots on target, 5 off target, 3.5 blocked, 2 offsides and an
  injury), with a pitch position for shots, free kicks, corners and penalties, and possession every minute.
  Each match draws its weather, pitch condition, attendance and kick-off team, whether it is followed at the
  venue or on TV (deep matches always at the venue), its expected latency, whether VAR is used, and whether its
  coverage is confirmed before kick-off.
- **Scenarios** that are valid data but test the pipeline, listed in the `synthetic-fault` header like the
  invalid faults:

  | Scenario | Option | What the pipeline must handle |
  |---|---|---|
  | VAR deletes a goal | `--goal-cancel-rate` (0.05) | A deletion that lowers the score |
  | A card entered by mistake | `--card-delete-rate` (0.03) | A deletion of a card |
  | Recovery update | `--recovery-rate` | A full state in the middle of a half |
  | Odds producer down for 40 to 90 s | `--producer-down-rate` (chance per run) | No `alive` and no live odds; then `alive` with `subscribed` false, a full `odds_change` per fixture and a `snapshot_complete`. Bets stay stopped meanwhile |
  | Wrong prices for 30 to 90 s | `--incorrect-odds-rate` (share of matches) | The `1x2` prices are reversed, then corrected, and a `bet_cancel` (`incorrect_odds`) voids the bets of that window. In 30% of cases the cancel is widened 2 to 5 minutes later: a `bet_cancel_rollback` and a cancel of the whole market |
  | Goal entered late | `--late-goal-rate` (share of goals) | The feed learns of a goal 15 to 30 s after it happened; the bets taken in that window are cancelled (`goal_entered_late`) |
  | Scout offline for 2 to 5 minutes | `--scout-disconnect-rate` | Bets stop (`feed_health`) and the header says the scout is offline; no data, then late updates (old `recorded_at` and `match_clock`) and a recovery full update |
  | Abandoned match | `--abandon-rate` | Every open market void |
- **Event time and send time are separate.** `provider_event_time` is the simulated time at which the feed
  published the message (for a held update: the reconnect time; its `recorded_at` keeps the moment it
  happened). `--speed` only decides when the producer hands a message to Kafka: `0` sends everything at once
  (tests, backfills), `1` sends in real time (a run takes two to three hours, confirmations included), `10` sends ten times faster. Late
  and reordered records are sent as soon as their turn comes.

**Consequences.**
- About 550 to 600 odds messages per match (most of them `odds_change`, about 3 KB each), 250 to 500 live-game
  messages (a deep-coverage match adds about 600 deltas for its open-play events, and its full updates run to 2
  or 3 pages), and an `alive` every 10 s per producer for the whole run: about 5,500 to 6,000 messages and 8 to
  10 MB for the default 4 matches.
- The lakehouse gets a player dimension, VAR and penalty facts, substitutions, interruptions with a reason, shot
  maps and attack pressure for deep matches, and feed-quality facts from the header (latency, coverage source),
  all from the same two topics.
- With `--speed` above 1, event times run ahead of the wall clock. That is fine for the lakehouse, which measures
  lateness and latency on Kafka time (DD-12).
- The Databricks jobs run on a schedule (DD-24), so a paced run shows up on the dashboard in steps, as of the last
  job run.
