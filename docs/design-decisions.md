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
