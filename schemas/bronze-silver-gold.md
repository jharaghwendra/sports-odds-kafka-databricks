# Bronze, Silver and Gold table specification

Table-level specification for the lakehouse. The reasoning behind each choice is in
[`../docs/design-decisions.md`](../docs/design-decisions.md) (referenced as DD-nn below).

> **Contract 2.0 in progress (Phase 8).** The sections below describe the tables of Phases 3 to 7 (contract 1.0,
> Lakeflow pipelines). They were removed for the fresh start (DD-23) and are rebuilt on contract 2.0 with
> Structured Streaming jobs (DD-24). The planned tables are listed in
> [Planned: contract 2.0 tables](#planned-contract-20-tables-phase-8).

**Conventions**

- Fully qualified names: `<catalog>.<schema>.<table>`. The catalog is `sports_odds_dev` or `sports_odds_prod`
  (DD-01). Names below omit the catalog.
- All timestamps are UTC: ISO-8601 text in JSON, `TIMESTAMP` in Delta.
- IDs are `STRING`, to keep provider IDs without assumptions about their format.
- Lineage columns (`source_cluster`, `source_topic`, `source_partition`, `source_offset`) trace every Silver and
  Gold row back to one Kafka record. Topic, partition and offset are unique only within one Kafka cluster (DD-17).

```text
Kafka topics ──► bronze.sports_events ──┬──► silver.livegame_events ──┬──► gold.live_fixture_current
                                        │                             ├──► gold.live_fixture_history
                                        │                             └──► (fixture dimension) ─┐
                                        ├──► silver.liveodds_events ──┬──► gold.live_odds_current │
                                        │                             └──► gold.bookmaker_live_metrics
                                        └──► silver.sports_events_quarantine
bronze + silver + quarantine ──► gold.pipeline_quality_metrics, gold.kafka_partition_progress
bronze + silver + gold ──► (dq_checks task) ──► ops.dq_check_results
```

---

## Bronze

### `bronze.sports_events`

Immutable copy of every Kafka record from both topics (DD-02). Append-only.
Unique key: `(kafka_cluster, kafka_topic, kafka_partition, kafka_offset)`, where a NULL `kafka_cluster` counts
as one value (the Confluent records of Phase 3; none since the fresh start, DD-23). Cluster by: `ingest_date`,
`kafka_topic`. Requires the Kafka source option `includeHeaders = true`.
Implementation (DD-24): the Structured Streaming task [`../src/jobs/bronze_ingest.py`](../src/jobs/bronze_ingest.py)
runs [`../src/lakehouse/bronze.py`](../src/lakehouse/bronze.py) with `Trigger.AvailableNow`. The table is created
by `bronze_table_ddl()` on the first run; the stream appends to it through the Delta sink, with its checkpoint in
`/Volumes/<catalog>/ops/checkpoints/<stream name>`, so every Kafka record is written exactly once.
`parse_status = 'parsed'` means only that the value is a readable JSON object; it does not mean a valid event
(Silver checks the contract, DD-03, DD-04). No Bronze checks drop or block rows.

| Column | Type | Definition |
|---|---|---|
| `kafka_topic` | STRING | Source topic. |
| `kafka_partition` | INT | Source partition. |
| `kafka_offset` | BIGINT | Source offset; unique within topic and partition. |
| `kafka_timestamp` | TIMESTAMP | Kafka record timestamp: the producer's send time under the topic default `message.timestamp.type = CreateTime` (broker append time if the topic uses `LogAppendTime`). |
| `event_key` | STRING | Kafka message key (the `fixture_id`). |
| `kafka_headers` | MAP<STRING, STRING> | All Kafka headers, values decoded as UTF-8. |
| `synthetic_fault` | STRING | Value of the `synthetic-fault` header, if present (test lineage only). Comma-separated when several faults hit one record, e.g. `late,reordered`: test membership with `array_contains(split(synthetic_fault, ','), '<fault>')`, not `=`. |
| `payload_json` | STRING | Kafka value exactly as received, decoded as UTF-8. |
| `parse_status` | STRING | `parsed` or `invalid_json` (DD-03). |
| `event_type` | STRING | Best-effort extract; null if unparseable. |
| `event_id` | STRING | Best-effort extract. |
| `fixture_id` | STRING | Best-effort extract. |
| `schema_version` | STRING | Best-effort extract. |
| `provider_event_time` | TIMESTAMP | Best-effort extract. |
| `producer_sequence` | BIGINT | Best-effort extract. |
| `ingested_at` | TIMESTAMP | Databricks ingestion time. |
| `ingest_date` | DATE | Date of `ingested_at`. |
| `kafka_cluster` | STRING | Kafka cluster the record was read from (`aiven`). NULL for the records read from Confluent Cloud in Phase 3 (DD-17). Last column because it was added later. |

---

## Silver

Every Bronze record is routed to exactly one of the three Silver tables (DD-04). The two event tables contain
**only** rows that pass every rule, deduplicated on `event_id` (watermark: 10 minutes on `kafka_timestamp`,
DD-06). The first arrival of an `event_id` is kept, which may be the producer's copy rather than its original.

Implementation: [`../src/pipelines/silver/silver.py`](../src/pipelines/silver/silver.py), in the
Silver transform pipeline (DD-16). The payload contracts are
`StructType`s in [`../src/lakehouse/event_schemas.py`](../src/lakehouse/event_schemas.py) and the rules are in
[`../src/lakehouse/rules.py`](../src/lakehouse/rules.py), both unit-tested against the JSON Schemas.
- The payload is parsed with `from_json` and the event's `StructType`, so a missing or mistyped value becomes null
  and is reported by a rule, never a stream failure. Nested objects are flattened (`score.home` → `home_score`).
- Content rules only run on parsed payloads, so broken JSON gets exactly one reason: `invalid_json`.
- The quarantine table is one streaming table fed by two append flows, one per topic.
- Fail-fast invariants (`expect_all_or_fail`) guard the output. Event tables: `event_id` and `fixture_id`
  present, `producer_sequence ≥ 1`. Quarantine: at least one reason. These can only fail through a code bug.

### `silver.livegame_events`

Source: Bronze records from `sports.livegame.v1` that pass the live-game contract.
Contract: [`livegame-event.schema.json`](livegame-event.schema.json). Cluster by: `fixture_id`.

| Column | Type | Definition |
|---|---|---|
| `event_id` | STRING | Unique event identifier (deduplication key). |
| `fixture_id` | STRING | Match identifier. |
| `schema_version` | STRING | Contract version (`1.0`). |
| `sport` | STRING | Sport, e.g. `football`. |
| `competition` | STRING | Competition name. |
| `home_team` | STRING | Home competitor. |
| `away_team` | STRING | Away competitor. |
| `status` | STRING | `scheduled`, `live`, `suspended` or `finished`. |
| `period` | STRING | Match phase, e.g. `pre_match`, `first_half`, `half_time`, `second_half`, `full_time`. |
| `clock_seconds` | INT | Elapsed match clock, ≥ 0. |
| `home_score` | INT | Home score, ≥ 0 (from `score.home`). |
| `away_score` | INT | Away score, ≥ 0 (from `score.away`). |
| `provider_event_time` | TIMESTAMP | Event time from the producer. |
| `producer_sequence` | BIGINT | Per-fixture sequence across both topics (DD-15). |
| `source_topic` | STRING | Kafka topic. |
| `source_partition` | INT | Kafka partition. |
| `source_offset` | BIGINT | Kafka offset. |
| `kafka_timestamp` | TIMESTAMP | Kafka record timestamp. |
| `ingested_at` | TIMESTAMP | Bronze ingestion time. |
| `processed_at` | TIMESTAMP | Silver processing time. |
| `source_cluster` | STRING | Kafka cluster (`aiven`; NULL = Confluent Cloud, Phase 3) (DD-17). |

Rules (any failure → quarantine): `event_type = 'livegame'` on the live-game topic; `schema_version = '1.0'`;
`event_id`, `fixture_id` and all other contract-required fields present; `provider_event_time` is a timestamp;
`producer_sequence ≥ 1`; `status` in the allowed set; `clock_seconds ≥ 0`; both scores ≥ 0.

### `silver.liveodds_events`

Source: Bronze records from `sports.liveodds.v1` that pass the live-odds contract.
Contract: [`liveodds-event.schema.json`](liveodds-event.schema.json). Cluster by: `fixture_id`.

| Column | Type | Definition |
|---|---|---|
| `event_id` | STRING | Unique event identifier (deduplication key). |
| `fixture_id` | STRING | Related match. |
| `schema_version` | STRING | Contract version (`1.0`). |
| `market_id` | STRING | Market identifier. |
| `market_type` | STRING | Market type, e.g. `match_result`. |
| `selection_id` | STRING | Selection (outcome) identifier. |
| `selection_name` | STRING | Selection label, e.g. `home`, `draw`, `away`. |
| `decimal_price` | DECIMAL(10,4) | Decimal odds; always > 1.0, including while suspended (DD-08). |
| `is_active` | BOOLEAN | Whether the selection can currently be bet on. |
| `suspension_reason` | STRING | e.g. `goal_scored`, `match_finished`; null when active. |
| `provider_event_time` | TIMESTAMP | Event time from the producer. |
| `producer_sequence` | BIGINT | Per-fixture sequence across both topics (DD-15). |
| `source_topic` | STRING | Kafka topic. |
| `source_partition` | INT | Kafka partition. |
| `source_offset` | BIGINT | Kafka offset. |
| `kafka_timestamp` | TIMESTAMP | Kafka record timestamp. |
| `ingested_at` | TIMESTAMP | Bronze ingestion time. |
| `processed_at` | TIMESTAMP | Silver processing time. |
| `source_cluster` | STRING | Kafka cluster (`aiven`; NULL = Confluent Cloud, Phase 3) (DD-17). |

Rules (any failure → quarantine): `event_type = 'liveodds'` on the live-odds topic; `schema_version = '1.0'`;
`event_id`, `fixture_id`, `market_id`, `selection_id` and all other contract-required fields present;
`provider_event_time` is a timestamp; `producer_sequence ≥ 1`; `decimal_price > 1.0`; `is_active` not null.

### `silver.sports_events_quarantine`

Every record that fails JSON parsing or any rule, from both topics. Not deduplicated. Cluster by: `ingest_date`.

| Column | Type | Definition |
|---|---|---|
| `kafka_topic` | STRING | Source topic. |
| `kafka_partition` | INT | Source partition. |
| `kafka_offset` | BIGINT | Source offset. |
| `kafka_timestamp` | TIMESTAMP | Kafka record timestamp. |
| `event_key` | STRING | Kafka message key. |
| `event_type` | STRING | Extracted event type; null if unknown. |
| `event_id` | STRING | Extracted event ID; null if missing. |
| `attributed_fixture_id` | STRING | Payload `fixture_id`, otherwise the Kafka key (DD-11). |
| `schema_version` | STRING | Extracted contract version; null if missing. |
| `payload_json` | STRING | Original Kafka value. |
| `quarantine_reasons` | ARRAY<STRING> | Every failed rule, as reason codes (DD-05). |
| `primary_reason` | STRING | First element of `quarantine_reasons`. |
| `synthetic_fault` | STRING | Injected fault from the Kafka header, if any (test lineage only). |
| `ingested_at` | TIMESTAMP | Bronze ingestion time. |
| `quarantined_at` | TIMESTAMP | Silver processing time. |
| `ingest_date` | DATE | Date of `ingested_at`. |
| `kafka_cluster` | STRING | Kafka cluster (`aiven`; NULL = Confluent Cloud, Phase 3) (DD-17). |

Reason codes: `invalid_json`, `unknown_event_type`, `unsupported_schema_version`, `missing_event_id`,
`missing_fixture_id`, `missing_required_field`, `invalid_event_time`, `invalid_sequence`, `invalid_status`,
`negative_clock`, `negative_score`, `invalid_price`. Definitions and the mapping to producer faults: DD-05.

---

## Gold

### `gold.live_fixture_current`

One row per fixture: its latest valid state. AUTO CDC flow (SCD type 1) from `silver.livegame_events`.
Key: `fixture_id`. Sequence: `(producer_sequence, provider_event_time, source_offset)` (DD-07).

| Column | Type | Definition |
|---|---|---|
| `fixture_id` | STRING | Primary key. |
| `sport` | STRING | Sport. |
| `competition` | STRING | Competition. |
| `home_team` | STRING | Home team. |
| `away_team` | STRING | Away team. |
| `status` | STRING | Current status. |
| `period` | STRING | Current period. |
| `clock_seconds` | INT | Current match clock. |
| `home_score` | INT | Current home score. |
| `away_score` | INT | Current away score. |
| `last_event_time` | TIMESTAMP | `provider_event_time` of the winning event. |
| `producer_sequence` | BIGINT | Sequence of the winning event. |
| `source_event_id` | STRING | `event_id` of the winning event. |
| `source_topic` | STRING | Kafka topic of the winning event. |
| `source_partition` | INT | Kafka partition of the winning event. |
| `source_offset` | BIGINT | Kafka offset of the winning event. |
| `updated_at` | TIMESTAMP | Time this row was last changed. |
| `source_cluster` | STRING | Kafka cluster of the winning event (DD-17). |

### `gold.live_odds_current`

One row per fixture, market and selection: its latest valid price. AUTO CDC flow (SCD type 1) from
`silver.liveodds_events`. Key: `(fixture_id, market_id, selection_id)`. Sequence as above (DD-07).

| Column | Type | Definition |
|---|---|---|
| `fixture_id` | STRING | Key part. |
| `market_id` | STRING | Key part. |
| `selection_id` | STRING | Key part. |
| `market_type` | STRING | Market type. |
| `selection_name` | STRING | Selection label. |
| `decimal_price` | DECIMAL(10,4) | Current (or last offered, if suspended) price. |
| `is_active` | BOOLEAN | Current tradability. |
| `suspension_reason` | STRING | Current suspension reason. |
| `last_event_time` | TIMESTAMP | `provider_event_time` of the winning event. |
| `producer_sequence` | BIGINT | Sequence of the winning event. |
| `source_event_id` | STRING | `event_id` of the winning event. |
| `source_topic` | STRING | Kafka topic of the winning event. |
| `source_partition` | INT | Kafka partition of the winning event. |
| `source_offset` | BIGINT | Kafka offset of the winning event. |
| `updated_at` | TIMESTAMP | Time this row was last changed. |
| `source_cluster` | STRING | Kafka cluster of the winning event (DD-17). |

### `gold.live_fixture_history`

Every version of every fixture's match state, as a slowly changing dimension of type 2 (built with AUTO CDC,
SCD type 2). Used for audit, replay checks and settlement disputes. Only fixtures in Gold scope (DD-18).
Unique key: (`fixture_id`, `__START_AT`). Cluster by: `fixture_id`.

- **New version:** only when the match state changes: `sport`, `competition`, `home_team`, `away_team`,
  `status`, `period`, `home_score` or `away_score`.
- **No new version:** when only `clock_seconds`, `last_event_time`, `producer_sequence`, the lineage columns or
  `updated_at` change. The open version is updated in place, so it shows the clock of its latest event.
- **Ordering:** the DD-07 sequence `(producer_sequence, last_event_time, source_offset)`. A late event is placed
  where its sequence belongs, not at the end.
- **Open version:** `__END_AT IS NULL`. Exactly one per fixture, equal to the `gold.live_fixture_current` row.

| Column | Type | Definition |
|---|---|---|
| `fixture_id` … `source_cluster` | | The same 18 columns as `gold.live_fixture_current`, valid for this version. Lineage columns name the latest event that belongs to the version. |
| `__START_AT` | STRUCT | Sequence of the event that opened this version: `(producer_sequence, last_event_time, source_offset)`. |
| `__END_AT` | STRUCT | Sequence of the event that opened the next version; NULL for the open version. |

### `gold.bookmaker_live_metrics`

Trading-desk KPIs in 5-minute windows of event time, by sport and competition. Materialized view joining
`silver.liveodds_events` to the fixture dimension `gold.live_fixture_current` (DD-10). Valid market activity
only (DD-11), fixtures in Gold scope only (DD-18). Cluster by: `window_start`.
Implementation: [`../src/pipelines/gold/bookmaker_metrics.py`](../src/pipelines/gold/bookmaker_metrics.py).

| Column | Type | Definition |
|---|---|---|
| `window_start` | TIMESTAMP | Inclusive 5-minute window start (on `provider_event_time`). |
| `window_end` | TIMESTAMP | Exclusive window end. |
| `sport` | STRING | Sport, or `unknown` if the fixture has no valid live-game event yet. |
| `competition` | STRING | Competition, or `unknown`. |
| `active_fixtures` | BIGINT | Distinct fixtures with at least one active selection in the window. |
| `active_markets` | BIGINT | Distinct markets with at least one active selection. |
| `active_selections` | BIGINT | Distinct selections whose latest update in the window is active. |
| `suspended_selections` | BIGINT | Distinct selections whose latest update in the window is suspended. |
| `odds_updates` | BIGINT | Count of valid odds events. |
| `calculated_at` | TIMESTAMP | View refresh time. |

### `gold.pipeline_quality_metrics`

Feed-health metrics in 5-minute windows of **Kafka time**, by Kafka cluster and topic. Materialized view over
Bronze, Silver and quarantine, covering every Bronze record (not limited to the Gold fixture scope). Metric
definitions: DD-12. Cluster by: `window_start`.
A Bronze record is valid if its Kafka position is in a Silver event table, quarantined if it is in quarantine,
and a duplicate if it is in neither.
Implementation: [`../src/pipelines/gold/feed_health.py`](../src/pipelines/gold/feed_health.py).

| Column | Type | Definition |
|---|---|---|
| `window_start` | TIMESTAMP | Inclusive 5-minute window start (on `kafka_timestamp`). |
| `window_end` | TIMESTAMP | Exclusive window end. |
| `kafka_cluster` | STRING | Kafka cluster (`aiven`; NULL = Confluent Cloud, Phase 3) (DD-17). |
| `kafka_topic` | STRING | Topic measured. |
| `input_events` | BIGINT | Bronze records. |
| `invalid_json_events` | BIGINT | Bronze records with `parse_status = 'invalid_json'`. |
| `valid_events` | BIGINT | Records written to a Silver event table (after deduplication). |
| `duplicate_events` | BIGINT | Records removed as duplicates. |
| `quarantined_events` | BIGINT | Records written to quarantine (includes `invalid_json`). |
| `late_events` | BIGINT | Records more than 10 minutes behind the fixture's event time (subset of out-of-order). |
| `out_of_order_events` | BIGINT | Records with a sequence lower than one already seen for the fixture. |
| `processing_latency_ms_avg` | DOUBLE | Average `ingested_at - kafka_timestamp`, in ms. |
| `processing_latency_ms_p95` | DOUBLE | 95th percentile of the same, in ms. |
| `latest_kafka_timestamp` | TIMESTAMP | Newest Kafka record timestamp in the window. |
| `calculated_at` | TIMESTAMP | View refresh time. |

Reconciliation per cluster, topic and window: `input_events = valid_events + duplicate_events + quarantined_events`.

Out-of-order and late events are measured per fixture stream. The test runs before DD-18 reused fixture IDs
such as `fixture-0001` across runs, so on those runs a new run's first events count as out of order against the
previous run. Read these two metrics on runs with unique fixture IDs.

### `gold.kafka_partition_progress`

Latest consumed position per cluster, topic and partition, for feed-health dashboards (DD-13). Materialized view
over Bronze. Implementation: [`../src/pipelines/gold/feed_health.py`](../src/pipelines/gold/feed_health.py).

| Column | Type | Definition |
|---|---|---|
| `kafka_cluster` | STRING | Kafka cluster (`aiven`; NULL = Confluent Cloud, Phase 3) (DD-17). |
| `kafka_topic` | STRING | Topic. |
| `kafka_partition` | INT | Partition. |
| `latest_offset` | BIGINT | Highest offset ingested. |
| `records_ingested` | BIGINT | Total records ingested from this partition. |
| `latest_kafka_timestamp` | TIMESTAMP | Kafka record timestamp of the newest record. |
| `latest_ingested_at` | TIMESTAMP | When the newest record was ingested. |

---

## Ops

### `ops.dq_check_results`

One row per data-quality check per Job run, written by the `dq_checks` task (DD-19). Created by the check file
itself (`CREATE TABLE IF NOT EXISTS`), not by a pipeline. Unique key: (`run_id`, `check_name`); a repaired run
replaces its own earlier rows. Implementation: [`../src/dq/dq_checks.sql`](../src/dq/dq_checks.sql).

| Column | Type | Definition |
|---|---|---|
| `run_id` | STRING | Job run that ran the checks. |
| `check_name` | STRING | Check name, e.g. `gold_fixture_no_regression`. |
| `layer` | STRING | Layer the check protects: `silver`, `gold`, or `test` for the alert test. |
| `failing_rows` | BIGINT | Rows that break the rule; 0 means passed. |
| `passed` | BOOLEAN | `failing_rows = 0`. |
| `checked_at` | TIMESTAMP | When the check ran. |

| Check | Rule (0 failing rows = pass) |
|---|---|
| `silver_every_record_routed` | Every Bronze record is in a Silver event table, in quarantine, or a duplicate of an `event_id` that is in Silver; none is in both (DD-04). |
| `silver_unique_event_id` | No `event_id` twice across both Silver event tables (DD-06). |
| `silver_fault_reason_mapping` | Every injected invalid fault is in quarantine with its expected reason (DD-05). |
| `gold_fixture_no_regression` | Every `live_fixture_current` row is the highest-sequence Silver event of its fixture (DD-07). |
| `gold_odds_no_regression` | The same for every `live_odds_current` selection. |
| `gold_history_open_version` | Exactly one open version per fixture, equal to the current row. |
| `gold_history_no_gaps` | Each history version ends where the next one starts. |
| `gold_quality_window_reconciles` | Every `pipeline_quality_metrics` window: input = valid + duplicates + quarantined. |
| `gold_partition_progress_complete` | `records_ingested = latest_offset + 1` for every partition. |
| `dq_force_failure` | Only when the Job parameter `dq_force_failure = true`: always fails, to test the alert. |

---

## Planned: contract 2.0 tables (Phase 8)

Contracts: [`livegame-event.v2.schema.json`](livegame-event.v2.schema.json),
[`liveodds-event.v2.schema.json`](liveodds-event.v2.schema.json), examples in [`examples/v2/`](examples/v2/)
(DD-21). Grain, key and source are fixed here. Column lists are written into this file in Phase 8c (Silver)
and 8d (Gold), when the tables are built. Every table is built by a Structured Streaming job (DD-24) and starts
empty (DD-23). Bronze keeps its columns.

```text
bronze.sports_events ──┬──► silver.match_events ──┬──► silver.match_state ──┬──► gold.live_fixture_current
   (2.0 records)       │                         │  (merged, DD-22)       ├──► gold.live_fixture_history
                       │                         │                        └──► gold.match_team_stats
                       │                         ├──► silver.match_incidents ──► gold.live_match_incidents
                       │                         │   (upsert + soft delete)
                       │                         ├──► silver.match_lineups ────► gold.dim_player
                       │                         └──► silver.fixture_list ─────► gold.feed_coverage
                       ├──► silver.odds_change_outcomes ──► silver.odds_market_state ──┬──► gold.live_odds_current
                       │                                     (merged, DD-22)           ├──► gold.bookmaker_live_metrics
                       ├──► silver.bet_stops ──────────────────────────────────────────┴──► gold.market_availability
                       ├──► silver.bet_settlement_outcomes ──┬──► gold.settlement_results
                       ├──► silver.bet_settlement_rollbacks ─┤
                       ├──► silver.bet_cancels ──────────────┴──► gold.bet_cancellations
                       ├──► silver.producer_status ──────────────► gold.producer_availability
                       └──► silver.sports_events_quarantine
```

### Silver (Phase 8c)

| Table | Grain | Key | Source and notes |
|---|---|---|---|
| `silver.match_events` | One valid live-game message (match list, lineup, full update page, delta, correction, match stop) | `event_id` | Live-game topic, 2.0. Dedup as DD-06. The header flattened into columns; changed totals kept per field group. |
| `silver.match_state` | Complete match state after one accepted `match_update` | `(fixture_id, producer_sequence)` | Merge of `match_events` (DD-22), pages of a full update joined. Every field group plus the sequence it came from: the header (stage, clock, bet status, scout connection, coverage level, status and source, expected latency, VAR), match info (teams, abbreviations, weather, pitch, attendance, kick-off team), score, period scores, penalty score, and one group per statistic (deep ones NULL for `basic` coverage). |
| `silver.match_incidents` | One incident | `incident_id` | Merge of `match_events` (DD-22): inserted from a delta, corrected by a `delta_update` (player, goal type, assist), soft-deleted by a `delta_update` or by a newer full update that no longer lists it (`is_deleted`, `deleted_at`). Keeps `match_clock`, `recorded_at` and the arrival time, so late entries are visible, the pitch position (`position_x`, `position_y`), and the type-specific fields (`player_id`, `goal_type`, `assist_player_id`, `penalty_reason`, `player_out_id` / `player_in_id`, `var_subject`, `var_outcome`, `reviewed_incident_id`). |
| `silver.match_lineups` | One player of one fixture | `(fixture_id, player_id)` | `lineup` messages: team side, name, shirt number, position, starter. |
| `silver.fixture_list` | One fixture | `fixture_id` | `match_list` entries (teams, competition, scheduled start, coverage level), closed by its `match_stop` (`stop_reason`, `stopped_at`). |
| `silver.odds_change_outcomes` | One outcome (or one market without outcomes) of one `odds_change` | `(event_id, market_id, outcome_id)` | Odds topic, 2.0. Producer, market status, main line, `total` line as a decimal, price, probability, `active`; the `match_status` flattened (event status, score, clock, cards, corners); `betstop_reason`, `betting_status`, expected totals and supremacy. |
| `silver.odds_market_state` | One market | `market_id` | Merge of `odds_change_outcomes` (DD-22): the latest status, main line and outcome prices per market and the producer and sequence they came from. A full set replaces every market of the fixture. |
| `silver.bet_stops` | One `bet_stop` | `event_id` | Odds topic, 2.0. Producer, market status (`suspended` / `deactivated`), reason: the one in the message, or the `betstop_reason` of the next `odds_change` of the fixture (with a flag that it came later). |
| `silver.bet_settlement_outcomes` | One outcome of one settled market | `(event_id, outcome_id)` | Odds topic, 2.0. Result, void factor and reason, settlement scope, `certainty`. A `confirmed` row supersedes the `live` one of the same market; a rolled-back market is marked. |
| `silver.bet_settlement_rollbacks` | One market of one rollback | `(event_id, market_id)` | `bet_settlement_rollback` messages. |
| `silver.bet_cancels` | One market of one cancel or cancel rollback | `(event_id, market_id)` | `bet_cancel` and `bet_cancel_rollback`: void reason, the `start_time` / `end_time` window (NULL for the whole market), and whether it is a rollback. |
| `silver.producer_status` | One `alive` or `snapshot_complete` | `event_id` | Producer, `subscribed`, recovery ID; gaps longer than 10 s between `alive` messages mark an outage. |
| `silver.fixture_changes` | One `fixture_change` | `event_id` | Change type (`new`, `start_time`) and the new start time. |
| `silver.sports_events_quarantine` | One rejected record | — | As today, with new reason codes for 2.0 (unknown message or feed type, header, stage, totals, market or outcome rules), defined in DD-05 in Phase 8c. |

### Gold, wave 1 (Phase 8d)

| Table | Grain | Key | For |
|---|---|---|---|
| `gold.live_fixture_current` | Fixture | `fixture_id` | Live board: stage, minute, score, half-time score, cards, corners (SCD 1). |
| `gold.live_fixture_history` | Version of a fixture's state | `(fixture_id, __START_AT)` | Match timeline (SCD 2). A new version when stage, score, cards or corners change. |
| `gold.live_match_incidents` | One incident | `incident_id` | Goals (with type and assist), cards, corners, penalties, shootout kicks, substitutions, VAR reviews and, for deep matches, shots with their pitch position, with match clock, team and player, from `silver.match_incidents`; deleted ones (VAR, mistakes) flagged, not counted. |
| `gold.dim_player` | Player | `player_id` | Name, team, position, shirt number, from `silver.match_lineups` (squads are stable per team). |
| `gold.match_team_stats` | Fixture and team | `(fixture_id, side)` | Cards, corners and penalties for every fixture; for deep coverage also attacks, dangerous attacks, shots on, off target and blocked, saves, free kicks, goal kicks, throw-ins, offsides, injuries, possession. Basic-coverage fixtures have NULL deep stats, not 0. |
| `gold.feed_coverage` | Fixture | `fixture_id` | Coverage level and source (venue / TV), expected latency, VAR, confirmed before kick-off or not, late kick-off, scout disconnects and their minutes, stop reason. |
| `gold.live_odds_current` | Outcome of a market | `(fixture_id, market_id, outcome_id)` | Current price board with market status (SCD 1). |
| `gold.market_availability` | Market and suspension interval | `(fixture_id, market_id, suspended_from)` | Time suspended vs open, reason (including penalty, VAR review and the interruption reason), time to reopen after a goal. |
| `gold.settlement_results` | Settled outcome | `(fixture_id, market_id, outcome_id)` | Won / lost / void factor, live and confirmed result and the delay to each, early (`market_decided`) settlements, rollbacks, void rate. |
| `gold.bet_cancellations` | Cancelled market and window | `(fixture_id, market_id, start_time)` | Bets cancelled for wrong prices or a late goal, net of cancel rollbacks, and the minutes the window covers. |
| `gold.producer_availability` | Producer outage | `(producer, down_from)` | Outages seen from missing `alive`, their length, and the time to `snapshot_complete`. |
| `gold.bookmaker_live_metrics` | 5-minute window, sport, competition, market type | window + dimensions | Activity and margin per market type. |
| `gold.pipeline_quality_metrics`, `gold.kafka_partition_progress` | As today | As today | Feed health, now also per message type. |

### Gold, wave 2 (later phase)

`gold.odds_movement` (opening, closing, minimum and maximum price per outcome, pre-match drift),
`gold.settlement_reconciliation` (provider result vs the result from the final score, live vs confirmed),
`gold.bettable_minutes` (minutes each market was open per match), `gold.daily_match_kpis` (matches, goals, void rate,
suspension share), `gold.var_kpis` (reviews and overturn rate per subject and competition), `gold.player_stats`
(goals, assists, cards per player), `gold.shot_map` (shots and goals by pitch zone, deep matches),
`gold.attack_pressure` (attacks and dangerous attacks per team and 5-minute window, deep matches).
