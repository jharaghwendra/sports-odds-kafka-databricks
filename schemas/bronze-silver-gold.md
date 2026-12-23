# Bronze-to-Gold schemas

All timestamps are UTC ISO-8601 values in JSON and `TIMESTAMP` values in
Delta. IDs are strings to preserve provider IDs without narrowing assumptions.
The Bronze layer preserves the original event payload and Kafka lineage. The
Silver layer is the validated, queryable contract. Gold tables are optimized
for current-state dashboards and operational metrics.

## Bronze: `bronze_sports_events`

| Column | Type | Definition |
|---|---|---|
| `kafka_topic` | STRING | Kafka topic read by Databricks. |
| `kafka_partition` | INT | Kafka partition number. |
| `kafka_offset` | BIGINT | Kafka offset; unique within topic/partition. |
| `kafka_timestamp` | TIMESTAMP | Kafka record timestamp when available. |
| `event_key` | STRING | Kafka message key, normally `fixture_id`. |
| `event_id` | STRING | Producer event identifier for deduplication. |
| `event_type` | STRING | `livegame` or `liveodds`. |
| `schema_version` | STRING | Contract version, for example `1.0`. |
| `provider_event_time` | TIMESTAMP | Event timestamp supplied by the upstream producer. |
| `ingested_at` | TIMESTAMP | Databricks ingestion timestamp. |
| `payload_json` | STRING | Original JSON payload, retained for replay/audit. |
| `parse_status` | STRING | `parsed`, `invalid_json`, or `invalid_contract`. |
| `ingest_date` | DATE | Partition date derived from `ingested_at`. |

Recommended partition: `ingest_date`; retain Kafka metadata indefinitely or
according to the portfolio retention policy.

## Silver: `silver_livegame_events`

| Column | Type | Definition |
|---|---|---|
| `event_id` | STRING | Stable event ID; deduplication key with `fixture_id`. |
| `fixture_id` | STRING | Match/live-game identifier. |
| `sport` | STRING | Sport name, such as `football`. |
| `competition` | STRING | Tournament or competition label. |
| `home_team` | STRING | Home competitor. |
| `away_team` | STRING | Away competitor. |
| `status` | STRING | Match state such as `live`, `suspended`, `finished`. |
| `period` | STRING | Current period/phase. |
| `clock_seconds` | INT | Elapsed match clock in seconds. |
| `home_score` | INT | Home score. |
| `away_score` | INT | Away score. |
| `home_corners` | INT | Home corners, nullable when unavailable. |
| `away_corners` | INT | Away corners, nullable when unavailable. |
| `provider_event_time` | TIMESTAMP | Event time from the processed feed. |
| `producer_sequence` | BIGINT | Monotonic sequence per fixture when available. |
| `source_topic` | STRING | Kafka source topic. |
| `source_partition` | INT | Kafka source partition. |
| `source_offset` | BIGINT | Kafka source offset. |
| `received_at` | TIMESTAMP | Databricks processing time. |
| `is_valid` | BOOLEAN | Contract and business-rule validation result. |
| `quarantine_reason` | STRING | Reason when invalid; otherwise null. |

## Silver: `silver_liveodds_events`

| Column | Type | Definition |
|---|---|---|
| `event_id` | STRING | Stable odds event ID. |
| `fixture_id` | STRING | Related live-game identifier. |
| `market_id` | STRING | Provider/application market identifier. |
| `market_type` | STRING | Normalized market type, such as `match_result`. |
| `selection_id` | STRING | Selection/outcome identifier. |
| `selection_name` | STRING | Human-readable selection label. |
| `decimal_price` | DECIMAL(10,4) | Decimal odds; positive when active. |
| `is_active` | BOOLEAN | Whether the selection can be offered. |
| `suspension_reason` | STRING | Suspension reason, nullable. |
| `provider_event_time` | TIMESTAMP | Event time from the processed feed. |
| `producer_sequence` | BIGINT | Ordering sequence per fixture/market when available. |
| `source_topic` | STRING | Kafka source topic. |
| `source_partition` | INT | Kafka source partition. |
| `source_offset` | BIGINT | Kafka source offset. |
| `received_at` | TIMESTAMP | Databricks processing time. |
| `is_valid` | BOOLEAN | Contract and business-rule validation result. |
| `quarantine_reason` | STRING | Reason when invalid; otherwise null. |

## Gold: `gold_live_fixture_current`

One current row per fixture, selected using the greatest valid
`producer_sequence` and then `provider_event_time`.

| Column | Type | Definition |
|---|---|---|
| `fixture_id` | STRING | Primary business key. |
| `sport` | STRING | Sport. |
| `competition` | STRING | Competition. |
| `home_team` | STRING | Home team. |
| `away_team` | STRING | Away team. |
| `status` | STRING | Current fixture status. |
| `period` | STRING | Current period. |
| `clock_seconds` | INT | Current elapsed clock. |
| `home_score` | INT | Current home score. |
| `away_score` | INT | Current away score. |
| `last_event_time` | TIMESTAMP | Latest provider event time. |
| `updated_at` | TIMESTAMP | Gold projection update time. |
| `source_event_id` | STRING | Event that produced the current state. |

## Gold: `gold_live_odds_current`

One current row per fixture, market, and selection.

| Column | Type | Definition |
|---|---|---|
| `fixture_id` | STRING | Related fixture. |
| `market_id` | STRING | Market business key. |
| `market_type` | STRING | Normalized market type. |
| `selection_id` | STRING | Selection business key. |
| `selection_name` | STRING | Display label. |
| `decimal_price` | DECIMAL(10,4) | Current price. |
| `is_active` | BOOLEAN | Current tradability. |
| `suspension_reason` | STRING | Current suspension reason. |
| `last_event_time` | TIMESTAMP | Latest provider event time. |
| `updated_at` | TIMESTAMP | Gold projection update time. |
| `source_event_id` | STRING | Event that produced the current state. |

## Gold: `gold_bookmaker_live_metrics`

Five-minute aggregates for bookmaker dashboards.

| Column | Type | Definition |
|---|---|---|
| `window_start` | TIMESTAMP | Inclusive five-minute window start. |
| `window_end` | TIMESTAMP | Exclusive five-minute window end. |
| `sport` | STRING | Sport dimension. |
| `competition` | STRING | Competition dimension. |
| `active_fixtures` | BIGINT | Distinct fixtures with active events. |
| `active_markets` | BIGINT | Distinct active markets. |
| `active_selections` | BIGINT | Distinct active selections. |
| `suspended_selections` | BIGINT | Distinct suspended selections. |
| `odds_updates` | BIGINT | Count of valid odds updates. |
| `invalid_events` | BIGINT | Count of quarantined events. |
| `calculated_at` | TIMESTAMP | Aggregate update time. |

## Gold: `gold_live_fixture_history`

Append-only, replayable fixture-state history. This table preserves every
valid Silver live-game event after normalization, including states that are no
longer current. It supports audit queries, replay verification, and
time-travel analysis.

| Column | Type | Definition |
|---|---|---|
| `event_id` | STRING | Stable event identifier. |
| `fixture_id` | STRING | Match/live-game identifier. |
| `sport` | STRING | Sport. |
| `competition` | STRING | Competition. |
| `home_team` | STRING | Home competitor. |
| `away_team` | STRING | Away competitor. |
| `status` | STRING | Fixture status at this event. |
| `period` | STRING | Period/phase at this event. |
| `clock_seconds` | INT | Elapsed match clock. |
| `home_score` | INT | Home score at this event. |
| `away_score` | INT | Away score at this event. |
| `provider_event_time` | TIMESTAMP | Upstream producer event time. |
| `producer_sequence` | BIGINT | Producer sequence for ordering and replay. |
| `source_topic` | STRING | Kafka topic. |
| `source_partition` | INT | Kafka partition. |
| `source_offset` | BIGINT | Kafka offset. |
| `received_at` | TIMESTAMP | Databricks processing time. |
| `recorded_at` | TIMESTAMP | Gold history append time. |

Recommended uniqueness key: `(fixture_id, event_id)` with Kafka lineage retained
for exact replay diagnostics. This table is append-only; corrections should be
represented by later events rather than updates.

## Gold: `gold_pipeline_quality_metrics`

Operational reporting metrics for feed-health dashboards. Each row represents one
measurement window, topic, and optionally event type. It covers input volume,
validity, duplicates, quarantine, ordering/lateness, processing latency, and
the latest consumed Kafka position.

| Column | Type | Definition |
|---|---|---|
| `window_start` | TIMESTAMP | Inclusive measurement-window start. |
| `window_end` | TIMESTAMP | Exclusive measurement-window end. |
| `kafka_topic` | STRING | Topic measured. |
| `event_type` | STRING | `livegame`, `liveodds`, or `all`. |
| `input_events` | BIGINT | Total records observed from Kafka. |
| `valid_events` | BIGINT | Records passing contract and business validation. |
| `duplicate_events` | BIGINT | Records identified as duplicates. |
| `quarantined_events` | BIGINT | Records written to quarantine. |
| `late_events` | BIGINT | Records arriving after the configured watermark. |
| `out_of_order_events` | BIGINT | Records whose sequence/time is older than the current fixture state. |
| `processing_latency_ms_avg` | DOUBLE | Average ingestion-to-processing latency in milliseconds. |
| `processing_latency_ms_p95` | DOUBLE | 95th-percentile processing latency in milliseconds. |
| `latest_kafka_partition` | INT | Partition containing the latest observed record. |
| `latest_kafka_offset` | BIGINT | Latest observed offset for the topic/partition. |
| `latest_event_time` | TIMESTAMP | Provider event time of the latest observed record. |
| `calculated_at` | TIMESTAMP | Metric calculation timestamp. |

Partition by `window_start` and retain enough history to support operational
trend reporting. Dashboards can use this table for feed-health cards, data-quality
trends, and lag/latency alerts without querying Bronze directly.

## Invalid-event quarantine

Invalid JSON, missing business keys, non-positive active prices, and contract
version failures should be written to
`silver_sports_events_quarantine` with the original Bronze lineage, payload,
validation rule, and failure timestamp. Invalid records must not silently
become current Gold state.

