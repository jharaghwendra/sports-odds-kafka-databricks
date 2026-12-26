"""Silver layer: validated, deduplicated events and the quarantine table.

Runs in the Silver transform pipeline; reads bronze.sports_events, owned by the Bronze ingest pipeline,
as a stream (DD-16).

Specification: schemas/bronze-silver-gold.md -> Silver
Decisions:     DD-04 (every record goes to exactly one table), DD-05 (reason codes), DD-06 (deduplication)

    bronze.sports_events --> livegame_checked --+--> silver.livegame_events          (valid, deduplicated)
                         |                      +--> silver.sports_events_quarantine (invalid, with reasons)
                         +-> liveodds_checked --+--> silver.liveodds_events          (valid, deduplicated)
                                                +--> silver.sports_events_quarantine

Steps
-----
1. check_events()       -> read one topic from Bronze, parse the JSON payload with its StructType (from_json),
                           and list every failed rule in quarantine_reasons ([] = valid)
2. valid_events()       -> valid rows only, duplicates removed            -> Silver event tables
3. quarantined_events() -> invalid rows only, with their reason codes     -> quarantine table
The event schemas and rules live in src/lakehouse/ (unit-tested against the JSON Schemas).
"""

import sys

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

# ---------------------------------------------------------------------------
# Settings. They come from the 'configuration' block in resources/sports_odds_silver.pipeline.yml.
# ---------------------------------------------------------------------------
BRONZE_SCHEMA = spark.conf.get("sports.schema.bronze")  # e.g. "bronze"
SILVER_SCHEMA = spark.conf.get("sports.schema.silver")  # e.g. "silver"
LIVEGAME_TOPIC = spark.conf.get("sports.kafka.livegame_topic")  # e.g. "sports.livegame.v1"
LIVEODDS_TOPIC = spark.conf.get("sports.kafka.liveodds_topic")  # e.g. "sports.liveodds.v1"

# Make src/lakehouse importable: the bundle uploads src/ to the workspace, and this setting holds its path,
# e.g. "/Workspace/Users/<you>/projects/sports_odds_streaming/dev/files/src".
SRC_PATH = spark.conf.get("sports.bundle.src_path")

if SRC_PATH not in sys.path:
    sys.path.append(SRC_PATH)

from lakehouse.event_schemas import flattened_columns, get_event_schema  # noqa: E402
from lakehouse.rules import quarantine_reasons_sql  # noqa: E402

# DD-06: re-sends that arrive within 10 minutes of Kafka time are removed.
DEDUP_WATERMARK = "10 minutes"

# Bronze columns carried into the checked views (the payload fields are re-read from the JSON).
BRONZE_COLUMNS_KEPT = [
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "event_key",
    "synthetic_fault",
    "payload_json",
    "parse_status",
    "ingested_at",
    "ingest_date",
    "kafka_cluster",
]

# Columns of silver.sports_events_quarantine, in table order.
QUARANTINE_COLUMNS = [
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "event_key",
    "event_type",
    "event_id",
    "attributed_fixture_id",
    "schema_version",
    "payload_json",
    "quarantine_reasons",
    "primary_reason",
    "synthetic_fault",
    "ingested_at",
    "quarantined_at",
    "ingest_date",
    # Added in DD-17, so it is the last column. Null for records read from Confluent Cloud in Phase 3.
    "kafka_cluster",
]

# Safety net: after validation these can never be false. If one is, the code has a bug, so stop the update.
VALID_EVENT_INVARIANTS = {
    "event_id_present": "event_id IS NOT NULL",
    "fixture_id_present": "fixture_id IS NOT NULL",
    "sequence_positive": "producer_sequence >= 1",
}


# ---------------------------------------------------------------------------
# Step 1: check every record of one topic against its contract
# ---------------------------------------------------------------------------
def check_events(topic: str, event_type: str) -> DataFrame:
    """Read one topic from Bronze and add the payload columns plus quarantine_reasons."""
    event_schema = get_event_schema(event_type)

    # Only the records of this topic, with the Bronze columns we keep.
    bronze_df = spark.readStream.table(BRONZE_SCHEMA + ".sports_events")
    topic_df = bronze_df.filter(F.col("kafka_topic") == topic)
    checked_df = topic_df.select(BRONZE_COLUMNS_KEPT)

    # Parse the JSON text with the event's StructType. A missing or wrong-typed value becomes null
    # (the rules then report it), and text that is not JSON gives a null payload.
    payload_struct = F.from_json(F.col("payload_json"), event_schema.schema)
    checked_df = checked_df.withColumn("payload", payload_struct)

    # One column per payload field; nested objects are flattened:
    #   payload.event_id   -> event_id
    #   payload.score.home -> home_score
    for column in flattened_columns(event_schema):
        checked_df = checked_df.withColumn(column.name, F.col(column.payload_path))

    # Every failed rule, as reason codes. An empty list means the record is valid.
    reasons_sql = quarantine_reasons_sql(event_type)
    checked_df = checked_df.withColumn("quarantine_reasons", F.expr(reasons_sql))

    # The parsed struct is no longer needed: its fields are now separate columns.
    checked_df = checked_df.drop("payload")

    # Example: check_events("sports.liveodds.v1", "liveodds") returns one row per Bronze record of that topic:
    #   kafka_offset | event_id  | fixture_id   | decimal_price | ... | quarantine_reasons
    #   341          | 2b9e...44 | fixture-0001 | 2.1000        | ... | []                    <- valid
    #   342          | 2b9e...44 | fixture-0001 | 2.1000        | ... | []                    <- duplicate (still here)
    #   355          | 91aa...07 | fixture-0002 | 0.0000        | ... | ['invalid_price']
    #   360          | null      | null         | null          | ... | ['invalid_json']
    return checked_df


@dp.temporary_view(
    name="livegame_checked",
    comment="Live-game records from Bronze, checked against the contract.",
)
def livegame_checked() -> DataFrame:
    return check_events(LIVEGAME_TOPIC, "livegame")


@dp.temporary_view(
    name="liveodds_checked",
    comment="Live-odds records from Bronze, checked against the contract.",
)
def liveodds_checked() -> DataFrame:
    return check_events(LIVEODDS_TOPIC, "liveodds")


# ---------------------------------------------------------------------------
# Step 2: valid records -> Silver event tables
# ---------------------------------------------------------------------------
def valid_events(checked_view: str, event_type: str) -> DataFrame:
    """Valid rows only, deduplicated on event_id (DD-06), with the columns of the Silver spec."""
    event_schema = get_event_schema(event_type)

    # Valid = no failed rule.
    checked_df = spark.readStream.table(checked_view)
    valid_df = checked_df.filter(F.size(F.col("quarantine_reasons")) == 0)

    # Duplicates are removed on Kafka time, not event time: an event-time watermark would silently
    # drop late events, which must be kept (DD-06).
    valid_df = valid_df.withWatermark("kafka_timestamp", DEDUP_WATERMARK)
    valid_df = valid_df.dropDuplicatesWithinWatermark([event_schema.primary_key])

    # Payload columns, without event_type: the table itself says which type it holds.
    output_columns = []

    for column in flattened_columns(event_schema):
        if column.name != "event_type":
            output_columns.append(F.col(column.name))

    # Lineage: where the record came from in Kafka, and when it was processed.
    output_columns.append(F.col("kafka_topic").alias("source_topic"))
    output_columns.append(F.col("kafka_partition").alias("source_partition"))
    output_columns.append(F.col("kafka_offset").alias("source_offset"))
    output_columns.append(F.col("kafka_timestamp"))
    output_columns.append(F.col("ingested_at"))
    output_columns.append(F.current_timestamp().alias("processed_at"))
    # Added in DD-17, so it is the last column: topic, partition and offset are unique only within one cluster.
    output_columns.append(F.col("kafka_cluster").alias("source_cluster"))

    silver_df = valid_df.select(output_columns)

    # Example: valid_events("liveodds_checked", "liveodds") returns the valid rows, each event_id once:
    #   event_id  | fixture_id   | decimal_price | is_active | ... | source_offset | processed_at
    #   2b9e...44 | fixture-0001 | 2.1000        | true      | ... | 341           | 2026-12-25 10:30:12
    # (offset 342, the duplicate of 341, is gone; offsets 355 and 360 went to quarantine)
    return silver_df


@dp.table(
    name=SILVER_SCHEMA + ".livegame_events",
    comment="Valid, deduplicated live-game events (DD-04, DD-06).",
    cluster_by=["fixture_id"],
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_fail(VALID_EVENT_INVARIANTS)
def livegame_events() -> DataFrame:
    return valid_events("livegame_checked", "livegame")


@dp.table(
    name=SILVER_SCHEMA + ".liveodds_events",
    comment="Valid, deduplicated live-odds events (DD-04, DD-06).",
    cluster_by=["fixture_id"],
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_fail(VALID_EVENT_INVARIANTS)
def liveodds_events() -> DataFrame:
    return valid_events("liveodds_checked", "liveodds")


# ---------------------------------------------------------------------------
# Step 3: invalid records -> one quarantine table, fed by one flow per topic
# ---------------------------------------------------------------------------
def quarantined_events(checked_view: str) -> DataFrame:
    """Invalid rows only, with every reason code. Not deduplicated: each bad record is kept (DD-04)."""
    # Invalid = at least one failed rule.
    checked_df = spark.readStream.table(checked_view)
    quarantine_df = checked_df.filter(F.size(F.col("quarantine_reasons")) > 0)

    # First failed rule (reason codes are listed in DD-05 order).
    primary_reason = F.element_at(F.col("quarantine_reasons"), 1)
    quarantine_df = quarantine_df.withColumn("primary_reason", primary_reason)

    # Fixture the record belongs to: the payload value, or the Kafka key when the payload has none (DD-11).
    attributed_fixture_id = F.expr("coalesce(nullif(trim(fixture_id), ''), event_key)")
    quarantine_df = quarantine_df.withColumn("attributed_fixture_id", attributed_fixture_id)

    quarantine_df = quarantine_df.withColumn("quarantined_at", F.current_timestamp())
    quarantine_df = quarantine_df.select(QUARANTINE_COLUMNS)

    # Example: quarantined_events("liveodds_checked") returns only the invalid rows:
    #   kafka_offset | attributed_fixture_id | quarantine_reasons | primary_reason | synthetic_fault
    #   355          | fixture-0002          | ['invalid_price']  | invalid_price  | non_positive_price
    #   360          | fixture-0003          | ['invalid_json']   | invalid_json   | invalid_json
    # (for offset 360 the payload is broken, so attributed_fixture_id comes from the Kafka key)
    return quarantine_df


QUARANTINE_TABLE = SILVER_SCHEMA + ".sports_events_quarantine"

# One quarantine table for both topics; the two append flows below write into it.
dp.create_streaming_table(
    name=QUARANTINE_TABLE,
    comment="Every invalid record from both topics, with its quarantine reason codes (DD-04, DD-05).",
    cluster_by=["ingest_date"],
    table_properties={"quality": "silver"},
    expect_all_or_fail={"has_reason": "size(quarantine_reasons) > 0"},
)


@dp.append_flow(target=QUARANTINE_TABLE, name="livegame_quarantine")
def livegame_quarantine() -> DataFrame:
    return quarantined_events("livegame_checked")


@dp.append_flow(target=QUARANTINE_TABLE, name="liveodds_quarantine")
def liveodds_quarantine() -> DataFrame:
    return quarantined_events("liveodds_checked")
