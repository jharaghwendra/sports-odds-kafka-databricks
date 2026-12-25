"""Bronze layer: an immutable copy of every Kafka record from both topics.

Specification: schemas/bronze-silver-gold.md -> bronze.sports_events
Decisions:     DD-02 (immutable Bronze), DD-03 (only JSON parsing here), DD-14 (liquid clustering)

What this table does
--------------------
* Reads both Kafka topics with the Spark Kafka source (credentials from the Databricks secret scope).
* Keeps the raw value, key, headers and Kafka position of EVERY record - including malformed ones.
* Marks each record as 'parsed' or 'invalid_json', and extracts a few fields best-effort (null if missing).
  All contract and business rules are applied later, in Silver.
* Is protected from full refresh: Kafka keeps data for 7 days only, so Bronze must never be truncated.

Steps
-----
1. read_kafka_stream()     -> raw Kafka records
2. add_kafka_columns()     -> Kafka metadata, key, headers and value as text
3. add_parsed_columns()    -> parse_status and a few extracted fields
4. sports_events()         -> the Bronze table, built from the three steps above
"""

from databricks.sdk.runtime import dbutils
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

# ---------------------------------------------------------------------------
# Settings. They come from the 'configuration' block in resources/sports_odds.pipeline.yml.
# ---------------------------------------------------------------------------
SECRET_SCOPE = spark.conf.get("sports.kafka.secret_scope")
KAFKA_TOPICS = spark.conf.get("sports.kafka.topics")
STARTING_OFFSETS = spark.conf.get("sports.kafka.starting_offsets")
MAX_OFFSETS_PER_TRIGGER = spark.conf.get("sports.kafka.max_offsets_per_trigger")
BRONZE_SCHEMA = spark.conf.get("sports.schema.bronze")

# Kafka header the producer adds to records it broke on purpose (test data only).
FAULT_HEADER = "synthetic-fault"

# Final column order of the Bronze table.
BRONZE_COLUMNS = [
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
    "event_key",
    "kafka_headers",
    "synthetic_fault",
    "payload_json",
    "parse_status",
    "event_type",
    "event_id",
    "fixture_id",
    "schema_version",
    "provider_event_time",
    "producer_sequence",
    "ingested_at",
    "ingest_date",
]


# ---------------------------------------------------------------------------
# Step 1: read Kafka
# ---------------------------------------------------------------------------
def build_kafka_options() -> dict:
    """Connection settings for Confluent Cloud. Credentials are read from the secret scope, never from code."""
    bootstrap_servers = dbutils.secrets.get(SECRET_SCOPE, "bootstrap")
    api_key = dbutils.secrets.get(SECRET_SCOPE, "api_key")
    api_secret = dbutils.secrets.get(SECRET_SCOPE, "api_secret")

    # Login line for Confluent Cloud. Databricks ships a renamed ("shaded") copy of the
    # Kafka client, which is why the class name starts with 'kafkashaded.'.
    login_module = "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"
    jaas_config = login_module + ' required username="' + api_key + '" password="' + api_secret + '";'

    kafka_options = {}
    kafka_options["kafka.bootstrap.servers"] = bootstrap_servers
    kafka_options["kafka.security.protocol"] = "SASL_SSL"
    kafka_options["kafka.sasl.mechanism"] = "PLAIN"
    kafka_options["kafka.sasl.jaas.config"] = jaas_config
    kafka_options["subscribe"] = KAFKA_TOPICS
    kafka_options["startingOffsets"] = STARTING_OFFSETS
    kafka_options["maxOffsetsPerTrigger"] = MAX_OFFSETS_PER_TRIGGER
    kafka_options["includeHeaders"] = "true"
    # If Kafka deleted data before we read it (retention), stop with an error instead of skipping it.
    kafka_options["failOnDataLoss"] = "true"
    return kafka_options


def read_kafka_stream() -> DataFrame:
    """Open the Kafka stream.

    Columns Spark gives us: key, value, topic, partition, offset, timestamp, timestampType, headers.
    key and value are binary (bytes); headers is a list of (key, binary value) pairs.
    """
    kafka_options = build_kafka_options()

    # ** unpacks the dictionary into named options, same as calling .option(name, value) for each entry.
    raw_kafka_df = spark.readStream.format("kafka").options(**kafka_options).load()

    return raw_kafka_df


# ---------------------------------------------------------------------------
# Step 2: keep the Kafka metadata and turn bytes into text
# ---------------------------------------------------------------------------
def add_kafka_columns(raw_kafka_df: DataFrame) -> DataFrame:
    """Rename the Kafka columns and decode key, value and headers to text."""
    # headers arrives as a list of pairs, for example:
    #     [ {key: "synthetic-fault", value: <bytes "duplicate">} ]
    # map_from_entries turns that list into a map (like a Python dict):
    #     { "synthetic-fault": <bytes "duplicate"> }
    # and the cast turns the byte values into text:
    #     { "synthetic-fault": "duplicate" }
    headers_map = F.map_from_entries(F.col("headers"))
    headers_as_text = headers_map.cast("map<string,string>")

    kafka_records_df = raw_kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("event_key"),
        headers_as_text.alias("kafka_headers"),
        F.col("value").cast("string").alias("payload_json"),
    )
    return kafka_records_df


# ---------------------------------------------------------------------------
# Step 3: try to parse the JSON and pull out a few fields
# ---------------------------------------------------------------------------
def add_parsed_columns(kafka_records_df: DataFrame) -> DataFrame:
    """Mark each record 'parsed' or 'invalid_json' and extract a few fields best-effort (DD-03).

    try_parse_json returns null (instead of failing) when the text is not valid JSON,
    so a broken record never stops the stream: it is simply kept with parse_status = 'invalid_json'.
    try_variant_get returns null when a field is missing or has the wrong type.
    """
    # Test-only fault label from the Kafka header (null for normal records).
    parsed_df = kafka_records_df.withColumn("synthetic_fault", F.col("kafka_headers").getItem(FAULT_HEADER))

    # Parse the JSON text once into a VARIANT column. It is dropped again at the end.
    parsed_df = parsed_df.withColumn("payload_variant", F.expr("try_parse_json(payload_json)"))

    # 'parsed' only if the text is valid JSON AND is a JSON object ({...}), not e.g. a bare number.
    json_was_parsed = F.col("payload_variant").isNotNull()
    json_is_object = F.expr("schema_of_variant(payload_variant) LIKE 'OBJECT%'")
    parse_status = F.when(json_was_parsed & json_is_object, "parsed").otherwise("invalid_json")
    parsed_df = parsed_df.withColumn("parse_status", parse_status)

    # Best-effort fields. Each one is null if it is missing or has the wrong type.
    parsed_df = parsed_df.withColumn("event_type", F.expr("try_variant_get(payload_variant, '$.event_type', 'string')"))
    parsed_df = parsed_df.withColumn("event_id", F.expr("try_variant_get(payload_variant, '$.event_id', 'string')"))
    parsed_df = parsed_df.withColumn("fixture_id", F.expr("try_variant_get(payload_variant, '$.fixture_id', 'string')"))
    parsed_df = parsed_df.withColumn(
        "schema_version", F.expr("try_variant_get(payload_variant, '$.schema_version', 'string')")
    )
    parsed_df = parsed_df.withColumn(
        "producer_sequence", F.expr("try_variant_get(payload_variant, '$.producer_sequence', 'bigint')")
    )

    # provider_event_time is sent as text like "2026-12-24T15:05:00.000Z"; turn it into a timestamp.
    # First take the text, then convert it (try_to_timestamp gives null for text that is not a valid time).
    parsed_df = parsed_df.withColumn(
        "provider_event_time_text", F.expr("try_variant_get(payload_variant, '$.provider_event_time', 'string')")
    )
    parsed_df = parsed_df.withColumn("provider_event_time", F.expr("try_to_timestamp(provider_event_time_text)"))

    # When Databricks read the record.
    parsed_df = parsed_df.withColumn("ingested_at", F.current_timestamp())
    parsed_df = parsed_df.withColumn("ingest_date", F.to_date(F.col("ingested_at")))

    # Helper columns are not part of the table.
    parsed_df = parsed_df.drop("payload_variant", "provider_event_time_text")
    return parsed_df


# ---------------------------------------------------------------------------
# Step 4: the Bronze table
# ---------------------------------------------------------------------------
@dp.table(
    name=BRONZE_SCHEMA + ".sports_events",
    comment="Immutable copy of every Kafka record from the live-game and live-odds topics (DD-02).",
    cluster_by=["ingest_date", "kafka_topic"],
    table_properties={
        "quality": "bronze",
        # Never truncate Bronze on a pipeline full refresh: Kafka only keeps 7 days of data.
        "pipelines.reset.allowed": "false",
    },
)
# Warn-only data-quality checks: rows are always kept (DD-02); pass/fail counts go to the pipeline event log.
# Contract rules and quarantine stay in Silver (DD-03, DD-04).
@dp.expect("valid_json", "parse_status = 'parsed'")
@dp.expect("has_event_key", "event_key IS NOT NULL")
@dp.expect("has_event_id", "event_id IS NOT NULL")
@dp.expect("known_event_type", "event_type IN ('livegame', 'liveodds')")
def sports_events() -> DataFrame:
    raw_kafka_df = read_kafka_stream()
    kafka_records_df = add_kafka_columns(raw_kafka_df)
    parsed_df = add_parsed_columns(kafka_records_df)
    bronze_df = parsed_df.select(BRONZE_COLUMNS)
    return bronze_df
