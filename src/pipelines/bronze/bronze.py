"""Bronze layer: an immutable copy of every Kafka record from both topics.

Specification: schemas/bronze-silver-gold.md -> bronze.sports_events
Decisions:     DD-02 (immutable Bronze), DD-03 (only JSON parsing here), DD-14 (liquid clustering),
               DD-17 (Kafka provider: Aiven)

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
4. kafka_aiven()           -> the append flow that writes steps 1-3 into the Bronze table
"""

from databricks.sdk.runtime import dbutils
from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

# ---------------------------------------------------------------------------
# Settings. They come from the 'configuration' block in resources/sports_odds_bronze.pipeline.yml.
# ---------------------------------------------------------------------------
SECRET_SCOPE = spark.conf.get("sports.kafka.secret_scope")  # e.g. "sports-kafka"
KAFKA_CLUSTER = spark.conf.get("sports.kafka.cluster")  # e.g. "aiven"
SASL_MECHANISM = spark.conf.get("sports.kafka.sasl_mechanism")  # e.g. "SCRAM-SHA-256"
KAFKA_TOPICS = spark.conf.get("sports.kafka.topics")  # e.g. "sports.livegame.v1,sports.liveodds.v1"
STARTING_OFFSETS = spark.conf.get("sports.kafka.starting_offsets")  # e.g. "earliest"
MAX_OFFSETS_PER_TRIGGER = spark.conf.get("sports.kafka.max_offsets_per_trigger")  # e.g. "10000"
BRONZE_SCHEMA = spark.conf.get("sports.schema.bronze")  # e.g. "bronze"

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
    # Added in DD-17, so it is the last column. Null for the records read from Confluent Cloud in Phase 3.
    "kafka_cluster",
]

# Login classes of the Kafka client. Databricks ships a renamed ("shaded") copy of the client,
# which is why the class names start with 'kafkashaded.'.
SCRAM_LOGIN_MODULE = "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule"
PLAIN_LOGIN_MODULE = "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"


# ---------------------------------------------------------------------------
# Step 1: read Kafka
# ---------------------------------------------------------------------------
def login_module_for(sasl_mechanism: str) -> str:
    """The login class that matches the SASL mechanism."""
    if sasl_mechanism.startswith("SCRAM"):
        # Example: login_module_for("SCRAM-SHA-256") returns "kafkashaded...scram.ScramLoginModule"
        return SCRAM_LOGIN_MODULE

    # Example: login_module_for("PLAIN") returns "kafkashaded...plain.PlainLoginModule"
    return PLAIN_LOGIN_MODULE


def build_kafka_options() -> dict:
    """Connection settings for the Kafka cluster. Credentials are read from the secret scope, never from code."""
    bootstrap_servers = dbutils.secrets.get(SECRET_SCOPE, "bootstrap")
    username = dbutils.secrets.get(SECRET_SCOPE, "username")
    password = dbutils.secrets.get(SECRET_SCOPE, "password")
    # The cluster's CA certificate (PEM text). Aiven signs its brokers with its own CA,
    # so the client must be told to trust it.
    ca_certificate = dbutils.secrets.get(SECRET_SCOPE, "ca_pem")

    login_module = login_module_for(SASL_MECHANISM)
    jaas_config = login_module + ' required username="' + username + '" password="' + password + '";'

    # All settings for the Spark Kafka source, as option name -> value.
    kafka_options = {}
    kafka_options["kafka.bootstrap.servers"] = bootstrap_servers
    kafka_options["kafka.security.protocol"] = "SASL_SSL"
    kafka_options["kafka.sasl.mechanism"] = SASL_MECHANISM
    kafka_options["kafka.sasl.jaas.config"] = jaas_config
    # Trust the CA given as text, so no certificate file is needed on serverless compute.
    kafka_options["kafka.ssl.truststore.type"] = "PEM"
    kafka_options["kafka.ssl.truststore.certificates"] = ca_certificate
    kafka_options["subscribe"] = KAFKA_TOPICS
    kafka_options["startingOffsets"] = STARTING_OFFSETS
    kafka_options["maxOffsetsPerTrigger"] = MAX_OFFSETS_PER_TRIGGER
    kafka_options["includeHeaders"] = "true"
    # If Kafka deleted data before we read it (retention), stop with an error instead of skipping it.
    kafka_options["failOnDataLoss"] = "true"

    # Example: build_kafka_options() returns (secret values shown as <...>; Databricks hides them in logs):
    #   {"kafka.bootstrap.servers": "<host>:<port>",
    #    "kafka.security.protocol": "SASL_SSL",
    #    "kafka.sasl.mechanism": "SCRAM-SHA-256",
    #    "kafka.sasl.jaas.config": 'kafkashaded...ScramLoginModule required username="<user>" password="<password>";',
    #    "kafka.ssl.truststore.type": "PEM",
    #    "kafka.ssl.truststore.certificates": "-----BEGIN CERTIFICATE-----<...>-----END CERTIFICATE-----",
    #    "subscribe": "sports.livegame.v1,sports.liveodds.v1",
    #    "startingOffsets": "earliest",
    #    "maxOffsetsPerTrigger": "10000",
    #    "includeHeaders": "true",
    #    "failOnDataLoss": "true"}
    return kafka_options


def read_kafka_stream() -> DataFrame:
    """Open the Kafka stream.

    Columns Spark gives us: key, value, topic, partition, offset, timestamp, timestampType, headers.
    key and value are binary (bytes); headers is a list of (key, binary value) pairs.
    """
    kafka_options = build_kafka_options()

    # ** unpacks the dictionary into named options, same as calling .option(name, value) for each entry.
    raw_kafka_df = spark.readStream.format("kafka").options(**kafka_options).load()

    # Example: read_kafka_stream() returns a streaming DataFrame with one row per Kafka record:
    #   topic              | partition | offset | timestamp               | key     | value   | headers
    #   sports.liveodds.v1 | 3         | 341    | 2026-12-24 10:15:02.118 | <bytes> | <bytes> | []
    #   sports.liveodds.v1 | 3         | 342    | 2026-12-24 10:15:02.119 | <bytes> | <bytes> | [{synthetic-fault, ...}]
    # (nothing is read yet: rows only flow when the pipeline runs the stream)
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

    # Example: add_kafka_columns(raw_kafka_df) returns the same records, renamed and decoded to text:
    #   kafka_topic        | kafka_offset | event_key    | kafka_headers                  | payload_json
    #   sports.liveodds.v1 | 341          | fixture-0001 | {}                             | {"event_id": "2b9e...", ...}
    #   sports.liveodds.v1 | 342          | fixture-0001 | {synthetic-fault -> duplicate} | {"event_id": "2b9e...", ...}
    #   (kafka_partition and kafka_timestamp are kept too)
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
    synthetic_fault = F.col("kafka_headers").getItem(FAULT_HEADER)
    parsed_df = kafka_records_df.withColumn("synthetic_fault", synthetic_fault)

    # Parse the JSON text once into a VARIANT column. It is dropped again at the end.
    payload_variant = F.expr("try_parse_json(payload_json)")
    parsed_df = parsed_df.withColumn("payload_variant", payload_variant)

    # 'parsed' only if the text is valid JSON AND is a JSON object ({...}), not e.g. a bare number.
    json_was_parsed = F.col("payload_variant").isNotNull()
    json_is_object = F.expr("schema_of_variant(payload_variant) LIKE 'OBJECT%'")
    parse_status = F.when(json_was_parsed & json_is_object, "parsed").otherwise("invalid_json")
    parsed_df = parsed_df.withColumn("parse_status", parse_status)

    # Best-effort fields. Each one is null if it is missing or has the wrong type.
    #   try_variant_get(payload_variant, '$.event_id', 'string')  ->  "2b9e...44"  (or null)
    event_type = F.expr("try_variant_get(payload_variant, '$.event_type', 'string')")
    parsed_df = parsed_df.withColumn("event_type", event_type)

    event_id = F.expr("try_variant_get(payload_variant, '$.event_id', 'string')")
    parsed_df = parsed_df.withColumn("event_id", event_id)

    fixture_id = F.expr("try_variant_get(payload_variant, '$.fixture_id', 'string')")
    parsed_df = parsed_df.withColumn("fixture_id", fixture_id)

    schema_version = F.expr("try_variant_get(payload_variant, '$.schema_version', 'string')")
    parsed_df = parsed_df.withColumn("schema_version", schema_version)

    producer_sequence = F.expr("try_variant_get(payload_variant, '$.producer_sequence', 'bigint')")
    parsed_df = parsed_df.withColumn("producer_sequence", producer_sequence)

    # provider_event_time is sent as text like "2026-12-24T15:05:00.000Z"; turn it into a timestamp.
    # First take the text, then convert it (try_to_timestamp gives null for text that is not a valid time).
    event_time_text = F.expr("try_variant_get(payload_variant, '$.provider_event_time', 'string')")
    parsed_df = parsed_df.withColumn("provider_event_time_text", event_time_text)

    event_time = F.expr("try_to_timestamp(provider_event_time_text)")
    parsed_df = parsed_df.withColumn("provider_event_time", event_time)

    # When Databricks read the record.
    parsed_df = parsed_df.withColumn("ingested_at", F.current_timestamp())
    parsed_df = parsed_df.withColumn("ingest_date", F.to_date(F.col("ingested_at")))

    # Which Kafka cluster the record came from. Topic, partition and offset are only unique within one
    # cluster: the Aiven topics have the same names as the old Confluent ones and start again at offset 0.
    parsed_df = parsed_df.withColumn("kafka_cluster", F.lit(KAFKA_CLUSTER))

    # Helper columns are not part of the table.
    parsed_df = parsed_df.drop("payload_variant", "provider_event_time_text")

    # Example: add_parsed_columns(kafka_records_df) adds the parse result and the extracted fields:
    #   kafka_offset | synthetic_fault | parse_status | event_type | event_id  | fixture_id   | producer_sequence
    #   341          | null            | parsed       | liveodds   | 2b9e...44 | fixture-0001 | 6
    #   342          | duplicate       | parsed       | liveodds   | 2b9e...44 | fixture-0001 | 6
    #   360          | invalid_json    | invalid_json | null       | null      | null         | null
    #   (plus schema_version, provider_event_time, ingested_at, ingest_date and kafka_cluster = "aiven")
    return parsed_df


# ---------------------------------------------------------------------------
# Step 4: the Bronze table and the flow that fills it
# ---------------------------------------------------------------------------
BRONZE_TABLE = BRONZE_SCHEMA + ".sports_events"

# The table is declared on its own, and each Kafka source writes into it with an append flow.
# Every flow has its own checkpoint (its position in Kafka). When the Kafka cluster changes, a flow with
# a new name starts reading the new cluster from the beginning, while the rows already in Bronze stay (DD-17).
dp.create_streaming_table(
    name=BRONZE_TABLE,
    comment="Immutable copy of every Kafka record from the live-game and live-odds topics (DD-02).",
    cluster_by=["ingest_date", "kafka_topic"],
    table_properties={
        "quality": "bronze",
        # Never truncate Bronze on a pipeline full refresh: Kafka only keeps 7 days of data.
        "pipelines.reset.allowed": "false",
    },
    # Warn-only data-quality checks: rows are always kept (DD-02); pass/fail counts go to the event log.
    # Contract rules and quarantine stay in Silver (DD-03, DD-04).
    expect_all={
        "valid_json": "parse_status = 'parsed'",
        "has_event_key": "event_key IS NOT NULL",
        "has_event_id": "event_id IS NOT NULL",
        "known_event_type": "event_type IN ('livegame', 'liveodds')",
    },
)


# Phase 3 read Confluent Cloud through the table's original flow; its records stay in Bronze with
# kafka_cluster = null. From DD-17 on, this flow reads the Aiven cluster.
@dp.append_flow(target=BRONZE_TABLE, name="kafka_aiven")
def kafka_aiven() -> DataFrame:
    raw_kafka_df = read_kafka_stream()
    kafka_records_df = add_kafka_columns(raw_kafka_df)
    parsed_df = add_parsed_columns(kafka_records_df)
    bronze_df = parsed_df.select(BRONZE_COLUMNS)

    # Example: kafka_aiven() returns every Kafka record with the 18 BRONZE_COLUMNS, nothing filtered out:
    #   offsets 341 (valid), 342 (duplicate) and 360 (broken JSON) are all appended to bronze.sports_events.
    #   Silver later decides: 341 -> silver.liveodds_events, 342 -> removed as duplicate, 360 -> quarantine.
    return bronze_df
