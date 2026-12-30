"""Bronze transformations: an immutable copy of every Kafka record (DD-02, DD-03).

Plain PySpark, no Databricks API (DD-24), so the same code runs on any Spark 3.5+ with Delta Lake and is
tested with a local Spark session. How the job runs it is described in src/jobs/bronze_ingest.py.

Specification: schemas/bronze-silver-gold.md -> bronze.sports_events

What "parsed" means here
------------------------
parse_status = 'parsed' only says the Kafka value is a readable JSON object. It does NOT mean the event is
valid: fields may be missing or wrong. The contract rules are checked in Silver, which quarantines bad events.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Kafka header the producer adds to records it changed on purpose (test data only).
FAULT_HEADER = "synthetic-fault"


def bronze_table_ddl(table_name: str) -> str:
    """CREATE TABLE statement for Bronze. The column order must match to_bronze_rows() (a test checks it)."""
    ddl = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            kafka_topic         STRING,
            kafka_partition     INT,
            kafka_offset        BIGINT,
            kafka_timestamp     TIMESTAMP,
            event_key           STRING,
            kafka_headers       MAP<STRING, STRING>,
            synthetic_fault     STRING,
            payload_json        STRING,
            parse_status        STRING,
            event_type          STRING,
            event_id            STRING,
            fixture_id          STRING,
            schema_version      STRING,
            provider_event_time TIMESTAMP,
            producer_sequence   BIGINT,
            ingested_at         TIMESTAMP,
            ingest_date         DATE,
            kafka_cluster       STRING
        )
        USING DELTA
        CLUSTER BY (ingest_date, kafka_topic)
        COMMENT 'Immutable copy of every Kafka record from the live-game and live-odds topics (DD-02).'
        TBLPROPERTIES ('quality' = 'bronze')
    """

    # Example: bronze_table_ddl("sports_odds_dev.bronze.sports_events")
    #   -> "CREATE TABLE IF NOT EXISTS sports_odds_dev.bronze.sports_events (kafka_topic STRING, ...) USING DELTA ..."
    return ddl


def build_kafka_options(
    kafka_secrets: dict[str, str],
    sasl_mechanism: str,
    kafka_class_prefix: str,
    topics: str,
    starting_offsets: str,
    max_offsets_per_trigger: int,
) -> dict[str, str]:
    """Settings for the Spark Kafka source. kafka_secrets holds bootstrap, username, password and ca_pem."""
    # The login class that matches the SASL mechanism. Databricks ships a renamed copy of the Kafka client,
    # so there kafka_class_prefix is "kafkashaded."; on Apache Spark it is "".
    if sasl_mechanism.startswith("SCRAM"):
        sasl_login_module = kafka_class_prefix + "org.apache.kafka.common.security.scram.ScramLoginModule"
    else:
        sasl_login_module = kafka_class_prefix + "org.apache.kafka.common.security.plain.PlainLoginModule"

    sasl_credentials = f'username="{kafka_secrets["username"]}" password="{kafka_secrets["password"]}"'
    sasl_jaas_config = f"{sasl_login_module} required {sasl_credentials};"

    kafka_source_options = {
        "kafka.bootstrap.servers": kafka_secrets["bootstrap"],
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": sasl_mechanism,
        "kafka.sasl.jaas.config": sasl_jaas_config,
        # Trust the cluster's CA given as text, so no certificate file is needed on serverless compute.
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": kafka_secrets["ca_pem"],
        "subscribe": topics,
        # Only for a brand-new checkpoint; after the first run the checkpoint decides where to start.
        "startingOffsets": starting_offsets,
        "maxOffsetsPerTrigger": str(max_offsets_per_trigger),
        # Keep the Kafka headers (they carry the synthetic-fault label of test records).
        "includeHeaders": "true",
        # If Kafka deleted records before we read them (retention), stop with an error instead of skipping them.
        "failOnDataLoss": "true",
    }

    # Example: build_kafka_options(kafka_secrets, "SCRAM-SHA-256", "kafkashaded.", "connectivity.test",
    #                             "earliest", 10000)
    #   -> {"kafka.bootstrap.servers": "<host>:<port>", "kafka.sasl.mechanism": "SCRAM-SHA-256",
    #       "subscribe": "connectivity.test", "maxOffsetsPerTrigger": "10000", ...}  (11 options)
    return kafka_source_options


def to_bronze_rows(raw_kafka_df: DataFrame, kafka_cluster: str) -> DataFrame:
    """Turn raw Kafka records into Bronze rows: Kafka metadata, the raw text, and a few fields from the JSON.

    Input columns (Spark Kafka source): key, value (bytes), topic, partition, offset, timestamp, headers.
    Nothing is filtered out: a broken record is kept with parse_status = 'invalid_json' and null fields.
    """
    payload_text = F.col("value").cast("string")

    # headers arrives as a list of (key, bytes) pairs; as a map of text it can be read by name.
    headers_text_map = F.map_from_entries(F.col("headers")).cast("map<string,string>")

    # json_object_keys gives null for anything that is not a JSON object (broken text, a bare number, no value).
    is_valid_json_object = F.json_object_keys(payload_text).isNotNull()

    # get_json_object reads one field as text, and gives null if the field is missing or the JSON is broken.
    # try_to_timestamp and try_cast give null for a value of the wrong type ("yesterday", "seven") instead of
    # failing the stream, also with ANSI mode switched on.
    provider_event_time = F.try_to_timestamp(F.get_json_object(payload_text, "$.provider_event_time"))
    producer_sequence = F.expr("try_cast(get_json_object(CAST(value AS STRING), '$.producer_sequence') AS BIGINT)")

    bronze_rows_df = raw_kafka_df.select(
        # Where the record came from in Kafka.
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("event_key"),
        headers_text_map.alias("kafka_headers"),
        headers_text_map.getItem(FAULT_HEADER).alias("synthetic_fault"),
        # The record exactly as received.
        payload_text.alias("payload_json"),
        F.when(is_valid_json_object, "parsed").otherwise("invalid_json").alias("parse_status"),
        # A few envelope fields, best-effort.
        F.get_json_object(payload_text, "$.event_type").alias("event_type"),
        F.get_json_object(payload_text, "$.event_id").alias("event_id"),
        F.get_json_object(payload_text, "$.fixture_id").alias("fixture_id"),
        F.get_json_object(payload_text, "$.schema_version").alias("schema_version"),
        provider_event_time.alias("provider_event_time"),
        producer_sequence.alias("producer_sequence"),
        # When Databricks read it, and from which cluster (offsets are unique only within one cluster, DD-17).
        F.current_timestamp().alias("ingested_at"),
        F.current_date().alias("ingest_date"),
        F.lit(kafka_cluster).alias("kafka_cluster"),
    )

    # Example: to_bronze_rows(raw_kafka_df, "aiven") -> one row per Kafka record, for example:
    #   kafka_topic         STRING     connectivity.test
    #   kafka_partition     INT        0
    #   kafka_offset        BIGINT     341
    #   kafka_timestamp     TIMESTAMP  2026-12-30 12:00:05.118
    #   event_key           STRING     fx-20261230T120000-0001
    #   kafka_headers       MAP        {synthetic-fault -> duplicate}     ({} for a normal record)
    #   synthetic_fault     STRING     duplicate                         (null for a normal record)
    #   payload_json        STRING     {"event_id": "2b9e...", "event_type": "liveodds", ...}
    #   parse_status        STRING     parsed                            (invalid_json for broken text)
    #   event_type          STRING     liveodds
    #   event_id            STRING     2b9e...44
    #   fixture_id          STRING     fx-20261230T120000-0001
    #   schema_version      STRING     2.0
    #   provider_event_time TIMESTAMP  2026-12-30 12:00:05
    #   producer_sequence   BIGINT     7
    #   ingested_at         TIMESTAMP  2026-12-30 12:10:00.513
    #   ingest_date         DATE       2026-12-30
    #   kafka_cluster       STRING     aiven
    return bronze_rows_df
