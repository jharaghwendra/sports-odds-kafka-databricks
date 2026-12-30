"""Bronze transformations (src/lakehouse/bronze.py).

The Kafka-options and DDL tests need no Spark. The DataFrame tests use the local Spark session from
conftest.py and are skipped where Java is not installed (they run in CI). The streaming run itself is
tested on Databricks.
"""

from datetime import datetime, timezone

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from lakehouse.bronze import bronze_table_ddl, build_kafka_options, to_bronze_rows

SECRETS = {"bootstrap": "broker:12345", "username": "user", "password": "secret", "ca_pem": "PEM TEXT"}

# The columns of the Spark Kafka source, as to_bronze_rows() receives them.
KAFKA_SCHEMA = StructType(
    [
        StructField("key", BinaryType()),
        StructField("value", BinaryType()),
        StructField("topic", StringType()),
        StructField("partition", IntegerType()),
        StructField("offset", LongType()),
        StructField("timestamp", TimestampType()),
        StructField(
            "headers",
            ArrayType(StructType([StructField("key", StringType()), StructField("value", BinaryType())])),
        ),
    ]
)

SENT_AT = datetime(2026, 12, 30, 12, 0, 5, tzinfo=timezone.utc)

MATCH_LIST_JSON = (
    '{"event_id": "e-1", "event_type": "livegame", "message_type": "match_list", "schema_version": "2.0", '
    '"provider_event_time": "2026-12-30T11:59:59.000Z", "producer_sequence": 1}'
)
ODDS_JSON = (
    '{"event_id": "e-2", "event_type": "liveodds", "schema_version": "2.0", "fixture_id": "fx-1", '
    '"provider_event_time": "2026-12-30T12:00:05.000Z", "producer_sequence": 7}'
)


def kafka_row(offset: int, value_text, headers=None) -> tuple:
    """One record as the Spark Kafka source delivers it (key and value as bytes)."""
    value = None
    if value_text is not None:
        value = bytearray(value_text.encode("utf-8"))
    if headers is None:
        headers = []

    # Example: kafka_row(3, "{}") -> (b"fx-1", b"{}", "connectivity.test", 0, 3, SENT_AT, [])
    return (bytearray(b"fx-1"), value, "connectivity.test", 0, offset, SENT_AT, headers)


def bronze_rows_by_offset(spark, rows: list) -> dict:
    """Run to_bronze_rows() on these Kafka records and return the result rows by offset."""
    raw_df = spark.createDataFrame(rows, KAFKA_SCHEMA)
    result = {}
    for row in to_bronze_rows(raw_df, "aiven").collect():
        result[row["kafka_offset"]] = row

    # Example: bronze_rows_by_offset(spark, [kafka_row(0, ODDS_JSON)]) -> {0: Row(kafka_topic="connectivity.test", ...)}
    return result


def ddl_columns(ddl: str) -> list:
    """(name, type) of every column in a CREATE TABLE statement, types written as Spark shows them."""
    columns = []
    inside_columns = False
    for line in ddl.splitlines():
        text = line.strip()
        if text.endswith("("):
            inside_columns = True
        elif text == ")":
            inside_columns = False
        elif inside_columns:
            name = text.split()[0]
            column_type = text[len(name) :].strip().rstrip(",").lower().replace(" ", "")
            columns.append((name, column_type))

    # Example: ddl_columns(bronze_table_ddl("t")) -> [("kafka_topic", "string"), ("kafka_partition", "int"), ...]
    return columns


# ---------------------------------------------------------------------------
# Without Spark
# ---------------------------------------------------------------------------
def test_kafka_options_for_scram_on_databricks():
    options = build_kafka_options(SECRETS, "SCRAM-SHA-512", "kafkashaded.", "connectivity.test", "earliest", 500)
    assert options == {
        "kafka.bootstrap.servers": "broker:12345",
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required "
            'username="user" password="secret";'
        ),
        "kafka.ssl.truststore.type": "PEM",
        "kafka.ssl.truststore.certificates": "PEM TEXT",
        "subscribe": "connectivity.test",
        "startingOffsets": "earliest",
        "maxOffsetsPerTrigger": "500",
        "includeHeaders": "true",
        "failOnDataLoss": "true",
    }


def test_kafka_options_for_plain_on_apache_spark():
    options = build_kafka_options(SECRETS, "PLAIN", "", "a,b", "latest", 10)
    assert options["kafka.sasl.jaas.config"].startswith("org.apache.kafka.common.security.plain.PlainLoginModule ")


def test_bronze_ddl_has_the_eighteen_columns_of_the_spec():
    columns = ddl_columns(bronze_table_ddl("cat.bronze.sports_events"))
    assert columns == [
        ("kafka_topic", "string"),
        ("kafka_partition", "int"),
        ("kafka_offset", "bigint"),
        ("kafka_timestamp", "timestamp"),
        ("event_key", "string"),
        ("kafka_headers", "map<string,string>"),
        ("synthetic_fault", "string"),
        ("payload_json", "string"),
        ("parse_status", "string"),
        ("event_type", "string"),
        ("event_id", "string"),
        ("fixture_id", "string"),
        ("schema_version", "string"),
        ("provider_event_time", "timestamp"),
        ("producer_sequence", "bigint"),
        ("ingested_at", "timestamp"),
        ("ingest_date", "date"),
        ("kafka_cluster", "string"),
    ]


# ---------------------------------------------------------------------------
# With a local Spark session
# ---------------------------------------------------------------------------
def test_bronze_rows_match_the_table_columns_and_types(spark):
    raw_df = spark.createDataFrame([kafka_row(0, ODDS_JSON)], KAFKA_SCHEMA)
    bronze_df = to_bronze_rows(raw_df, "aiven")
    assert bronze_df.dtypes == ddl_columns(bronze_table_ddl("t"))


def test_valid_records_are_parsed_and_their_fields_extracted(spark):
    rows = bronze_rows_by_offset(spark, [kafka_row(0, MATCH_LIST_JSON), kafka_row(1, ODDS_JSON)])
    match_list = rows[0]
    odds = rows[1]

    assert match_list["kafka_topic"] == "connectivity.test"
    assert match_list["kafka_partition"] == 0
    assert match_list["event_key"] == "fx-1"
    assert match_list["kafka_headers"] == {}
    assert match_list["synthetic_fault"] is None
    assert match_list["payload_json"] == MATCH_LIST_JSON
    assert match_list["parse_status"] == "parsed"
    assert match_list["event_type"] == "livegame"
    assert match_list["event_id"] == "e-1"
    assert match_list["fixture_id"] is None
    assert match_list["schema_version"] == "2.0"
    assert match_list["provider_event_time"] == datetime(2026, 12, 30, 11, 59, 59)
    assert match_list["producer_sequence"] == 1
    assert match_list["ingested_at"] is not None
    assert match_list["ingest_date"] is not None
    assert match_list["kafka_cluster"] == "aiven"
    assert odds["fixture_id"] == "fx-1"
    assert odds["producer_sequence"] == 7


def test_text_that_is_not_a_json_object_is_kept_as_invalid_json(spark):
    truncated = ODDS_JSON[: len(ODDS_JSON) // 2]
    rows = bronze_rows_by_offset(spark, [kafka_row(0, truncated), kafka_row(1, "123"), kafka_row(2, None)])
    for offset in [0, 1, 2]:
        assert rows[offset]["parse_status"] == "invalid_json"
        assert rows[offset]["event_id"] is None
        assert rows[offset]["producer_sequence"] is None
    assert rows[0]["payload_json"] == truncated


def test_parsed_means_readable_json_not_a_valid_event(spark):
    wrong_types = '{"event_id": "e-3", "producer_sequence": "seven", "provider_event_time": "yesterday"}'
    rows = bronze_rows_by_offset(spark, [kafka_row(0, wrong_types), kafka_row(1, "{}")])
    assert rows[0]["parse_status"] == "parsed"
    assert rows[0]["event_id"] == "e-3"
    assert rows[0]["producer_sequence"] is None
    assert rows[0]["provider_event_time"] is None
    assert rows[1]["parse_status"] == "parsed"
    assert rows[1]["event_id"] is None


def test_fault_header_is_decoded(spark):
    headers = [("synthetic-fault", bytearray(b"duplicate,late"))]
    rows = bronze_rows_by_offset(spark, [kafka_row(0, ODDS_JSON, headers)])
    assert rows[0]["kafka_headers"] == {"synthetic-fault": "duplicate,late"}
    assert rows[0]["synthetic_fault"] == "duplicate,late"
