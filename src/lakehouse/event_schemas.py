"""
lakehouse.event_schemas
=======================
Central registry of the Kafka event payload contracts used by Silver.

Each entry maps an event_type string to an EventSchema with:
  - schema           : PySpark StructType of the JSON payload (nullable=False means the field is required)
  - primary_key      : the field Silver deduplicates on
  - non_empty_fields : string fields that must also not be "" (JSON Schema minLength 1)

The JSON Schemas in schemas/*.schema.json are the source of truth. tests/unit/test_event_schemas.py checks
that the StructTypes below match them field by field (names, required fields, types).

Specification: schemas/bronze-silver-gold.md -> Silver. Decisions: DD-04, DD-09.
"""

from dataclasses import dataclass

from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SUPPORTED_SCHEMA_VERSION = "1.0"

LIVEGAME_STATUSES = ("scheduled", "live", "suspended", "finished")


@dataclass(frozen=True)
class EventSchema:
    event_type: str
    schema: StructType
    primary_key: str
    non_empty_fields: tuple


@dataclass(frozen=True)
class SilverColumn:
    """One Silver column read from the parsed payload, e.g. home_score from payload.score.home."""

    name: str
    payload_path: str
    sql_type: str
    required: bool


# Field order = column order of the Silver table in schemas/bronze-silver-gold.md.
_LIVEGAME_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("fixture_id", StringType(), False),
        StructField("schema_version", StringType(), False),
        StructField("sport", StringType(), False),
        StructField("competition", StringType(), False),
        StructField("home_team", StringType(), False),
        StructField("away_team", StringType(), False),
        StructField("status", StringType(), False),
        StructField("period", StringType(), False),
        StructField("clock_seconds", IntegerType(), False),
        StructField(
            "score",
            StructType(
                [
                    StructField("home", IntegerType(), False),
                    StructField("away", IntegerType(), False),
                ]
            ),
            False,
        ),
        StructField("provider_event_time", TimestampType(), False),
        StructField("producer_sequence", LongType(), False),
    ]
)

_LIVEODDS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("fixture_id", StringType(), False),
        StructField("schema_version", StringType(), False),
        StructField("market_id", StringType(), False),
        StructField("market_type", StringType(), False),
        StructField("selection_id", StringType(), False),
        StructField("selection_name", StringType(), False),
        StructField("decimal_price", DecimalType(10, 4), False),
        StructField("is_active", BooleanType(), False),
        StructField("suspension_reason", StringType(), True),
        StructField("provider_event_time", TimestampType(), False),
        StructField("producer_sequence", LongType(), False),
    ]
)

EVENT_SCHEMAS = {
    "livegame": EventSchema(
        event_type="livegame",
        schema=_LIVEGAME_SCHEMA,
        primary_key="event_id",
        non_empty_fields=("event_id", "fixture_id"),
    ),
    "liveodds": EventSchema(
        event_type="liveodds",
        schema=_LIVEODDS_SCHEMA,
        primary_key="event_id",
        non_empty_fields=("event_id", "fixture_id", "market_id", "selection_id"),
    ),
}


def get_event_schema(event_type: str) -> EventSchema:
    if event_type not in EVENT_SCHEMAS:
        raise ValueError(
            "No EventSchema registered for event_type="
            + repr(event_type)
            + ". Registered: "
            + str(sorted(EVENT_SCHEMAS))
        )
    # Example: get_event_schema("liveodds") returns
    #   EventSchema(event_type="liveodds", schema=_LIVEODDS_SCHEMA, primary_key="event_id",
    #               non_empty_fields=("event_id", "fixture_id", "market_id", "selection_id"))
    # and get_event_schema("settlement") raises ValueError: No EventSchema registered for ...
    return EVENT_SCHEMAS[event_type]


def flattened_columns(event_schema: EventSchema) -> list:
    """The Silver columns of one event type, with nested objects flattened.

    A top-level field keeps its name:      payload.clock_seconds -> clock_seconds
    A nested field becomes <child>_<parent>: payload.score.home    -> home_score
    A nested field is required only if both the object and the field inside it are required.
    """
    columns = []
    for field in event_schema.schema.fields:
        if isinstance(field.dataType, StructType):
            for nested_field in field.dataType.fields:
                column = SilverColumn(
                    name=nested_field.name + "_" + field.name,
                    payload_path="payload." + field.name + "." + nested_field.name,
                    sql_type=nested_field.dataType.simpleString(),
                    required=(not field.nullable) and (not nested_field.nullable),
                )
                columns.append(column)
        else:
            column = SilverColumn(
                name=field.name,
                payload_path="payload." + field.name,
                sql_type=field.dataType.simpleString(),
                required=not field.nullable,
            )
            columns.append(column)
    # Example: flattened_columns(get_event_schema("livegame")) returns 15 columns, in table order:
    #   [SilverColumn(name="event_id",      payload_path="payload.event_id",      sql_type="string", required=True),
    #    SilverColumn(name="event_type",    payload_path="payload.event_type",    sql_type="string", required=True),
    #    ...
    #    SilverColumn(name="clock_seconds", payload_path="payload.clock_seconds", sql_type="int",    required=True),
    #    SilverColumn(name="home_score",    payload_path="payload.score.home",    sql_type="int",    required=True),
    #    SilverColumn(name="away_score",    payload_path="payload.score.away",    sql_type="int",    required=True),
    #    SilverColumn(name="provider_event_time", payload_path="payload.provider_event_time",
    #                 sql_type="timestamp", required=True),
    #    SilverColumn(name="producer_sequence", payload_path="payload.producer_sequence",
    #                 sql_type="bigint", required=True)]
    # For "liveodds" the list includes, for example:
    #    SilverColumn(name="suspension_reason", payload_path="payload.suspension_reason",
    #                 sql_type="string", required=False)
    return columns
