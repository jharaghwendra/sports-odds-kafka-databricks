"""The event StructTypes (src/lakehouse/event_schemas.py) must match the JSON Schemas field by field.

No Spark session is needed: StructType objects are plain Python.
"""

import json

import pytest

from lakehouse.event_schemas import (
    LIVEGAME_STATUSES,
    SUPPORTED_SCHEMA_VERSION,
    flattened_columns,
    get_event_schema,
)
from tests.helpers import SCHEMA_DIR

SCHEMA_FILES = {
    "livegame": "livegame-event.schema.json",
    "liveodds": "liveodds-event.schema.json",
}


def load_json_schema(event_type: str) -> dict:
    with open(SCHEMA_DIR / SCHEMA_FILES[event_type], encoding="utf-8") as schema_file:
        return json.load(schema_file)


def json_schema_leaves(json_schema: dict) -> dict:
    """Flatten a JSON Schema into {payload path: (property schema, required)}, e.g. 'payload.score.home'."""
    leaves = {}
    top_required = json_schema.get("required", [])
    for name, property_schema in json_schema["properties"].items():
        path = "payload." + name
        is_required = name in top_required
        if property_schema.get("type") == "object":
            nested_required = property_schema.get("required", [])
            for nested_name, nested_schema in property_schema["properties"].items():
                nested_is_required = is_required and nested_name in nested_required
                leaves[path + "." + nested_name] = (nested_schema, nested_is_required)
        else:
            leaves[path] = (property_schema, is_required)
    return leaves


def expected_spark_types(property_schema: dict) -> list:
    """Spark types (simpleString) that fit a JSON Schema property."""
    if "const" in property_schema or "enum" in property_schema:
        return ["string"]
    if property_schema.get("format") == "date-time":
        return ["timestamp"]
    json_type = property_schema["type"]
    if isinstance(json_type, list):
        json_type = json_type[0]
    if json_type == "string":
        return ["string"]
    if json_type == "integer":
        return ["int", "bigint"]
    if json_type == "number":
        return ["decimal(10,4)", "double"]
    if json_type == "boolean":
        return ["boolean"]
    raise AssertionError("no Spark type mapped for JSON type " + str(json_type))


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_every_json_field_is_in_the_struct_type(event_type):
    json_paths = sorted(json_schema_leaves(load_json_schema(event_type)).keys())
    struct_paths = []
    for column in flattened_columns(get_event_schema(event_type)):
        struct_paths.append(column.payload_path)

    assert sorted(struct_paths) == json_paths


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_required_fields_match_the_json_schema(event_type):
    leaves = json_schema_leaves(load_json_schema(event_type))
    for column in flattened_columns(get_event_schema(event_type)):
        is_required = leaves[column.payload_path][1]
        assert column.required == is_required, column.name


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_non_empty_fields_match_min_length(event_type):
    expected = []
    for path, (property_schema, _) in json_schema_leaves(load_json_schema(event_type)).items():
        if property_schema.get("minLength") == 1:
            expected.append(path.replace("payload.", ""))

    assert sorted(get_event_schema(event_type).non_empty_fields) == sorted(expected)


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_spark_types_fit_the_json_schema(event_type):
    leaves = json_schema_leaves(load_json_schema(event_type))
    for column in flattened_columns(get_event_schema(event_type)):
        property_schema = leaves[column.payload_path][0]
        assert column.sql_type in expected_spark_types(property_schema), column.name


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_silver_column_names_are_unique(event_type):
    seen = set()
    for column in flattened_columns(get_event_schema(event_type)):
        assert column.name not in seen, column.name
        seen.add(column.name)


def test_nested_score_is_flattened_into_two_columns():
    by_name = {}
    for column in flattened_columns(get_event_schema("livegame")):
        by_name[column.name] = column

    assert by_name["home_score"].payload_path == "payload.score.home"
    assert by_name["away_score"].payload_path == "payload.score.away"
    assert "score" not in by_name


def test_price_is_a_decimal_and_suspension_reason_is_optional():
    by_name = {}
    for column in flattened_columns(get_event_schema("liveodds")):
        by_name[column.name] = column

    assert by_name["decimal_price"].sql_type == "decimal(10,4)"
    assert by_name["suspension_reason"].required is False


def test_both_events_deduplicate_on_event_id():
    assert get_event_schema("livegame").primary_key == "event_id"
    assert get_event_schema("liveodds").primary_key == "event_id"


def test_supported_schema_version_matches_both_json_schemas():
    assert load_json_schema("livegame")["properties"]["schema_version"]["const"] == SUPPORTED_SCHEMA_VERSION
    assert load_json_schema("liveodds")["properties"]["schema_version"]["const"] == SUPPORTED_SCHEMA_VERSION


def test_livegame_statuses_match_the_json_schema_enum():
    assert list(LIVEGAME_STATUSES) == load_json_schema("livegame")["properties"]["status"]["enum"]


def test_unknown_event_type_is_rejected():
    with pytest.raises(ValueError):
        get_event_schema("settlement")
