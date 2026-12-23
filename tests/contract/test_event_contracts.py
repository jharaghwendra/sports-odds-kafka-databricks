"""Contract tests: generated events must match schemas/*.json, and every injected invalid record must not."""

from __future__ import annotations

import json
from datetime import datetime

import pytest
from jsonschema import Draft202012Validator

from producer.faults import COMMON_INVALID_FAULTS, LIVEGAME_INVALID_FAULTS, LIVEODDS_INVALID_FAULTS, make_invalid
from tests.helpers import SCHEMA_DIR, FixedChoiceRandom, load_validators, make_records

VALIDATORS = load_validators()


def schema_errors(payload: dict) -> list[str]:
    """Return the list of schema error messages for one payload (empty list = valid)."""
    validator = VALIDATORS[payload["event_type"]]
    messages = []
    for error in validator.iter_errors(payload):
        messages.append(error.message)
    return messages


def build_invalid_cases() -> list[tuple[str, str]]:
    """Every (event_type, fault) combination the producer can inject."""
    cases = []
    for fault in COMMON_INVALID_FAULTS:
        cases.append(("livegame", fault))
        cases.append(("liveodds", fault))
    for fault in LIVEGAME_INVALID_FAULTS:
        cases.append(("livegame", fault))
    for fault in LIVEODDS_INVALID_FAULTS:
        cases.append(("liveodds", fault))
    return cases


@pytest.mark.parametrize("schema_file", ["livegame-event.schema.json", "liveodds-event.schema.json"])
def test_schema_files_are_valid_json_schema(schema_file):
    with open(SCHEMA_DIR / schema_file, encoding="utf-8") as handle:
        schema = json.load(handle)
    Draft202012Validator.check_schema(schema)


def test_every_generated_event_matches_its_contract():
    records = make_records(fixture_count=6, seed=123)
    for record in records:
        errors = schema_errors(record.payload)
        assert errors == [], f"{record.payload['event_type']} seq {record.payload['producer_sequence']}: {errors}"


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5])
def test_contract_holds_across_seeds(seed):
    for record in make_records(fixture_count=3, seed=seed):
        assert schema_errors(record.payload) == []


def test_event_times_are_utc_iso8601():
    for record in make_records(fixture_count=1, steps=3):
        text = record.payload["provider_event_time"]
        assert text.endswith("Z")
        datetime.fromisoformat(text.replace("Z", "+00:00"))  # raises if not a valid timestamp


def test_suspended_odds_still_satisfy_the_price_rule():
    """The contract requires decimal_price > 1 even while a selection is suspended."""
    suspended_count = 0
    for record in make_records(fixture_count=4):
        payload = record.payload
        if payload["event_type"] == "liveodds" and payload["is_active"] is False:
            suspended_count = suspended_count + 1
            assert payload["decimal_price"] > 1
    assert suspended_count > 0


@pytest.mark.parametrize("event_type,fault", build_invalid_cases())
def test_every_invalid_fault_breaks_the_contract(event_type, fault):
    record = None
    for candidate in make_records(fixture_count=1, steps=1):
        if candidate.payload["event_type"] == event_type:
            record = candidate
            break

    make_invalid(record, FixedChoiceRandom(fault))

    if fault == "invalid_json":
        with pytest.raises(json.JSONDecodeError):
            json.loads(record.value_text())
    else:
        sent_payload = json.loads(record.value_text())
        assert schema_errors(sent_payload) != [], f"{fault} on {event_type} unexpectedly passed the schema"
