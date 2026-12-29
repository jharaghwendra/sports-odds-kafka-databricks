"""Contract tests: every message the producer generates must match the contract 2.0 schemas, and every
injected invalid record must not."""

from __future__ import annotations

import copy
import json
from datetime import datetime

import pytest

from producer.faults import (
    BET_SETTLEMENT_INVALID_FAULTS,
    BET_STOP_INVALID_FAULTS,
    COMMON_INVALID_FAULTS,
    LINEUP_INVALID_FAULTS,
    LIVEGAME_INVALID_FAULTS,
    ODDS_CHANGE_INVALID_FAULTS,
    make_invalid,
)
from producer.simulator import SimulationSettings
from tests.helpers import FixedChoiceRandom, load_validators, make_records, play_one_match

VALIDATORS = load_validators()
EVERY_SCENARIO = SimulationSettings(
    knockout_rate=0.5,
    goal_cancel_rate=0.3,
    card_delete_rate=0.3,
    recovery_rate=0.5,
    feed_health_rate=0.5,
    scout_disconnect_rate=1.0,
    abandon_rate=0.25,
    interruption_rate=0.5,
)
RECORDS = make_records(fixture_count=4, seed=101, settings=EVERY_SCENARIO)  # a seed that has every scenario
PENALTIES_MATCH = play_one_match(SimulationSettings(knockout_rate=1.0), seed=7, home_goal_rate=0.0, away_goal_rate=0.0)


def schema_errors(payload: dict) -> list[str]:
    """Return the list of schema error messages for one payload (empty list = valid)."""
    validator = VALIDATORS[payload["event_type"]]
    messages = []
    for error in validator.iter_errors(payload):
        messages.append(error.message)
    return messages


def build_invalid_cases() -> list[tuple[str, str]]:
    """Every (message_type, fault) combination the producer can inject."""
    message_types = ("match_snapshot", "match_change", "lineup", "odds_change", "bet_stop", "bet_settlement")
    cases = []

    for message_type in message_types:
        for fault in COMMON_INVALID_FAULTS:
            cases.append((message_type, fault))

    for fault in LIVEGAME_INVALID_FAULTS:
        cases.append(("match_snapshot", fault))
        cases.append(("match_change", fault))
    for fault in LINEUP_INVALID_FAULTS:
        cases.append(("lineup", fault))
    for fault in ODDS_CHANGE_INVALID_FAULTS:
        cases.append(("odds_change", fault))
    for fault in BET_STOP_INVALID_FAULTS:
        cases.append(("bet_stop", fault))
    for fault in BET_SETTLEMENT_INVALID_FAULTS:
        cases.append(("bet_settlement", fault))

    return cases


def test_every_generated_message_matches_its_contract():
    for record in RECORDS + PENALTIES_MATCH:
        errors = schema_errors(record.payload)
        assert errors == [], f"{record.payload['message_type']} seq {record.payload['producer_sequence']}: {errors}"


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_contract_holds_across_seeds(seed):
    for record in make_records(fixture_count=2, seed=seed, settings=EVERY_SCENARIO):
        assert schema_errors(record.payload) == []


def test_generated_messages_cover_every_stage_change_and_scenario():
    stages = set()
    faults = set()

    for record in RECORDS + PENALTIES_MATCH:
        if record.payload["message_type"] == "match_snapshot":
            stages.add(record.payload["stage"])
        for fault in record.faults:
            faults.add(fault)

    assert "ended_after_penalties" in stages
    assert "abandoned" in stages
    assert faults == {
        "goal_cancelled",
        "card_deleted",
        "recovery_snapshot",
        "feed_health",
        "scout_disconnected",
        "sent_after_reconnect",
        "abandoned",
    }


def test_generated_messages_cover_the_new_incident_types():
    """Substitutions, VAR, penalties in play, shootout kicks and interruptions all reach the feed."""
    incident_types = set()
    interruption_reasons = set()

    for record in RECORDS + PENALTIES_MATCH:
        payload = record.payload
        if payload["message_type"] != "match_change":
            continue
        if "incident" in payload:
            incident_types.add(payload["incident"]["incident_type"])
        if payload["change_type"] == "stage" and "interruption_reason" in payload["value"]:
            interruption_reasons.add(payload["value"]["interruption_reason"])

    for incident_type in ("substitution", "var_review", "var_decision", "penalty_awarded", "shootout_scored"):
        assert incident_type in incident_types
    assert len(interruption_reasons) >= 2  # the weather of the abandoned match, and a normal interruption


def test_event_times_are_utc_iso8601():
    for record in RECORDS[:200]:
        text = record.payload["provider_event_time"]
        assert text.endswith("Z")
        datetime.fromisoformat(text.replace("Z", "+00:00"))  # raises if not a valid timestamp


@pytest.mark.parametrize("message_type,fault", build_invalid_cases())
def test_every_invalid_fault_breaks_the_contract(message_type, fault):
    record = None
    for candidate in RECORDS:
        if candidate.payload["message_type"] == message_type:
            record = copy.deepcopy(candidate)
            break

    make_invalid(record, FixedChoiceRandom(fault))

    if fault == "invalid_json":
        with pytest.raises(json.JSONDecodeError):
            json.loads(record.value_text())
    else:
        sent_payload = json.loads(record.value_text())
        assert schema_errors(sent_payload) != [], f"{fault} on {message_type} unexpectedly passed the schema"
