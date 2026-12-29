"""Contract tests for schema version 2.0 (DD-21).

Every example message in schemas/examples/v2/ must pass its topic's JSON Schema, and every broken copy of
an example must fail it.
"""

from __future__ import annotations

import json

import pytest
from jsonschema import Draft202012Validator

from tests.helpers import SCHEMA_DIR

EXAMPLE_DIR = SCHEMA_DIR / "examples" / "v2"

SCHEMA_FILES = {
    "livegame": "livegame-event.v2.schema.json",
    "liveodds": "liveodds-event.v2.schema.json",
}

EXAMPLE_FILES = [
    "match_snapshot.json",
    "match_change_score.json",
    "match_change_clock.json",
    "match_change_cards.json",
    "match_change_penalty.json",
    "match_change_incident_update.json",
    "match_change_incident_deleted.json",
    "match_change_scout_connection.json",
    "match_change_substitution.json",
    "match_change_var_review.json",
    "match_change_var_decision.json",
    "match_change_penalty_awarded.json",
    "match_change_added_time.json",
    "match_change_team_stats.json",
    "match_change_interrupted.json",
    "match_snapshot_penalties.json",
    "lineup.json",
    "odds_change.json",
    "bet_stop.json",
    "bet_settlement.json",
    "bet_settlement_penalties.json",
]


def load_json(path) -> dict:
    """Read one JSON file."""
    with open(path, encoding="utf-8") as json_file:
        return json.load(json_file)


def load_v2_validators() -> dict[str, Draft202012Validator]:
    """Return a version-2.0 validator per event type."""
    validators = {}
    for event_type in SCHEMA_FILES:
        schema = load_json(SCHEMA_DIR / SCHEMA_FILES[event_type])
        validators[event_type] = Draft202012Validator(schema)
    return validators


VALIDATORS = load_v2_validators()


def load_example(file_name: str) -> dict:
    """Return a fresh copy of one example message, safe to change in a test."""
    return load_json(EXAMPLE_DIR / file_name)


def is_valid(message: dict) -> bool:
    """True when the message passes the schema of its event type."""
    validator = VALIDATORS[message["event_type"]]
    return validator.is_valid(message)


# --- Changes that must break the contract ------------------------------------------------------------
# Each function takes a copy of an example and breaks one rule. Example: wrong_schema_version changes
# "2.0" to "1.0", which the version-2.0 schema rejects.


def wrong_schema_version(message: dict) -> None:
    message["schema_version"] = "1.0"


def unknown_message_type(message: dict) -> None:
    message["message_type"] = "fixture_change"


def missing_fixture_id(message: dict) -> None:
    del message["fixture_id"]


def extra_top_level_field(message: dict) -> None:
    message["comment"] = "not in the contract"


def unknown_stage(message: dict) -> None:
    message["stage"] = "extra_time"


def negative_score(message: dict) -> None:
    message["score"]["home"] = -1


def snapshot_without_stats(message: dict) -> None:
    del message["stats"]


def snapshot_field_in_change(message: dict) -> None:
    message["stage"] = "second_half"


def score_change_without_period_scores(message: dict) -> None:
    del message["value"]["period_scores"]


def clock_change_with_score_field(message: dict) -> None:
    message["value"]["home"] = 1


def unknown_change_type(message: dict) -> None:
    message["change_type"] = "substitution"


def price_not_above_one(message: dict) -> None:
    message["markets"][0]["outcomes"][0]["price"] = 1.0


def line_market_without_line(message: dict) -> None:
    message["markets"][1]["specifiers"] = {}


def line_on_market_without_line(message: dict) -> None:
    message["markets"][0]["specifiers"] = {"total": "2.5"}


def whole_number_line(message: dict) -> None:
    message["markets"][1]["specifiers"] = {"total": "2"}


def unknown_market_status(message: dict) -> None:
    message["markets"][0]["market_status"] = "open"


def unknown_bet_stop_reason(message: dict) -> None:
    message["reason"] = "weather"


def unknown_settlement_result(message: dict) -> None:
    message["markets"][0]["outcomes"][0]["result"] = "half_won"


def price_in_settlement(message: dict) -> None:
    message["markets"][0]["outcomes"][0]["price"] = 1.5


def snapshot_without_knockout_flag(message: dict) -> None:
    del message["knockout"]


def fifth_period(message: dict) -> None:
    message["period_scores"].append({"period": 5, "home": 0, "away": 0})


def negative_penalty_score(message: dict) -> None:
    message["penalty_score"]["away"] = -1


def penalty_change_with_clock_field(message: dict) -> None:
    message["value"]["match_minute"] = 120


def unknown_settlement_scope(message: dict) -> None:
    message["settlement_scope"] = "after_replay"


def snapshot_without_incidents(message: dict) -> None:
    del message["incidents"]


def snapshot_without_scout_status(message: dict) -> None:
    del message["scout_connected"]


def score_change_without_incident(message: dict) -> None:
    del message["incident"]


def score_change_with_card_incident(message: dict) -> None:
    message["incident"]["incident_type"] = "yellow_card"


def match_clock_not_minutes_and_seconds(message: dict) -> None:
    message["incident"]["match_clock"] = "51"


def clock_change_with_incident(message: dict) -> None:
    message["incident"] = {
        "incident_id": "x",
        "incident_type": "corner",
        "side": "home",
        "match_clock": "54:00",
        "recorded_at": "2026-12-29T16:11:00Z",
    }


def update_without_player(message: dict) -> None:
    del message["incident"]["player"]


def update_with_value(message: dict) -> None:
    message["value"] = {"home": 1, "away": 0}


def deleted_goal_without_period_scores(message: dict) -> None:
    del message["value"]["period_scores"]


def deletion_without_deleted_incident(message: dict) -> None:
    del message["deleted_incident"]


def scout_connection_with_extra_value(message: dict) -> None:
    message["value"]["home"] = 1


def unknown_incident_field(message: dict) -> None:
    message["incident"]["comment"] = "not in the contract"


def assist_on_shootout_kick(message: dict) -> None:
    message["incident"]["assist"] = {"player_id": "pl-05-10", "name": "Dan Ruiz", "shirt_number": 10}


def goal_type_on_card(message: dict) -> None:
    message["incident"]["goal_type"] = "header"


def player_without_id(message: dict) -> None:
    del message["incident"]["player"]["player_id"]


def unknown_goal_type(message: dict) -> None:
    message["incident"]["goal_type"] = "bicycle_kick"


def snapshot_without_weather(message: dict) -> None:
    del message["weather"]


def snapshot_without_coverage_level(message: dict) -> None:
    del message["coverage_level"]


def deep_snapshot_without_shots(message: dict) -> None:
    del message["stats"]["shots_on_target"]


def basic_snapshot_with_possession(message: dict) -> None:
    message["stats"]["possession"] = {"home": 50, "away": 50}


def possession_above_100(message: dict) -> None:
    message["stats"]["possession"]["home"] = 101


def interrupted_snapshot_without_reason(message: dict) -> None:
    message["stage"] = "interrupted"


def lineup_with_unknown_position(message: dict) -> None:
    message["home_players"][0]["position"] = "sweeper"


def lineup_with_ten_players(message: dict) -> None:
    message["away_players"] = message["away_players"][:10]


def lineup_player_without_starter_flag(message: dict) -> None:
    del message["home_players"][3]["starter"]


def substitution_without_player_in(message: dict) -> None:
    del message["incident"]["player_in"]


def substitution_with_player(message: dict) -> None:
    message["incident"]["player"] = message["incident"]["player_out"]


def var_review_without_reviewed_incident(message: dict) -> None:
    del message["incident"]["reviewed_incident_id"]


def var_review_with_outcome(message: dict) -> None:
    message["incident"]["var_outcome"] = "confirmed"


def var_decision_without_outcome(message: dict) -> None:
    del message["incident"]["var_outcome"]


def var_field_on_penalty(message: dict) -> None:
    message["incident"]["var_subject"] = "penalty"


def penalty_awarded_without_reason(message: dict) -> None:
    del message["incident"]["penalty_reason"]


def incident_added_with_value(message: dict) -> None:
    message["value"] = {"home": 1, "away": 0}


def incident_added_with_counted_incident(message: dict) -> None:
    message["incident"]["incident_type"] = "corner"
    del message["incident"]["penalty_reason"]


def added_time_with_extra_value(message: dict) -> None:
    message["value"]["match_minute"] = 45


def team_stats_without_possession(message: dict) -> None:
    del message["value"]["possession"]


def team_stats_with_incident(message: dict) -> None:
    message["incident"] = {
        "incident_id": "x",
        "incident_type": "corner",
        "side": "home",
        "match_clock": "54:00",
        "recorded_at": "2026-12-29T16:11:00Z",
    }


def interruption_without_reason(message: dict) -> None:
    del message["value"]["interruption_reason"]


def unknown_interruption_reason(message: dict) -> None:
    message["value"]["interruption_reason"] = "alien_landing"


def resumed_stage_with_reason(message: dict) -> None:
    message["value"]["stage"] = "second_half"


BREAKING_CASES = [
    ("match_snapshot.json", wrong_schema_version),
    ("match_snapshot.json", unknown_message_type),
    ("match_snapshot.json", missing_fixture_id),
    ("match_snapshot.json", extra_top_level_field),
    ("match_snapshot.json", unknown_stage),
    ("match_snapshot.json", negative_score),
    ("match_snapshot.json", snapshot_without_stats),
    ("match_change_score.json", snapshot_field_in_change),
    ("match_change_score.json", score_change_without_period_scores),
    ("match_change_clock.json", clock_change_with_score_field),
    ("match_change_cards.json", unknown_change_type),
    ("odds_change.json", wrong_schema_version),
    ("odds_change.json", price_not_above_one),
    ("odds_change.json", line_market_without_line),
    ("odds_change.json", line_on_market_without_line),
    ("odds_change.json", whole_number_line),
    ("odds_change.json", unknown_market_status),
    ("bet_stop.json", unknown_bet_stop_reason),
    ("bet_stop.json", missing_fixture_id),
    ("bet_settlement.json", unknown_settlement_result),
    ("bet_settlement.json", price_in_settlement),
    ("match_snapshot.json", snapshot_without_knockout_flag),
    ("match_snapshot_penalties.json", fifth_period),
    ("match_snapshot_penalties.json", negative_penalty_score),
    ("match_change_penalty.json", penalty_change_with_clock_field),
    ("bet_settlement_penalties.json", unknown_settlement_scope),
    ("match_snapshot.json", snapshot_without_incidents),
    ("match_snapshot.json", snapshot_without_scout_status),
    ("match_change_score.json", score_change_without_incident),
    ("match_change_score.json", score_change_with_card_incident),
    ("match_change_cards.json", match_clock_not_minutes_and_seconds),
    ("match_change_clock.json", clock_change_with_incident),
    ("match_change_incident_update.json", update_without_player),
    ("match_change_incident_update.json", update_with_value),
    ("match_change_incident_deleted.json", deleted_goal_without_period_scores),
    ("match_change_incident_deleted.json", deletion_without_deleted_incident),
    ("match_change_scout_connection.json", scout_connection_with_extra_value),
    ("match_change_penalty.json", unknown_incident_field),
    ("match_change_penalty.json", assist_on_shootout_kick),
    ("match_change_cards.json", goal_type_on_card),
    ("match_change_incident_update.json", player_without_id),
    ("match_change_incident_update.json", unknown_goal_type),
    ("match_snapshot.json", snapshot_without_weather),
    ("match_snapshot.json", snapshot_without_coverage_level),
    ("match_snapshot.json", deep_snapshot_without_shots),
    ("match_snapshot_penalties.json", basic_snapshot_with_possession),
    ("match_snapshot.json", possession_above_100),
    ("match_snapshot.json", interrupted_snapshot_without_reason),
    ("lineup.json", lineup_with_unknown_position),
    ("lineup.json", lineup_with_ten_players),
    ("lineup.json", lineup_player_without_starter_flag),
    ("lineup.json", wrong_schema_version),
    ("match_change_substitution.json", substitution_without_player_in),
    ("match_change_substitution.json", substitution_with_player),
    ("match_change_var_review.json", var_review_without_reviewed_incident),
    ("match_change_var_review.json", var_review_with_outcome),
    ("match_change_var_decision.json", var_decision_without_outcome),
    ("match_change_penalty_awarded.json", var_field_on_penalty),
    ("match_change_penalty_awarded.json", penalty_awarded_without_reason),
    ("match_change_penalty_awarded.json", incident_added_with_value),
    ("match_change_penalty_awarded.json", incident_added_with_counted_incident),
    ("match_change_added_time.json", added_time_with_extra_value),
    ("match_change_team_stats.json", team_stats_without_possession),
    ("match_change_team_stats.json", team_stats_with_incident),
    ("match_change_interrupted.json", interruption_without_reason),
    ("match_change_interrupted.json", unknown_interruption_reason),
    ("match_change_interrupted.json", resumed_stage_with_reason),
]


def case_name(case) -> str:
    """Readable test ID, e.g. 'odds_change.json-price_not_above_one'."""
    file_name = case[0]
    breaking_change = case[1]
    return file_name + "-" + breaking_change.__name__


@pytest.mark.parametrize("schema_file", list(SCHEMA_FILES.values()))
def test_v2_schema_files_are_valid_json_schema(schema_file):
    schema = load_json(SCHEMA_DIR / schema_file)
    Draft202012Validator.check_schema(schema)


@pytest.mark.parametrize("file_name", EXAMPLE_FILES)
def test_every_example_matches_its_contract(file_name):
    message = load_example(file_name)
    validator = VALIDATORS[message["event_type"]]
    errors = []
    for error in validator.iter_errors(message):
        errors.append(error.message)
    assert errors == [], file_name + ": " + str(errors)


def test_examples_cover_every_message_type():
    message_types = set()
    for file_name in EXAMPLE_FILES:
        message = load_example(file_name)
        message_types.add(message["message_type"])
    assert message_types == {"match_snapshot", "match_change", "lineup", "odds_change", "bet_stop", "bet_settlement"}


def test_examples_cover_every_change_type():
    livegame_schema = load_json(SCHEMA_DIR / SCHEMA_FILES["livegame"])
    every_change_type = set(livegame_schema["$defs"]["match_change"]["properties"]["change_type"]["enum"])
    change_types = set()
    for file_name in EXAMPLE_FILES:
        message = load_example(file_name)
        if message["message_type"] == "match_change":
            change_types.add(message["change_type"])
    assert change_types == every_change_type - {"red_cards", "corners"}  # same shape as yellow_cards


def test_message_on_the_wrong_topic_schema_is_rejected():
    """An odds message must not pass the live-game schema, and the other way round."""
    odds_message = load_example("odds_change.json")
    game_message = load_example("match_snapshot.json")
    assert VALIDATORS["livegame"].is_valid(odds_message) is False
    assert VALIDATORS["liveodds"].is_valid(game_message) is False


@pytest.mark.parametrize("case", BREAKING_CASES, ids=case_name)
def test_every_breaking_change_is_rejected(case):
    file_name = case[0]
    breaking_change = case[1]
    message = load_example(file_name)
    assert is_valid(message) is True

    breaking_change(message)

    assert is_valid(message) is False, breaking_change.__name__ + " on " + file_name + " unexpectedly passed"
