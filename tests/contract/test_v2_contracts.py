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
    "match_list.json",
    "lineup.json",
    "match_update_full_pre_match.json",
    "match_update_full_delayed.json",
    "match_update_full_half_time.json",
    "match_update_full_paged.json",
    "match_update_delta_goal.json",
    "match_update_delta_deep.json",
    "match_update_delta_clock.json",
    "match_update_delta_possession.json",
    "match_update_delta_interrupted.json",
    "match_update_delta_scout_disconnected.json",
    "match_update_delta_yellow_card.json",
    "match_update_delta_substitution.json",
    "match_update_delta_var_review.json",
    "match_update_delta_var_decision.json",
    "match_update_delta_penalty_awarded.json",
    "match_update_delta_shootout.json",
    "match_update_delta_update_player.json",
    "match_update_delta_update_deleted_goal.json",
    "match_stop.json",
    "odds_change_prematch.json",
    "odds_change_handed_over.json",
    "odds_change_live.json",
    "odds_change_betstop_reason.json",
    "odds_change_betting_status.json",
    "odds_change_cancelled_market.json",
    "odds_change_closed.json",
    "bet_stop.json",
    "bet_stop_deactivated.json",
    "bet_settlement.json",
    "bet_settlement_market_decided.json",
    "bet_settlement_confirmed.json",
    "bet_settlement_penalties.json",
    "bet_settlement_abandoned.json",
    "bet_settlement_rollback.json",
    "bet_cancel_incorrect_odds.json",
    "bet_cancel_late_goal.json",
    "bet_cancel_whole_match.json",
    "bet_cancel_rollback.json",
    "fixture_change.json",
    "alive.json",
    "snapshot_complete.json",
]

A_CORNER = {
    "incident_id": "x-inc-9999",
    "incident_type": "corner",
    "side": "home",
    "match_clock": "54:00",
    "recorded_at": "2026-12-29T16:11:00Z",
}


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


def first_incident(message: dict) -> dict:
    return message["incidents"][0]


# --- Changes that must break the contract ------------------------------------------------------------
# Each function takes a copy of an example and breaks one rule. Example: wrong_schema_version changes
# "2.0" to "1.0", which the version-2.0 schema rejects.


# Envelope and message types.
def wrong_schema_version(message: dict) -> None:
    message["schema_version"] = "1.0"


def unknown_message_type(message: dict) -> None:
    message["message_type"] = "match_snapshot"


def missing_fixture_id(message: dict) -> None:
    del message["fixture_id"]


def extra_top_level_field(message: dict) -> None:
    message["comment"] = "not in the contract"


def unknown_feed_type(message: dict) -> None:
    message["feed_type"] = "snapshot"


# match_list and match_stop.
def match_list_with_fixture_id(message: dict) -> None:
    message["fixture_id"] = message["fixtures"][0]["fixture_id"]


def match_list_entry_without_fixture_id(message: dict) -> None:
    del message["fixtures"][0]["fixture_id"]


def match_list_unknown_coverage_level(message: dict) -> None:
    message["fixtures"][0]["coverage_level"] = "premium"


def empty_match_list(message: dict) -> None:
    message["fixtures"] = []


def unknown_stop_reason(message: dict) -> None:
    message["stop_reason"] = "unknown"


# The header.
def update_without_header(message: dict) -> None:
    del message["header"]


def unknown_stage(message: dict) -> None:
    message["header"]["stage"] = "extra_time"


def negative_match_minute(message: dict) -> None:
    message["header"]["match_clock"]["match_minute"] = -1


def match_time_not_minutes_and_seconds(message: dict) -> None:
    message["header"]["match_clock"]["match_time"] = "51"


def unknown_bet_status(message: dict) -> None:
    message["header"]["bet_status"] = "suspended"


def header_without_scout_status(message: dict) -> None:
    del message["header"]["scout_connected"]


def unknown_expected_latency(message: dict) -> None:
    message["header"]["expected_latency"] = "instant"


def deep_coverage_from_tv(message: dict) -> None:
    message["header"]["covered_from"] = "tv"


def header_without_var_flag(message: dict) -> None:
    del message["header"]["var_available"]


def interrupted_without_reason(message: dict) -> None:
    del message["header"]["interruption_reason"]


def unknown_interruption_reason(message: dict) -> None:
    message["header"]["interruption_reason"] = "alien_landing"


def reason_without_interruption(message: dict) -> None:
    message["header"]["stage"] = "second_half"


# Full updates.
def full_without_match_info(message: dict) -> None:
    del message["match_info"]


def full_without_incidents(message: dict) -> None:
    del message["incidents"]


def full_without_page_count(message: dict) -> None:
    del message["page_count"]


def page_zero(message: dict) -> None:
    message["page"] = 0


def full_with_deleted_incidents(message: dict) -> None:
    message["deleted_incidents"] = [A_CORNER]


def match_info_without_knockout_flag(message: dict) -> None:
    del message["match_info"]["knockout"]


def abbreviation_not_three_capitals(message: dict) -> None:
    message["match_info"]["home_abbreviation"] = "Ash"


def negative_score(message: dict) -> None:
    message["score"]["home"] = -1


def fifth_period(message: dict) -> None:
    message["period_scores"].append({"period": 5, "home": 0, "away": 0})


def score_without_period_scores(message: dict) -> None:
    del message["period_scores"]


def basic_full_without_penalties_stat(message: dict) -> None:
    del message["stats"]["penalties"]


def deep_full_without_throw_ins(message: dict) -> None:
    del message["stats"]["throw_ins"]


def basic_update_with_possession(message: dict) -> None:
    message["stats"]["possession"] = {"home": 50, "away": 50}


def possession_above_100(message: dict) -> None:
    message["stats"]["possession"]["home"] = 101


def unknown_statistic(message: dict) -> None:
    message["stats"]["fouls"] = {"home": 1, "away": 0}


# Deltas.
def delta_with_update_reason(message: dict) -> None:
    message["update_reason"] = "recovery"


def delta_with_match_info(message: dict) -> None:
    message["match_info"] = {"sport": "football"}


def delta_with_empty_incidents(message: dict) -> None:
    message["incidents"] = []


def delta_with_deleted_incidents(message: dict) -> None:
    message["deleted_incidents"] = [A_CORNER]


def goal_delta_without_score(message: dict) -> None:
    del message["score"]
    del message["period_scores"]


def card_delta_without_card_totals(message: dict) -> None:
    del message["stats"]


def shootout_delta_without_penalty_score(message: dict) -> None:
    del message["penalty_score"]


def penalty_delta_without_penalties_stat(message: dict) -> None:
    del message["stats"]["penalties"]


def deep_event_in_basic_match(message: dict) -> None:
    first_incident(message)["incident_type"] = "throw_in"


def position_in_basic_match(message: dict) -> None:
    first_incident(message)["position"] = {"x": 90, "y": 50}


def position_off_the_pitch(message: dict) -> None:
    message["incidents"][1]["position"]["x"] = 101


def position_on_an_attack(message: dict) -> None:
    first_incident(message)["position"] = {"x": 60, "y": 0}


# Incidents.
def unknown_incident_type(message: dict) -> None:
    first_incident(message)["incident_type"] = "bicycle_kick"


def incident_clock_not_minutes_and_seconds(message: dict) -> None:
    first_incident(message)["match_clock"] = "51"


def unknown_incident_field(message: dict) -> None:
    first_incident(message)["comment"] = "not in the contract"


def assist_on_shootout_kick(message: dict) -> None:
    first_incident(message)["assist"] = {"player_id": "pl-05-10", "name": "Dan Ruiz", "shirt_number": 10}


def goal_type_on_card(message: dict) -> None:
    first_incident(message)["goal_type"] = "header"


def substitution_without_player_in(message: dict) -> None:
    del first_incident(message)["player_in"]


def substitution_with_player(message: dict) -> None:
    first_incident(message)["player"] = first_incident(message)["player_out"]


def var_review_without_reviewed_incident(message: dict) -> None:
    del first_incident(message)["reviewed_incident_id"]


def var_review_with_outcome(message: dict) -> None:
    first_incident(message)["var_outcome"] = "confirmed"


def var_decision_without_outcome(message: dict) -> None:
    del first_incident(message)["var_outcome"]


def var_field_on_penalty(message: dict) -> None:
    for incident in message["incidents"]:
        if incident["incident_type"] == "penalty_awarded":
            incident["var_subject"] = "penalty"


def penalty_awarded_without_reason(message: dict) -> None:
    for incident in message["incidents"]:
        if incident["incident_type"] == "penalty_awarded":
            del incident["penalty_reason"]


# Corrections (delta_update).
def correction_without_player(message: dict) -> None:
    del first_incident(message)["player"]


def correction_of_a_corner(message: dict) -> None:
    first_incident(message)["incident_type"] = "corner"
    del first_incident(message)["goal_type"]
    del first_incident(message)["assist"]


def player_without_id(message: dict) -> None:
    del first_incident(message)["player"]["player_id"]


def unknown_goal_type(message: dict) -> None:
    first_incident(message)["goal_type"] = "bicycle_kick"


def correction_with_nothing_corrected(message: dict) -> None:
    del message["deleted_incidents"]


def deleted_goal_without_score(message: dict) -> None:
    del message["score"]
    del message["period_scores"]


def deletion_of_a_substitution(message: dict) -> None:
    message["deleted_incidents"][0]["incident_type"] = "substitution"


# Lineup.
def lineup_with_unknown_position(message: dict) -> None:
    message["home_players"][0]["position"] = "sweeper"


def lineup_with_ten_players(message: dict) -> None:
    message["away_players"] = message["away_players"][:10]


def lineup_player_without_starter_flag(message: dict) -> None:
    del message["home_players"][3]["starter"]


# Odds.
def priced_market(message: dict, market_types: tuple[str, ...]) -> dict:
    """The first market of one of these types that carries outcomes."""
    for market in message["markets"]:
        if market["market_type"] in market_types and "outcomes" in market:
            return market
    raise AssertionError("no priced market of " + str(market_types))


LINE_MARKETS = ("total", "ht_total")
NO_LINE_MARKETS = ("1x2", "double_chance", "draw_no_bet", "both_teams_score", "ht_1x2", "to_qualify")


def price_not_above_one(message: dict) -> None:
    priced_market(message, NO_LINE_MARKETS)["outcomes"][0]["price"] = 1.0


def line_market_without_line(message: dict) -> None:
    priced_market(message, LINE_MARKETS)["specifiers"] = {}


def line_on_market_without_line(message: dict) -> None:
    priced_market(message, NO_LINE_MARKETS)["specifiers"] = {"total": "2.5"}


def whole_number_line(message: dict) -> None:
    priced_market(message, LINE_MARKETS)["specifiers"] = {"total": "2"}


def unknown_market_status(message: dict) -> None:
    message["markets"][0]["market_status"] = "open"


def active_market_without_outcomes(message: dict) -> None:
    del priced_market(message, NO_LINE_MARKETS)["outcomes"]


def handed_over_market_with_outcomes(message: dict) -> None:
    message["markets"][0]["outcomes"] = [
        {"outcome_id": "x-home", "outcome": "home", "price": 2.0, "probability": 0.5, "active": True},
        {"outcome_id": "x-away", "outcome": "away", "price": 2.0, "probability": 0.5, "active": True},
    ]


def probability_above_one(message: dict) -> None:
    priced_market(message, NO_LINE_MARKETS)["outcomes"][0]["probability"] = 1.2


def outcome_without_active_flag(message: dict) -> None:
    del priced_market(message, NO_LINE_MARKETS)["outcomes"][0]["active"]


def main_line_on_a_market_without_line(message: dict) -> None:
    priced_market(message, NO_LINE_MARKETS)["is_main_line"] = True


def expected_totals_from_the_live_producer(message: dict) -> None:
    message["expected_totals"] = 2.7
    message["expected_supremacy"] = 0.3


def expected_totals_without_supremacy(message: dict) -> None:
    del message["expected_supremacy"]


def odds_change_without_match_status(message: dict) -> None:
    del message["match_status"]


def unknown_event_status(message: dict) -> None:
    message["match_status"]["event_status"] = "paused"


def unknown_period_type(message: dict) -> None:
    message["match_status"]["period_scores"][0]["period_type"] = "half"


def clock_text_without_seconds(message: dict) -> None:
    message["match_status"]["clock"]["match_time"] = "45"


def unknown_betting_status(message: dict) -> None:
    message["betting_status"] = "unknown"


def unknown_producer(message: dict) -> None:
    message["producer"] = "betting_engine"


def missing_producer(message: dict) -> None:
    del message["producer"]


def unknown_bet_stop_reason(message: dict) -> None:
    message["reason"] = "weather"


def unknown_bet_stop_market_status(message: dict) -> None:
    message["market_status"] = "closed"


def unknown_settlement_result(message: dict) -> None:
    message["markets"][0]["outcomes"][0]["result"] = "half_won"


def void_as_a_result(message: dict) -> None:
    message["markets"][0]["outcomes"][0]["result"] = "void"


def price_in_settlement(message: dict) -> None:
    message["markets"][0]["outcomes"][0]["price"] = 1.5


def unknown_settlement_scope(message: dict) -> None:
    message["settlement_scope"] = "after_replay"


def unknown_certainty(message: dict) -> None:
    message["certainty"] = "final"


def missing_certainty(message: dict) -> None:
    del message["certainty"]


def void_factor_without_void_reason(message: dict) -> None:
    for market in message["markets"]:
        market.pop("void_reason", None)
    message["markets"][0]["outcomes"][0]["void_factor"] = 1.0


def void_reason_without_void_factor(message: dict) -> None:
    for market in message["markets"]:
        if "void_reason" not in market:
            market["void_reason"] = "draw"
            return
    raise AssertionError("every market has a void reason")


def unknown_void_factor(message: dict) -> None:
    message["markets"][0]["outcomes"][0]["void_factor"] = 0.3


def rollback_without_markets(message: dict) -> None:
    message["markets"] = []


def rollback_market_with_outcomes(message: dict) -> None:
    message["markets"][0]["outcomes"] = [{"outcome_id": "x", "outcome": "over", "result": "won"}]


def unknown_void_reason(message: dict) -> None:
    message["void_reason"] = "operator_error"


def cancel_without_void_reason(message: dict) -> None:
    del message["void_reason"]


def start_time_without_end_time(message: dict) -> None:
    message["start_time"] = message["provider_event_time"]
    message.pop("end_time", None)


def unknown_change_type(message: dict) -> None:
    message["change_type"] = "cancelled"


def fixture_change_without_start_time(message: dict) -> None:
    del message["start_time"]


def producer_message_with_fixture_id(message: dict) -> None:
    message["fixture_id"] = "fx-1"


def alive_without_subscribed(message: dict) -> None:
    del message["subscribed"]


def snapshot_complete_without_recovery_id(message: dict) -> None:
    del message["recovery_id"]


BREAKING_CASES = [
    ("match_list.json", wrong_schema_version),
    ("match_list.json", match_list_with_fixture_id),
    ("match_list.json", match_list_entry_without_fixture_id),
    ("match_list.json", match_list_unknown_coverage_level),
    ("match_list.json", empty_match_list),
    ("match_stop.json", unknown_stop_reason),
    ("match_stop.json", missing_fixture_id),
    ("lineup.json", lineup_with_unknown_position),
    ("lineup.json", lineup_with_ten_players),
    ("lineup.json", lineup_player_without_starter_flag),
    ("lineup.json", missing_fixture_id),
    ("match_update_full_half_time.json", wrong_schema_version),
    ("match_update_full_half_time.json", unknown_message_type),
    ("match_update_full_half_time.json", missing_fixture_id),
    ("match_update_full_half_time.json", extra_top_level_field),
    ("match_update_full_half_time.json", unknown_feed_type),
    ("match_update_full_half_time.json", update_without_header),
    ("match_update_full_half_time.json", unknown_stage),
    ("match_update_full_half_time.json", negative_match_minute),
    ("match_update_full_half_time.json", match_time_not_minutes_and_seconds),
    ("match_update_full_half_time.json", unknown_bet_status),
    ("match_update_full_half_time.json", header_without_scout_status),
    ("match_update_full_half_time.json", unknown_expected_latency),
    ("match_update_full_half_time.json", header_without_var_flag),
    ("match_update_full_half_time.json", full_without_match_info),
    ("match_update_full_half_time.json", full_without_incidents),
    ("match_update_full_half_time.json", full_without_page_count),
    ("match_update_full_half_time.json", page_zero),
    ("match_update_full_half_time.json", full_with_deleted_incidents),
    ("match_update_full_half_time.json", match_info_without_knockout_flag),
    ("match_update_full_half_time.json", abbreviation_not_three_capitals),
    ("match_update_full_half_time.json", negative_score),
    ("match_update_full_half_time.json", fifth_period),
    ("match_update_full_half_time.json", score_without_period_scores),
    ("match_update_full_half_time.json", basic_full_without_penalties_stat),
    ("match_update_full_half_time.json", basic_update_with_possession),
    ("match_update_full_half_time.json", unknown_statistic),
    ("match_update_full_pre_match.json", deep_full_without_throw_ins),
    ("match_update_full_pre_match.json", possession_above_100),
    ("match_update_full_pre_match.json", deep_coverage_from_tv),
    ("match_update_delta_clock.json", delta_with_update_reason),
    ("match_update_delta_clock.json", delta_with_match_info),
    ("match_update_delta_clock.json", delta_with_empty_incidents),
    ("match_update_delta_interrupted.json", interrupted_without_reason),
    ("match_update_delta_interrupted.json", unknown_interruption_reason),
    ("match_update_delta_interrupted.json", reason_without_interruption),
    ("match_update_delta_goal.json", goal_delta_without_score),
    ("match_update_delta_goal.json", delta_with_deleted_incidents),
    ("match_update_delta_goal.json", deep_event_in_basic_match),
    ("match_update_delta_goal.json", position_in_basic_match),
    ("match_update_delta_goal.json", unknown_incident_type),
    ("match_update_delta_goal.json", incident_clock_not_minutes_and_seconds),
    ("match_update_delta_yellow_card.json", card_delta_without_card_totals),
    ("match_update_delta_yellow_card.json", goal_type_on_card),
    ("match_update_delta_yellow_card.json", unknown_incident_field),
    ("match_update_delta_deep.json", position_off_the_pitch),
    ("match_update_delta_deep.json", position_on_an_attack),
    ("match_update_delta_shootout.json", shootout_delta_without_penalty_score),
    ("match_update_delta_shootout.json", assist_on_shootout_kick),
    ("match_update_delta_penalty_awarded.json", penalty_delta_without_penalties_stat),
    ("match_update_delta_penalty_awarded.json", var_field_on_penalty),
    ("match_update_delta_penalty_awarded.json", penalty_awarded_without_reason),
    ("match_update_delta_substitution.json", substitution_without_player_in),
    ("match_update_delta_substitution.json", substitution_with_player),
    ("match_update_delta_var_review.json", var_review_without_reviewed_incident),
    ("match_update_delta_var_review.json", var_review_with_outcome),
    ("match_update_delta_var_decision.json", var_decision_without_outcome),
    ("match_update_delta_update_player.json", correction_without_player),
    ("match_update_delta_update_player.json", correction_of_a_corner),
    ("match_update_delta_update_player.json", player_without_id),
    ("match_update_delta_update_player.json", unknown_goal_type),
    ("match_update_delta_update_deleted_goal.json", correction_with_nothing_corrected),
    ("match_update_delta_update_deleted_goal.json", deleted_goal_without_score),
    ("match_update_delta_update_deleted_goal.json", deletion_of_a_substitution),
    ("odds_change_live.json", wrong_schema_version),
    ("odds_change_live.json", price_not_above_one),
    ("odds_change_live.json", line_market_without_line),
    ("odds_change_live.json", line_on_market_without_line),
    ("odds_change_live.json", whole_number_line),
    ("odds_change_live.json", unknown_market_status),
    ("odds_change_live.json", active_market_without_outcomes),
    ("odds_change_live.json", probability_above_one),
    ("odds_change_live.json", outcome_without_active_flag),
    ("odds_change_live.json", main_line_on_a_market_without_line),
    ("odds_change_live.json", expected_totals_from_the_live_producer),
    ("odds_change_live.json", odds_change_without_match_status),
    ("odds_change_live.json", unknown_event_status),
    ("odds_change_live.json", unknown_period_type),
    ("odds_change_live.json", clock_text_without_seconds),
    ("odds_change_live.json", unknown_producer),
    ("odds_change_live.json", missing_producer),
    ("odds_change_live.json", missing_fixture_id),
    ("odds_change_prematch.json", expected_totals_without_supremacy),
    ("odds_change_handed_over.json", handed_over_market_with_outcomes),
    ("odds_change_betting_status.json", unknown_betting_status),
    ("bet_stop.json", unknown_bet_stop_reason),
    ("bet_stop.json", missing_fixture_id),
    ("bet_stop_deactivated.json", unknown_bet_stop_market_status),
    ("bet_settlement.json", unknown_settlement_result),
    ("bet_settlement.json", void_as_a_result),
    ("bet_settlement.json", price_in_settlement),
    ("bet_settlement.json", void_factor_without_void_reason),
    ("bet_settlement.json", void_reason_without_void_factor),
    ("bet_settlement.json", unknown_void_factor),
    ("bet_settlement_confirmed.json", unknown_certainty),
    ("bet_settlement_confirmed.json", missing_certainty),
    ("bet_settlement_penalties.json", unknown_settlement_scope),
    ("bet_settlement_rollback.json", rollback_without_markets),
    ("bet_settlement_rollback.json", rollback_market_with_outcomes),
    ("bet_cancel_incorrect_odds.json", unknown_void_reason),
    ("bet_cancel_incorrect_odds.json", cancel_without_void_reason),
    ("bet_cancel_whole_match.json", start_time_without_end_time),
    ("bet_cancel_rollback.json", rollback_without_markets),
    ("fixture_change.json", unknown_change_type),
    ("fixture_change.json", fixture_change_without_start_time),
    ("alive.json", producer_message_with_fixture_id),
    ("alive.json", alive_without_subscribed),
    ("alive.json", unknown_producer),
    ("snapshot_complete.json", snapshot_complete_without_recovery_id),
    ("snapshot_complete.json", producer_message_with_fixture_id),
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


def test_every_example_file_is_tested():
    tested = set(EXAMPLE_FILES)
    for path in EXAMPLE_DIR.glob("*.json"):
        assert path.name in tested


def test_examples_cover_every_message_type_and_feed_type():
    message_types = set()
    feed_types = set()
    for file_name in EXAMPLE_FILES:
        message = load_example(file_name)
        message_types.add(message["message_type"])
        if message["message_type"] == "match_update":
            feed_types.add(message["feed_type"])
    assert message_types == {
        "match_list",
        "lineup",
        "match_update",
        "match_stop",
        "odds_change",
        "bet_stop",
        "bet_settlement",
        "bet_settlement_rollback",
        "bet_cancel",
        "bet_cancel_rollback",
        "fixture_change",
        "alive",
        "snapshot_complete",
    }
    assert feed_types == {"full", "delta", "delta_update"}


def test_message_on_the_wrong_topic_schema_is_rejected():
    """An odds message must not pass the live-game schema, and the other way round."""
    odds_message = load_example("odds_change_live.json")
    game_message = load_example("match_update_full_half_time.json")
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
