"""Build the bodies of the six contract 2.0 message types (DD-21) from the state of a fixture.

The envelope fields (event_id, event_type, message_type, schema_version, fixture_id, provider_event_time,
producer_sequence) are added by the simulator when a message is sent. Every value is copied, so a message
that was already built never changes when the match goes on.
"""

from __future__ import annotations

import copy

from producer.fixture import (
    EXTRA_TIME_STAGES,
    REGULAR_TIME_STAGES,
    FixtureState,
    first_half_score,
    minutes_left_in_extra_time,
    minutes_left_in_first_half,
    minutes_left_in_regular_time,
    regular_time_score,
    team_goal_rate,
    total_score,
)
from producer.markets import (
    ALL_MARKETS,
    OUTCOMES,
    Market,
    final_score_table,
    is_decided,
    market_chances,
    market_id,
    market_key,
    price_from_chance,
    settle_outcome,
    specifiers_of,
    to_qualify_chances,
)

SPORT = "football"
PENALTY_HOME_CHANCE = 0.5  # a penalty shootout is treated as a coin toss when pricing


# --- live-game messages ------------------------------------------------------------------------------


def snapshot_body(fixture: FixtureState, snapshot_reason: str) -> dict:
    """The full match state: sent before the match, on every stage change, and on recovery."""
    score = total_score(fixture)
    body = {
        "snapshot_reason": snapshot_reason,
        "sport": SPORT,
        "competition": fixture.competition,
        "knockout": fixture.knockout,
        "coverage_level": fixture.coverage_level,
        "home_team": fixture.home_team,
        "away_team": fixture.away_team,
        "scheduled_start": time_text(fixture.scheduled_start),
        "weather": fixture.weather,
        "pitch_condition": fixture.pitch_condition,
    }

    if fixture.stage != "not_started":
        body["attendance"] = fixture.attendance
        body["kick_off_side"] = fixture.kick_off_side

    body["stage"] = fixture.stage

    if fixture.stage == "interrupted":
        body["interruption_reason"] = fixture.interruption_reason

    body["match_minute"] = fixture.match_minute
    body["stoppage_minute"] = fixture.stoppage_minute

    if fixture.added_minutes is not None:
        body["added_minutes"] = fixture.added_minutes

    body["score"] = score
    body["period_scores"] = copy.deepcopy(fixture.period_scores)

    if fixture.penalties_started:
        body["penalty_score"] = dict(fixture.penalty_score)

    body["stats"] = {
        "yellow_cards": dict(fixture.yellow_cards),
        "red_cards": dict(fixture.red_cards),
        "corners": dict(fixture.corners),
    }

    if fixture.coverage_level == "deep":
        deep_stats = team_stats_value(fixture)
        for stat_name in deep_stats:
            body["stats"][stat_name] = deep_stats[stat_name]

    body["scout_connected"] = fixture.scout_connected
    body["incidents"] = copy.deepcopy(fixture.incidents)

    # Example: {"snapshot_reason": "stage_change", "stage": "half_time", "score": {"home": 1, "away": 0}, ...}
    return body


def lineup_body(fixture: FixtureState) -> dict:
    """Both teams' players: the starting eleven and the substitutes."""
    # Example: {"home_players": [{"player_id": "pl-01-01", "position": "goalkeeper", "starter": True, ...}, ...], ...}
    return {
        "home_players": copy.deepcopy(fixture.squads["home"]),
        "away_players": copy.deepcopy(fixture.squads["away"]),
    }


# Which counter each counted incident type changes (a goal changes the score, which has its own value shape).
# Every other incident type changes no total and is sent as change_type "incident_added".
COUNTER_OF_INCIDENT = {
    "yellow_card": "yellow_cards",
    "red_card": "red_cards",
    "yellow_red_card": "red_cards",
    "corner": "corners",
    "shootout_scored": "penalty_score",
}


def match_clock_text(clock_seconds: int) -> str:
    """Running match time as minutes:seconds."""
    minutes = clock_seconds // 60
    seconds = clock_seconds % 60

    # Example: match_clock_text(3252) returns "54:12"
    return f"{minutes}:{seconds:02d}"


def new_incident(fixture: FixtureState, incident_type: str, side: str) -> dict:
    """Create an incident at the current moment and add it to the fixture's live incidents."""
    fixture.incident_count = fixture.incident_count + 1
    incident = {
        "incident_id": f"{fixture.fixture_id}-inc-{fixture.incident_count:04d}",
        "incident_type": incident_type,
        "side": side,
        "match_clock": match_clock_text(fixture.clock_seconds),
        "recorded_at": time_text(fixture.current_time),
    }
    fixture.incidents.append(incident)

    # Example: {"incident_id": "fixture-0001-inc-0007", "incident_type": "goal", "match_clock": "54:12", ...}
    return incident


def remove_incident(fixture: FixtureState, incident: dict) -> None:
    """Take an incident out of the live list (it was deleted)."""
    remaining = []

    for live_incident in fixture.incidents:
        if live_incident["incident_id"] != incident["incident_id"]:
            remaining.append(live_incident)

    fixture.incidents = remaining


def change_body(change_type: str, value: dict) -> dict:
    # Example: change_body("stage", {"stage": "interrupted"}) returns {"change_type": "stage", "value": {...}}
    return {"change_type": change_type, "value": value}


def clock_change_body(fixture: FixtureState) -> dict:
    value = {"match_minute": fixture.match_minute, "stoppage_minute": fixture.stoppage_minute}

    # Example: {"change_type": "match_clock", "value": {"match_minute": 54, "stoppage_minute": 0}}
    return change_body("match_clock", value)


def score_value(fixture: FixtureState) -> dict:
    score = total_score(fixture)
    # Example: {"home": 2, "away": 0, "period_scores": [{"period": 1, "home": 1, "away": 0}, ...]}
    return {"home": score["home"], "away": score["away"], "period_scores": copy.deepcopy(fixture.period_scores)}


def counter_value(fixture: FixtureState, counter_name: str) -> dict:
    """The current home/away totals of a counter: yellow_cards, red_cards, corners or penalty_score."""
    if counter_name == "yellow_cards":
        counter = fixture.yellow_cards
    elif counter_name == "red_cards":
        counter = fixture.red_cards
    elif counter_name == "corners":
        counter = fixture.corners
    else:
        counter = fixture.penalty_score

    # Example: counter_value(fixture, "corners") returns {"home": 4, "away": 2}
    return dict(counter)


def incident_change_body(fixture: FixtureState, incident: dict) -> dict:
    """The change an incident causes: the new totals of its field group, plus the incident itself.

    An incident that changes no total (a substitution, a VAR review, ...) is sent as "incident_added".
    """
    incident_type = incident["incident_type"]

    if incident_type == "goal":
        body = change_body("score", score_value(fixture))
    elif incident_type in COUNTER_OF_INCIDENT:
        counter_name = COUNTER_OF_INCIDENT[incident_type]
        body = change_body(counter_name, counter_value(fixture, counter_name))
    else:
        body = {"change_type": "incident_added"}

    body["incident"] = copy.deepcopy(incident)

    # Example: {"change_type": "corners", "value": {"home": 3, "away": 1}, "incident": {...}}
    return body


def incident_update_body(incident: dict) -> dict:
    """A correction: the same incident re-sent with details added later (the player)."""
    # Example: {"change_type": "incident_update", "incident": {"incident_id": ..., "player": {...}}}
    return {"change_type": "incident_update", "incident": copy.deepcopy(incident)}


def incident_deleted_body(fixture: FixtureState, incident: dict) -> dict:
    """An incident taken back: the deleted incident, plus the corrected totals of its field group when it
    was a counted incident (a deleted penalty_awarded changes no total, so it has no value)."""
    body = {"change_type": "incident_deleted", "deleted_incident": copy.deepcopy(incident)}
    incident_type = incident["incident_type"]

    if incident_type == "goal":
        body["value"] = score_value(fixture)
    elif incident_type in COUNTER_OF_INCIDENT:
        body["value"] = counter_value(fixture, COUNTER_OF_INCIDENT[incident_type])

    # Example: {"change_type": "incident_deleted", "deleted_incident": {...}, "value": {"home": 1, "away": 0, ...}}
    return body


def stage_change_body(stage: str, interruption_reason: str | None = None) -> dict:
    """A stage change; an interruption also says why play stopped."""
    value = {"stage": stage}

    if interruption_reason is not None:
        value["interruption_reason"] = interruption_reason

    # Example: stage_change_body("interrupted", "injury") returns {"change_type": "stage", "value": {...}}
    return change_body("stage", value)


def added_time_body(added_minutes: int) -> dict:
    # Example: added_time_body(4) returns {"change_type": "added_time", "value": {"added_minutes": 4}}
    return change_body("added_time", {"added_minutes": added_minutes})


def team_stats_value(fixture: FixtureState) -> dict:
    """The deep-coverage totals: shots, dangerous attacks and possession."""
    # Example: {"shots_on_target": {"home": 3, "away": 1}, ..., "possession": {"home": 56, "away": 44}}
    return {
        "shots_on_target": dict(fixture.shots_on_target),
        "shots_off_target": dict(fixture.shots_off_target),
        "dangerous_attacks": dict(fixture.dangerous_attacks),
        "possession": dict(fixture.possession),
    }


def team_stats_body(fixture: FixtureState) -> dict:
    # Example: {"change_type": "team_stats", "value": {"shots_on_target": {...}, ...}}
    return change_body("team_stats", team_stats_value(fixture))


def scout_connection_body(connected: bool) -> dict:
    # Example: scout_connection_body(False) returns {"change_type": "scout_connection", "value": {...: False}}
    return change_body("scout_connection", {"scout_connected": connected})


# --- live-odds messages ------------------------------------------------------------------------------


def offered_markets(fixture: FixtureState) -> list[Market]:
    """Markets the fixture still offers: every market not yet settled (to_qualify only in knockout matches)."""
    markets = []

    for market in ALL_MARKETS:
        if market.market_type == "to_qualify" and not fixture.knockout:
            continue
        if market_key(market) in fixture.settled_market_keys:
            continue
        markets.append(market)

    # Example: after the half-time settlement, every market except ht_1x2 and ht_total
    return markets


def regular_time_table(fixture: FixtureState) -> list[tuple[int, int, float]]:
    """Possible scores after 90 minutes, from the regular-time score and the minutes left."""
    score = regular_time_score(fixture)
    minutes = minutes_left_in_regular_time(fixture)
    home_expected = team_goal_rate(fixture, "home") * minutes / 90
    away_expected = team_goal_rate(fixture, "away") * minutes / 90

    # Example: at 1-0 with 30 minutes left, the table starts with (1, 0, 0.36), (1, 1, 0.12), ...
    return final_score_table(score["home"], score["away"], home_expected, away_expected)


def first_half_table(fixture: FixtureState) -> list[tuple[int, int, float]]:
    """Possible half-time scores."""
    score = first_half_score(fixture)
    minutes = minutes_left_in_first_half(fixture)
    home_expected = team_goal_rate(fixture, "home") * minutes / 90
    away_expected = team_goal_rate(fixture, "away") * minutes / 90

    # Example: at 0-0 with 10 minutes of the first half left, (0, 0, 0.75) comes first
    return final_score_table(score["home"], score["away"], home_expected, away_expected)


def qualify_chances(fixture: FixtureState) -> dict[str, float]:
    """Chance of each team going through, for to_qualify."""
    if fixture.stage in REGULAR_TIME_STAGES:
        # A draw after 90 minutes goes to extra time, which starts at 0-0 for this purpose.
        minutes = minutes_left_in_extra_time(fixture)
        home_expected = team_goal_rate(fixture, "home") * minutes / 90
        away_expected = team_goal_rate(fixture, "away") * minutes / 90
        extra_time_table = final_score_table(0, 0, home_expected, away_expected)
        home_chance_after_draw = to_qualify_chances(extra_time_table, PENALTY_HOME_CHANCE)["home"]
        chances = to_qualify_chances(regular_time_table(fixture), home_chance_after_draw)

    elif fixture.stage in EXTRA_TIME_STAGES:
        score = total_score(fixture)
        minutes = minutes_left_in_extra_time(fixture)
        home_expected = team_goal_rate(fixture, "home") * minutes / 90
        away_expected = team_goal_rate(fixture, "away") * minutes / 90
        table = final_score_table(score["home"], score["away"], home_expected, away_expected)
        chances = to_qualify_chances(table, PENALTY_HOME_CHANCE)

    else:
        chances = {"home": PENALTY_HOME_CHANCE, "away": 1.0 - PENALTY_HOME_CHANCE}

    # Example: {"home": 0.62, "away": 0.38}
    return chances


def odds_change_body(fixture: FixtureState, closing_scopes: tuple[str, ...] = ()) -> dict:
    """All markets the fixture offers, with prices and a status.

    A market whose scope is in closing_scopes is "closed" (its result is known and a settlement follows).
    Otherwise it is "suspended" while bets are stopped or when its outcome is already certain, and
    "active" when it can be bet on.
    """
    regular_table = regular_time_table(fixture)
    half_table = first_half_table(fixture)
    markets = []

    for market in offered_markets(fixture):
        if market.market_type == "to_qualify":
            chances = qualify_chances(fixture)
        elif market.scope == "first_half":
            chances = market_chances(market, half_table)
        else:
            chances = market_chances(market, regular_table)

        if market.scope in closing_scopes:
            status = "closed"
        elif not fixture.markets_open:
            status = "suspended"
        elif is_decided(chances):
            status = "suspended"
        else:
            status = "active"

        this_market_id = market_id(fixture.fixture_id, market)
        outcomes = []

        for outcome in OUTCOMES[market.market_type]:
            outcomes.append(
                {
                    "outcome_id": this_market_id + "-" + outcome,
                    "outcome": outcome,
                    "price": price_from_chance(chances[outcome]),
                }
            )

        markets.append(
            {
                "market_id": this_market_id,
                "market_type": market.market_type,
                "specifiers": specifiers_of(market),
                "market_status": status,
                "outcomes": outcomes,
            }
        )

    # Example: {"markets": [{"market_id": "fx-...-1x2", "market_status": "active", "outcomes": [...]}, ...]}
    return {"markets": markets}


def bet_stop_body(reason: str) -> dict:
    # Example: bet_stop_body("goal") returns {"reason": "goal", "market_group": "all"}
    return {"reason": reason, "market_group": "all"}


def outcome_result(fixture: FixtureState, market: Market, outcome: str) -> str:
    """Won or lost (or void for draw no bet) from the score that counts for the market."""
    if market.market_type == "to_qualify":
        if outcome == fixture.qualified_side:
            result = "won"
        else:
            result = "lost"
    else:
        if market.scope == "first_half":
            score = first_half_score(fixture)
        else:
            score = regular_time_score(fixture)
        result = settle_outcome(market.market_type, market.line, outcome, score["home"], score["away"])

    # Example: "over" of total 2.5 after a 2-1 regular-time score returns "won"
    return result


def settlement_body(fixture: FixtureState, settlement_scope: str, scopes: tuple[str, ...]) -> dict:
    """Settle every offered market whose scope is in `scopes`, and remember them as settled.

    For settlement_scope "abandoned", every outcome is void.
    """
    markets = []

    for market in offered_markets(fixture):
        if market.scope not in scopes:
            continue

        this_market_id = market_id(fixture.fixture_id, market)
        outcomes = []

        for outcome in OUTCOMES[market.market_type]:
            if settlement_scope == "abandoned":
                result = "void"
            else:
                result = outcome_result(fixture, market, outcome)
            outcomes.append({"outcome_id": this_market_id + "-" + outcome, "outcome": outcome, "result": result})

        markets.append(
            {
                "market_id": this_market_id,
                "market_type": market.market_type,
                "specifiers": specifiers_of(market),
                "outcomes": outcomes,
            }
        )
        fixture.settled_market_keys.add(market_key(market))

    # Example: {"settlement_scope": "half_time", "markets": [{"market_id": "fx-...-ht_1x2", ...}, ...]}
    return {"settlement_scope": settlement_scope, "markets": markets}


def time_text(moment) -> str:
    """ISO-8601 UTC text with milliseconds."""
    # Example: time_text(datetime(2026, 1, 1, 15, 0, tzinfo=timezone.utc)) returns "2026-01-01T15:00:00.000Z"
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")
