"""Unit tests for the match details of the feed: lineups, players, substitutions, VAR, penalties, added time,
interruptions, match context, coverage, the deep-coverage events and pitch positions."""

from __future__ import annotations

from datetime import datetime

from producer import simulator
from producer.fixture import DEEP_STATS
from producer.simulator import SimulationSettings
from tests.helpers import (
    full_states,
    is_fixture_key,
    is_update,
    make_records,
    payloads_of,
    play_one_match,
    reason_of_stop,
    records_for_fixture,
)

SETTINGS = SimulationSettings(knockout_rate=0.5, interruption_rate=1.0, deep_coverage_rate=0.5, delay_rate=0.0)
RECORDS = make_records(fixture_count=8, seed=21, settings=SETTINGS)
DEEP_ONLY_TYPES = (
    "attack",
    "dangerous_attack",
    "ball_safe",
    "shot_on_target",
    "shot_off_target",
    "woodwork",
    "shot_blocked",
    "free_kick",
    "goal_kick",
    "throw_in",
    "offside",
    "injury",
)


def event_time(payload: dict) -> datetime:
    return datetime.fromisoformat(payload["provider_event_time"].replace("Z", "+00:00"))


def matches(records) -> list[list[dict]]:
    """The payloads of each fixture, in order."""
    fixture_ids = []
    for record in records:
        if is_fixture_key(record.key) and record.key not in fixture_ids:
            fixture_ids.append(record.key)

    result = []
    for fixture_id in fixture_ids:
        result.append(payloads_of(records_for_fixture(records, fixture_id)))
    return result


def lineup_of(payloads: list[dict]) -> dict:
    for payload in payloads:
        if payload["message_type"] == "lineup":
            return payload
    raise AssertionError("no lineup")


def side_of_player(lineup: dict) -> dict[str, str]:
    """player_id -> "home" or "away"."""
    sides = {}
    for player in lineup["home_players"]:
        sides[player["player_id"]] = "home"
    for player in lineup["away_players"]:
        sides[player["player_id"]] = "away"
    return sides


def incidents_sent(payloads: list[dict]) -> list[dict]:
    """Every incident as it was sent in deltas and corrections: new, corrected or deleted."""
    incidents = []
    for payload in payloads:
        if payload["message_type"] != "match_update" or payload["feed_type"] == "full":
            continue
        for incident in payload.get("incidents", []):
            incidents.append(incident)
        for incident in payload.get("deleted_incidents", []):
            incidents.append(incident)
    return incidents


def deltas_with(payloads: list[dict], incident_type: str) -> list[tuple[int, dict]]:
    """(index, incident) for every incident of a type sent in a delta."""
    found = []
    for index in range(len(payloads)):
        payload = payloads[index]
        if not is_update(payload, "delta"):
            continue
        for incident in payload.get("incidents", []):
            if incident["incident_type"] == incident_type:
                found.append((index, incident))
    return found


def last_odds_index_before(payloads: list[dict], index: int) -> int:
    for earlier_index in range(index - 1, -1, -1):
        if payloads[earlier_index]["event_type"] == "liveodds":
            return earlier_index
    raise AssertionError("no odds message before index " + str(index))


def final_state(payloads: list[dict]) -> dict:
    return full_states(payloads)[-1]


# ---------- lineups and players ----------


def test_lineup_follows_the_pre_match_full_update():
    for payloads in matches(RECORDS):
        assert payloads[0]["update_reason"] == "pre_match"
        assert payloads[1]["message_type"] == "lineup"
        assert len(payloads[1]["home_players"]) == 18
        assert len(payloads[1]["away_players"]) == 18


def test_every_player_in_an_incident_is_in_the_lineup_of_his_team():
    """The player dimension joins: every player_id is in the lineup. An own goal's player is from the other team."""
    players_checked = 0

    for payloads in matches(RECORDS):
        sides = side_of_player(lineup_of(payloads))

        for incident in incidents_sent(payloads):
            for field_name in ("player", "assist", "player_out", "player_in"):
                if field_name not in incident:
                    continue
                player_side = sides[incident[field_name]["player_id"]]

                if incident.get("goal_type") == "own_goal" and field_name == "player":
                    assert player_side != incident["side"]
                else:
                    assert player_side == incident["side"]
                players_checked = players_checked + 1

    assert players_checked > 100


def test_substitutions_bring_on_bench_players_for_players_on_the_pitch():
    substitutions_checked = 0

    for payloads in matches(RECORDS):
        lineup = lineup_of(payloads)
        on_pitch = set()
        used_substitutes = set()
        count_per_side = {"home": 0, "away": 0}

        for player in lineup["home_players"] + lineup["away_players"]:
            if player["starter"]:
                on_pitch.add(player["player_id"])

        for incident in incidents_sent(payloads):
            if incident["incident_type"] != "substitution":
                continue
            player_out = incident["player_out"]["player_id"]
            player_in = incident["player_in"]["player_id"]

            assert player_out in on_pitch
            assert player_in not in on_pitch
            assert player_in not in used_substitutes

            on_pitch.remove(player_out)
            on_pitch.add(player_in)
            used_substitutes.add(player_in)
            count_per_side[incident["side"]] = count_per_side[incident["side"]] + 1
            substitutions_checked = substitutions_checked + 1

        for side in ("home", "away"):
            assert count_per_side[side] <= 6  # 5 in regular time, 1 more in extra time

    assert substitutions_checked > 30


def test_goal_corrections_carry_the_goal_type_and_a_different_assisting_player():
    goals_checked = 0

    for payloads in matches(RECORDS):
        for payload in payloads:
            if not is_update(payload, "delta_update") or "incidents" not in payload:
                continue
            goal = payload["incidents"][0]
            if goal["incident_type"] != "goal":
                continue
            assert goal["goal_type"] in ("shot", "header", "free_kick", "own_goal")

            if "assist" in goal:
                assert goal["assist"]["player_id"] != goal["player"]["player_id"]
                assert goal["goal_type"] != "own_goal"
            goals_checked = goals_checked + 1

    assert goals_checked > 10


# ---------- VAR, penalties and red cards ----------


def test_every_var_decision_follows_a_review_of_the_same_incident():
    decisions_checked = 0

    for payloads in matches(RECORDS):
        reviewed_ids = set()

        for incident in incidents_sent(payloads):
            if incident["incident_type"] == "var_review":
                reviewed_ids.add(incident["reviewed_incident_id"])

            if incident["incident_type"] == "var_decision":
                assert incident["reviewed_incident_id"] in reviewed_ids
                decisions_checked = decisions_checked + 1

    assert decisions_checked > 0


def test_a_match_without_a_video_referee_has_no_var_incidents():
    settings = SimulationSettings(var_rate=0.0, goal_cancel_rate=1.0)
    records = make_records(fixture_count=4, seed=5, settings=settings)

    for payloads in matches(records):
        assert payloads[0]["header"]["var_available"] is False
        for incident in incidents_sent(payloads):
            assert incident["incident_type"] not in ("var_review", "var_decision")

    for record in records:
        assert "goal_cancelled" not in record.faults


def play_with_many_events(seed: int, monkeypatch) -> list[dict]:
    """A match with many penalties, cards and VAR reviews, so the rare flows happen in every test run."""
    monkeypatch.setattr(simulator, "PENALTIES_PER_TEAM", 1.5)
    monkeypatch.setattr(simulator, "PENALTY_VAR_CHANCE", 0.5)
    monkeypatch.setattr(simulator, "RED_CARDS_PER_TEAM", 1.0)
    monkeypatch.setattr(simulator, "RED_CARD_VAR_CHANCE", 0.5)
    monkeypatch.setattr(simulator, "YELLOW_CARDS_PER_TEAM", 5.0)
    settings = SimulationSettings(knockout_rate=0.0, var_rate=1.0, deep_coverage_rate=0.5)
    return payloads_of(play_one_match(settings, seed=seed))


def test_overturned_decision_deletes_the_reviewed_incident_and_confirmed_keeps_it(monkeypatch):
    overturned = 0
    confirmed = 0

    for seed in (1, 2, 3):
        payloads = play_with_many_events(seed, monkeypatch)
        live_ids = set()
        for incident in final_state(payloads)["incidents"]:
            live_ids.add(incident["incident_id"])

        for index, decision in deltas_with(payloads, "var_decision"):
            reviewed_id = decision["reviewed_incident_id"]

            if decision["var_outcome"] == "overturned":
                deletion = payloads[index + 1]
                assert is_update(deletion, "delta_update")
                assert deletion["deleted_incidents"][0]["incident_id"] == reviewed_id
                assert reviewed_id not in live_ids
                overturned = overturned + 1
            else:
                assert reviewed_id in live_ids
                confirmed = confirmed + 1

    assert overturned > 0
    assert confirmed > 0


def test_a_penalty_stops_bets_and_ends_in_a_goal_a_miss_or_a_var_overturn(monkeypatch):
    penalties_checked = 0
    endings = set()

    for seed in (1, 2, 3):
        payloads = play_with_many_events(seed, monkeypatch)

        for index, penalty in deltas_with(payloads, "penalty_awarded"):
            stop_index = last_odds_index_before(payloads, index)
            assert payloads[stop_index]["message_type"] == "bet_stop"
            assert reason_of_stop(payloads, stop_index) == "penalty"

            ending = None
            for later in payloads[index + 1 :]:
                if later["message_type"] != "match_update" or later["feed_type"] == "full":
                    continue
                for deleted in later.get("deleted_incidents", []):
                    if deleted["incident_id"] == penalty["incident_id"]:
                        ending = "overturned"
                for incident in later.get("incidents", []):
                    if incident["side"] != penalty["side"]:
                        continue
                    if incident.get("goal_type") == "penalty":
                        ending = "scored"
                    elif incident["incident_type"] == "penalty_missed":
                        ending = "missed"
                if ending is not None:
                    break

            assert ending is not None
            endings.add(ending)
            penalties_checked = penalties_checked + 1

    assert penalties_checked > 5
    assert "scored" in endings


def test_a_second_yellow_goes_to_a_player_who_already_has_a_yellow(monkeypatch):
    second_yellows = 0

    for seed in (1, 2, 3, 4):
        payloads = play_with_many_events(seed, monkeypatch)
        yellow_card_players = set()

        for incident in incidents_sent(payloads):
            if incident["incident_type"] == "yellow_card" and "player" in incident:
                yellow_card_players.add(incident["player"]["player_id"])

        for incident in final_state(payloads)["incidents"]:
            if incident["incident_type"] == "yellow_red_card":
                assert incident["player"]["player_id"] in yellow_card_players
                second_yellows = second_yellows + 1

    assert second_yellows > 0


# ---------- shootout and kick-offs ----------


def test_every_shootout_kick_is_an_incident_with_its_taker():
    settings = SimulationSettings(knockout_rate=1.0, delay_rate=0.0)
    payloads = payloads_of(play_one_match(settings, seed=7, home_goal_rate=0.0, away_goal_rate=0.0))
    final = final_state(payloads)
    kicks = []
    scored = {"home": 0, "away": 0}

    for incident in final["incidents"]:
        if incident["incident_type"] in ("shootout_scored", "shootout_missed"):
            kicks.append(incident)
            assert "player" in incident
            if incident["incident_type"] == "shootout_scored":
                scored[incident["side"]] = scored[incident["side"]] + 1

    assert final["header"]["stage"] == "ended_after_penalties"
    assert scored == final["penalty_score"]
    assert len(kicks) >= 6

    for index in range(len(kicks)):
        if index % 2 == 0:
            assert kicks[index]["side"] == "home"
        else:
            assert kicks[index]["side"] == "away"


def test_every_period_starts_with_a_kick_off_by_alternating_teams():
    for payloads in matches(RECORDS):
        kick_offs = deltas_with(payloads, "kick_off")
        kick_off_side = final_state(payloads)["match_info"]["kick_off_side"]
        assert len(kick_offs) in (2, 4)

        for number in range(len(kick_offs)):
            index, incident = kick_offs[number]
            assert is_update(payloads[index - 1], "full")
            assert payloads[index - 1]["update_reason"] == "stage_change"
            if number % 2 == 0:
                assert incident["side"] == kick_off_side
            else:
                assert incident["side"] != kick_off_side


# ---------- added time and interruptions ----------


def test_added_time_is_announced_at_the_end_of_the_period_and_played():
    announcements_checked = 0

    for payloads in matches(RECORDS):
        announced = None

        for payload in payloads:
            if payload["message_type"] != "match_update":
                continue
            clock = payload["header"]["match_clock"]

            if payload["feed_type"] == "delta" and "added_minutes" in clock and announced is None:
                assert clock["match_minute"] in (45, 90, 105, 120)
                assert clock["stoppage_minute"] == 0
                announced = clock["added_minutes"]

            if payload["feed_type"] == "full" and payload["update_reason"] == "stage_change" and announced is not None:
                assert clock["stoppage_minute"] == announced
                assert "added_minutes" not in clock
                announced = None
                announcements_checked = announcements_checked + 1

    assert announcements_checked > 10


def test_an_interruption_stops_bets_then_play_goes_on_with_the_clock_where_it_was():
    interruptions_checked = 0

    for payloads in matches(RECORDS):
        for index in range(len(payloads)):
            payload = payloads[index]
            if not is_update(payload, "delta") or payload["header"]["stage"] != "interrupted":
                continue

            stop_index = last_odds_index_before(payloads, index)
            assert payloads[stop_index]["message_type"] == "bet_stop"
            assert reason_of_stop(payloads, stop_index) == "match_interrupted"
            assert payload["header"]["match_clock"]["running"] is False

            resumed = payloads[index + 1]
            if is_update(resumed, "full"):
                assert resumed["header"]["stage"] == "abandoned"  # the weather stopped the match for good
                continue

            assert resumed["header"]["stage"] in ("first_half", "second_half")
            assert resumed["header"]["match_clock"]["match_time"] == payload["header"]["match_clock"]["match_time"]
            seconds_stopped = (event_time(resumed) - event_time(payload)).total_seconds()
            assert 119 <= seconds_stopped <= 361
            assert payloads[index + 2]["message_type"] == "odds_change"
            interruptions_checked = interruptions_checked + 1

    assert interruptions_checked > 3


# ---------- match context and coverage ----------


def test_match_context_is_known_before_kick_off_and_attendance_from_kick_off():
    for payloads in matches(RECORDS):
        states = full_states(payloads)
        pre_match = states[0]["match_info"]
        assert "weather" in pre_match
        assert "pitch_condition" in pre_match
        assert "attendance" not in pre_match
        assert "kick_off_side" not in pre_match

        for state in states[1:]:
            assert state["match_info"]["attendance"] == states[1]["match_info"]["attendance"]
            assert state["match_info"]["kick_off_side"] == states[1]["match_info"]["kick_off_side"]
            assert state["match_info"]["weather"] == pre_match["weather"]


def test_coverage_header_stays_the_same_and_is_confirmed_from_kick_off():
    for payloads in matches(RECORDS):
        first_header = payloads[0]["header"]

        for payload in payloads:
            if payload["message_type"] != "match_update":
                continue
            header = payload["header"]
            for field_name in ("coverage_level", "covered_from", "expected_latency", "var_available"):
                assert header[field_name] == first_header[field_name]
            if header["stage"] != "not_started":
                assert header["coverage_status"] == "confirmed"

        if first_header["coverage_level"] == "deep":
            assert first_header["covered_from"] == "venue"


def test_only_deep_coverage_matches_send_deep_events_statistics_and_positions():
    deep_matches = 0
    basic_matches = 0

    for payloads in matches(RECORDS):
        final = final_state(payloads)
        possession_updates = 0
        incidents = incidents_sent(payloads)

        for payload in payloads:
            if is_update(payload, "delta") and "possession" in payload.get("stats", {}):
                possession_updates = possession_updates + 1
                possession = payload["stats"]["possession"]
                assert possession["home"] + possession["away"] == 100

        if final["header"]["coverage_level"] == "basic":
            assert possession_updates == 0
            assert set(final["stats"].keys()) == {"yellow_cards", "red_cards", "corners", "penalties"}
            for incident in incidents:
                assert incident["incident_type"] not in DEEP_ONLY_TYPES
                assert "position" not in incident
            basic_matches = basic_matches + 1
            continue

        assert possession_updates > 80  # one per minute of play
        sent_types = set()
        for incident in incidents:
            sent_types.add(incident["incident_type"])
        for incident_type in ("attack", "dangerous_attack", "ball_safe", "throw_in", "goal_kick", "free_kick"):
            assert incident_type in sent_types
        deep_matches = deep_matches + 1

    assert deep_matches > 0
    assert basic_matches > 0


def test_deep_statistics_count_the_incidents():
    """Every deep statistic is the count of its incidents; a shot on target is a save for the other keeper."""
    counted = {
        "attacks": ("attack",),
        "dangerous_attacks": ("dangerous_attack",),
        "shots_on_target": ("shot_on_target", "goal"),
        "shots_off_target": ("shot_off_target", "woodwork", "penalty_missed"),
        "shots_blocked": ("shot_blocked",),
        "free_kicks": ("free_kick",),
        "goal_kicks": ("goal_kick",),
        "throw_ins": ("throw_in",),
        "offsides": ("offside",),
        "injuries": ("injury",),
    }
    deep_checked = 0

    for payloads in matches(RECORDS):
        final = final_state(payloads)
        if final["header"]["coverage_level"] != "deep":
            continue

        counts = {}
        for incident in final["incidents"]:
            key = incident["incident_type"] + "-" + incident["side"]
            counts[key] = counts.get(key, 0) + 1

        for side in ("home", "away"):
            if side == "home":
                other = "away"
            else:
                other = "home"

            for stat_name in counted:
                total = 0
                for incident_type in counted[stat_name]:
                    total = total + counts.get(incident_type + "-" + side, 0)
                assert final["stats"][stat_name][side] == total, stat_name
            assert final["stats"]["goalkeeper_saves"][side] == counts.get("shot_on_target-" + other, 0)

        for stat_name in DEEP_STATS:
            assert stat_name in final["stats"]
        deep_checked = deep_checked + 1

    assert deep_checked > 0


def test_positions_are_on_the_attacking_side_of_the_pitch():
    positions_checked = 0

    for payloads in matches(RECORDS):
        for incident in incidents_sent(payloads):
            if "position" not in incident:
                continue
            x = incident["position"]["x"]
            y = incident["position"]["y"]
            assert 0 <= y <= 100

            if incident["incident_type"] == "corner":
                assert y in (0, 100)
            if incident["incident_type"] == "free_kick":
                continue  # a free kick can be anywhere in the opponent's two thirds
            if incident["side"] == "home":
                assert x >= 50
            else:
                assert x <= 50
            positions_checked = positions_checked + 1

    assert positions_checked > 50
