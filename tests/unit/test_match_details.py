"""Unit tests for the match details of the feed: lineups, players, substitutions, VAR, penalties, added time,
interruptions, match context and deep coverage."""

from __future__ import annotations

from datetime import datetime

from producer import simulator
from producer.simulator import SimulationSettings
from tests.helpers import make_records, payloads_of, payloads_of_type, play_one_match, records_for_fixture

SETTINGS = SimulationSettings(knockout_rate=0.5, interruption_rate=1.0, deep_coverage_rate=0.5)
RECORDS = make_records(fixture_count=8, seed=21, settings=SETTINGS)


def event_time(payload: dict) -> datetime:
    return datetime.fromisoformat(payload["provider_event_time"].replace("Z", "+00:00"))


def fixture_ids_of(records) -> list[str]:
    ids = []
    for record in records:
        if record.key not in ids:
            ids.append(record.key)
    return ids


def matches(records) -> list[list[dict]]:
    """The payloads of each fixture, in order."""
    result = []
    for fixture_id in fixture_ids_of(records):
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
    """Every incident as it was sent: new, corrected or deleted."""
    incidents = []
    for payload in payloads:
        if payload["message_type"] != "match_change":
            continue
        if "incident" in payload:
            incidents.append(payload["incident"])
        if "deleted_incident" in payload:
            incidents.append(payload["deleted_incident"])
    return incidents


def last_odds_message_before(payloads: list[dict], index: int) -> dict:
    for earlier_index in range(index - 1, -1, -1):
        if payloads[earlier_index]["event_type"] == "liveodds":
            return payloads[earlier_index]
    raise AssertionError("no odds message before index " + str(index))


def final_snapshot(payloads: list[dict]) -> dict:
    return payloads_of_type_in(payloads, "match_snapshot")[-1]


def payloads_of_type_in(payloads: list[dict], message_type: str) -> list[dict]:
    result = []
    for payload in payloads:
        if payload["message_type"] == message_type:
            result.append(payload)
    return result


# ---------- lineups and players ----------


def test_lineup_follows_the_pre_match_snapshot():
    for payloads in matches(RECORDS):
        assert payloads[0]["snapshot_reason"] == "pre_match"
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

    for payload in payloads_of_type(RECORDS, "match_change"):
        if payload["change_type"] != "incident_update" or payload["incident"]["incident_type"] != "goal":
            continue
        goal = payload["incident"]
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
        incidents = incidents_sent(payloads)

        for index in range(len(incidents)):
            incident = incidents[index]
            if incident["incident_type"] == "var_review":
                reviewed_ids.add(incident["reviewed_incident_id"])

            if incident["incident_type"] == "var_decision":
                assert incident["reviewed_incident_id"] in reviewed_ids
                decisions_checked = decisions_checked + 1

    assert decisions_checked > 0


def play_with_many_events(seed: int, monkeypatch) -> list[dict]:
    """A match with many penalties, cards and VAR reviews, so the rare flows happen in every test run."""
    monkeypatch.setattr(simulator, "PENALTIES_PER_TEAM", 1.5)
    monkeypatch.setattr(simulator, "PENALTY_VAR_CHANCE", 0.5)
    monkeypatch.setattr(simulator, "RED_CARDS_PER_TEAM", 1.0)
    monkeypatch.setattr(simulator, "RED_CARD_VAR_CHANCE", 0.5)
    monkeypatch.setattr(simulator, "YELLOW_CARDS_PER_TEAM", 5.0)
    return payloads_of(play_one_match(SimulationSettings(knockout_rate=0.0), seed=seed))


def test_overturned_decision_deletes_the_reviewed_incident_and_confirmed_keeps_it(monkeypatch):
    overturned = 0
    confirmed = 0

    for seed in (1, 2, 3):
        payloads = play_with_many_events(seed, monkeypatch)
        live_ids = set()
        for incident in final_snapshot(payloads)["incidents"]:
            live_ids.add(incident["incident_id"])

        for index in range(len(payloads)):
            payload = payloads[index]
            if payload["message_type"] != "match_change" or "incident" not in payload:
                continue
            if payload["incident"]["incident_type"] != "var_decision":
                continue

            reviewed_id = payload["incident"]["reviewed_incident_id"]
            if payload["incident"]["var_outcome"] == "overturned":
                deletion = payloads[index + 1]
                assert deletion["change_type"] == "incident_deleted"
                assert deletion["deleted_incident"]["incident_id"] == reviewed_id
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

        for index in range(len(payloads)):
            payload = payloads[index]
            if payload["message_type"] != "match_change" or "incident" not in payload:
                continue
            penalty = payload["incident"]
            if penalty["incident_type"] != "penalty_awarded":
                continue

            bet_stop = last_odds_message_before(payloads, index)
            assert bet_stop["message_type"] == "bet_stop"
            assert bet_stop["reason"] == "penalty"

            ending = None
            for later in payloads[index + 1 :]:
                if later["message_type"] != "match_change":
                    continue
                if "deleted_incident" in later and later["deleted_incident"]["incident_id"] == penalty["incident_id"]:
                    ending = "overturned"
                elif "incident" in later and later["incident"]["side"] == penalty["side"]:
                    if later["incident"].get("goal_type") == "penalty":
                        ending = "scored"
                    elif later["incident"]["incident_type"] == "penalty_missed":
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

        for incident in final_snapshot(payloads)["incidents"]:
            if incident["incident_type"] == "yellow_red_card":
                assert incident["player"]["player_id"] in yellow_card_players
                second_yellows = second_yellows + 1

    assert second_yellows > 0


# ---------- shootout ----------


def test_every_shootout_kick_is_an_incident_with_its_taker():
    settings = SimulationSettings(knockout_rate=1.0)
    payloads = payloads_of(play_one_match(settings, seed=7, home_goal_rate=0.0, away_goal_rate=0.0))
    final = final_snapshot(payloads)
    kicks = []
    scored = {"home": 0, "away": 0}

    for incident in final["incidents"]:
        if incident["incident_type"] in ("shootout_scored", "shootout_missed"):
            kicks.append(incident)
            assert "player" in incident
            if incident["incident_type"] == "shootout_scored":
                scored[incident["side"]] = scored[incident["side"]] + 1

    assert final["stage"] == "ended_after_penalties"
    assert scored == final["penalty_score"]
    assert len(kicks) >= 6

    for index in range(len(kicks)):
        if index % 2 == 0:
            assert kicks[index]["side"] == "home"
        else:
            assert kicks[index]["side"] == "away"


# ---------- added time and interruptions ----------


def test_added_time_is_announced_at_the_end_of_the_period_and_played():
    announcements_checked = 0

    for payloads in matches(RECORDS):
        for index in range(len(payloads)):
            payload = payloads[index]
            if payload["message_type"] != "match_change" or payload["change_type"] != "added_time":
                continue

            clock = payloads[index - 1]
            assert clock["change_type"] == "match_clock"
            assert clock["value"]["match_minute"] in (45, 90, 105, 120)
            assert clock["value"]["stoppage_minute"] == 0

            next_stage_snapshot = None
            for later in payloads[index + 1 :]:
                if later["message_type"] == "match_snapshot" and later["snapshot_reason"] == "stage_change":
                    next_stage_snapshot = later
                    break
            assert next_stage_snapshot["stoppage_minute"] == payload["value"]["added_minutes"]
            announcements_checked = announcements_checked + 1

    assert announcements_checked > 10


def test_an_interruption_stops_bets_then_play_goes_on_with_the_clock_where_it_was():
    interruptions_checked = 0

    for payloads in matches(RECORDS):
        for index in range(len(payloads)):
            payload = payloads[index]
            is_stage = payload["message_type"] == "match_change" and payload["change_type"] == "stage"
            if not is_stage or payload["value"]["stage"] != "interrupted":
                continue

            bet_stop = last_odds_message_before(payloads, index)
            assert bet_stop["message_type"] == "bet_stop"
            assert bet_stop["reason"] == "match_interrupted"

            resumed = payloads[index + 1]
            if resumed["message_type"] == "match_snapshot":
                assert resumed["stage"] == "abandoned"  # the weather stopped the match for good
                continue

            assert resumed["change_type"] == "stage"
            assert resumed["value"]["stage"] in ("first_half", "second_half")
            seconds_stopped = (event_time(resumed) - event_time(payload)).total_seconds()
            assert 119 <= seconds_stopped <= 361
            assert payloads[index + 2]["message_type"] == "odds_change"
            interruptions_checked = interruptions_checked + 1

    assert interruptions_checked > 3


# ---------- match context and coverage ----------


def test_match_context_is_known_before_kick_off_and_attendance_from_kick_off():
    for payloads in matches(RECORDS):
        snapshots = payloads_of_type_in(payloads, "match_snapshot")
        pre_match = snapshots[0]
        assert "weather" in pre_match
        assert "pitch_condition" in pre_match
        assert "attendance" not in pre_match
        assert "kick_off_side" not in pre_match

        for snapshot in snapshots[1:]:
            assert snapshot["attendance"] == snapshots[1]["attendance"]
            assert snapshot["kick_off_side"] == snapshots[1]["kick_off_side"]
            assert snapshot["weather"] == pre_match["weather"]


def test_only_deep_coverage_matches_send_shots_and_possession():
    deep_matches = 0
    basic_matches = 0

    for payloads in matches(RECORDS):
        final = final_snapshot(payloads)
        team_stats = []
        for payload in payloads_of_type_in(payloads, "match_change"):
            if payload["change_type"] == "team_stats":
                team_stats.append(payload)

        if final["coverage_level"] == "basic":
            assert team_stats == []
            assert set(final["stats"].keys()) == {"yellow_cards", "red_cards", "corners"}
            basic_matches = basic_matches + 1
            continue

        assert len(team_stats) > 80  # one per minute of play
        for payload in team_stats:
            possession = payload["value"]["possession"]
            assert possession["home"] + possession["away"] == 100
        for side in ("home", "away"):
            assert final["stats"]["shots_on_target"][side] >= final["score"][side]
        deep_matches = deep_matches + 1

    assert deep_matches > 0
    assert basic_matches > 0
