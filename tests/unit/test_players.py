"""Unit tests for producer/players.py: squads, the players on the pitch and substitutions."""

from __future__ import annotations

from random import Random

from producer.players import (
    booked_players_on_pitch,
    bring_back,
    choose_card_player,
    create_squad,
    send_off,
    shootout_taker,
    substitute,
)
from producer.simulator import SimulationSettings, create_fixtures
from tests.helpers import START_TIME


def new_fixture():
    """One fixture with its lineups ready, as create_fixtures builds it."""
    return create_fixtures(1, START_TIME, Random(1), SimulationSettings())[0]


def ids_of(players: list[dict]) -> list[str]:
    ids = []
    for player in players:
        ids.append(player["player_id"])
    return ids


def test_squad_has_eleven_starters_and_seven_substitutes():
    squad = create_squad("Harbour City", 3)
    starters = []
    for player in squad:
        if player["starter"]:
            starters.append(player)

    assert len(squad) == 18
    assert len(starters) == 11
    assert starters[0]["position"] == "goalkeeper"
    assert starters[0]["shirt_number"] == 1

    goalkeepers = 0
    for player in starters:
        if player["position"] == "goalkeeper":
            goalkeepers = goalkeepers + 1
    assert goalkeepers == 1


def test_shirt_numbers_and_player_ids_are_unique_within_a_squad():
    squad = create_squad("Harbour City", 3)
    shirt_numbers = set()
    player_ids = set()

    for player in squad:
        shirt_numbers.add(player["shirt_number"])
        player_ids.add(player["player_id"])
        assert player["player_id"] == f"pl-03-{player['shirt_number']:02d}"

    assert len(shirt_numbers) == 18
    assert len(player_ids) == 18


def test_the_same_team_always_has_the_same_players():
    """A stable squad gives the lakehouse a stable player dimension across runs and seeds."""
    assert create_squad("Harbour City", 3) == create_squad("Harbour City", 3)
    assert ids_of(create_squad("Harbour City", 3)) != ids_of(create_squad("Riverside Town", 5))


def test_lineups_start_with_the_starters_on_the_pitch():
    fixture = new_fixture()
    for side in ("home", "away"):
        assert len(fixture.on_pitch[side]) == 11
        assert len(fixture.bench[side]) == 7
        assert fixture.booked[side] == []


def test_substitution_swaps_a_player_of_the_same_position():
    fixture = new_fixture()
    players = substitute(Random(3), fixture, "home")

    assert players is not None
    player_out, player_in = players
    assert player_out["position"] == player_in["position"]
    assert player_out["player_id"] not in ids_of(fixture.on_pitch["home"])
    assert player_in["player_id"] in ids_of(fixture.on_pitch["home"])
    assert player_in["player_id"] not in ids_of(fixture.bench["home"])
    assert len(fixture.on_pitch["home"]) == 11


def test_no_substitution_when_the_outfield_bench_is_empty():
    fixture = new_fixture()
    rng = Random(3)

    for _ in range(6):
        substitute(rng, fixture, "away")

    assert substitute(rng, fixture, "away") is None
    assert ids_of(fixture.bench["away"]) == [fixture.squads["away"][11]["player_id"]]  # only the spare keeper


def test_a_sent_off_player_leaves_the_pitch_and_can_come_back_after_var():
    fixture = new_fixture()
    player = fixture.on_pitch["home"][4]

    send_off(fixture, "home", player)
    assert player["player_id"] not in ids_of(fixture.on_pitch["home"])
    assert len(fixture.on_pitch["home"]) == 10

    bring_back(fixture, "home", player)
    assert player["player_id"] in ids_of(fixture.on_pitch["home"])


def test_a_booked_player_does_not_get_a_second_plain_yellow():
    fixture = new_fixture()
    for player in fixture.on_pitch["home"]:
        fixture.booked["home"].append(player["player_id"])

    assert choose_card_player(Random(1), fixture, "home") is None
    assert len(booked_players_on_pitch(fixture, "home")) == 11


def test_shootout_takers_start_with_the_forwards_and_end_with_the_keeper():
    fixture = new_fixture()
    assert shootout_taker(fixture, "home", 1)["position"] == "forward"
    assert shootout_taker(fixture, "home", 11)["position"] == "goalkeeper"
    assert shootout_taker(fixture, "home", 12) == shootout_taker(fixture, "home", 1)
