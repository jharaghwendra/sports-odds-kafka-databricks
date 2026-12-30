"""Synthetic squads and the players on the pitch: who scores, who is booked, who comes on.

Each team has a fixed squad of 18 synthetic players (11 starters, 7 substitutes). The squad is built from
the team name, so the same team always has the same players and player_ids, in every run. That gives the
lakehouse a stable player dimension.

A player is a dict: {"player_id", "name", "shirt_number", "position", "starter"}.
"""

from __future__ import annotations

from random import Random

from producer.fixture import FixtureState

FIRST_NAMES = ("Leo", "Sam", "Ben", "Dan", "Tom", "Max", "Ivo", "Joel", "Luca", "Noah", "Eli", "Omar", "Finn", "Raf")
LAST_NAMES = ("Marsh", "Keller", "Okafor", "Ruiz", "Varga", "Petrak", "Brandt", "Novak", "Hale", "Moreau", "Silva")

# Positions of the 11 starters, then of the 7 substitutes.
STARTER_POSITIONS = (
    "goalkeeper",
    "defender",
    "defender",
    "defender",
    "defender",
    "midfielder",
    "midfielder",
    "midfielder",
    "midfielder",
    "forward",
    "forward",
)
SUBSTITUTE_POSITIONS = ("goalkeeper", "defender", "defender", "midfielder", "midfielder", "forward", "forward")

# How likely each position is to be involved, e.g. a forward scores 5 times as often as a defender.
SCORER_WEIGHTS = {"goalkeeper": 0, "defender": 1, "midfielder": 3, "forward": 5}
ASSIST_WEIGHTS = {"goalkeeper": 0, "defender": 1, "midfielder": 3, "forward": 2}
CARD_WEIGHTS = {"goalkeeper": 0, "defender": 3, "midfielder": 3, "forward": 1}
OWN_GOAL_WEIGHTS = {"goalkeeper": 0, "defender": 4, "midfielder": 1, "forward": 0}


def create_squad(team_name: str, team_number: int) -> list[dict]:
    """The 18 players of a team: always the same for the same team name."""
    squad_rng = Random("squad-" + team_name)
    shirt_numbers = squad_rng.sample(range(2, 41), 17)
    positions = list(STARTER_POSITIONS) + list(SUBSTITUTE_POSITIONS)
    squad = []

    for index in range(len(positions)):
        if index == 0:
            shirt_number = 1  # the first keeper wears number 1
        else:
            shirt_number = shirt_numbers[index - 1]

        squad.append(
            {
                "player_id": f"pl-{team_number:02d}-{shirt_number:02d}",
                "name": squad_rng.choice(FIRST_NAMES) + " " + squad_rng.choice(LAST_NAMES),
                "shirt_number": shirt_number,
                "position": positions[index],
                "starter": index < len(STARTER_POSITIONS),
            }
        )

    # Example: [{"player_id": "pl-03-01", "name": "Tom Hale", "shirt_number": 1, "position": "goalkeeper", ...}, ...]
    return squad


def start_lineups(fixture: FixtureState) -> None:
    """Put the starters on the pitch and the substitutes on the bench."""
    for side in ("home", "away"):
        fixture.on_pitch[side] = []
        fixture.bench[side] = []
        fixture.booked[side] = []

        for player in fixture.squads[side]:
            if player["starter"]:
                fixture.on_pitch[side].append(player)
            else:
                fixture.bench[side].append(player)


def player_ref(player: dict) -> dict:
    """How an incident refers to a player."""
    # Example: {"player_id": "pl-03-09", "name": "Leo Marsh", "shirt_number": 9}
    return {"player_id": player["player_id"], "name": player["name"], "shirt_number": player["shirt_number"]}


def choose_weighted(rng: Random, players: list[dict], weights_by_position: dict) -> dict | None:
    """Pick one player, weighted by position. Returns None when nobody can be picked."""
    candidates = []
    weights = []

    for player in players:
        weight = weights_by_position[player["position"]]
        if weight > 0:
            candidates.append(player)
            weights.append(weight)

    if not candidates:
        # Example: a list with only a goalkeeper and scorer weights returns None
        return None

    return rng.choices(candidates, weights=weights)[0]


def choose_scorer(rng: Random, fixture: FixtureState, side: str) -> dict:
    # Example: usually a forward of `side`
    return choose_weighted(rng, fixture.on_pitch[side], SCORER_WEIGHTS)


def choose_assist(rng: Random, fixture: FixtureState, side: str, scorer: dict) -> dict | None:
    """A teammate of the scorer who set the goal up (None if nobody else can)."""
    teammates = []

    for player in fixture.on_pitch[side]:
        if player["player_id"] != scorer["player_id"]:
            teammates.append(player)

    # Example: usually a midfielder of `side`
    return choose_weighted(rng, teammates, ASSIST_WEIGHTS)


def choose_own_goal_player(rng: Random, fixture: FixtureState, side_credited: str) -> dict:
    """The player of the other team who put the ball in his own net (usually a defender)."""
    if side_credited == "home":
        other_side = "away"
    else:
        other_side = "home"

    # Example: an away defender for an own goal that counts for home
    return choose_weighted(rng, fixture.on_pitch[other_side], OWN_GOAL_WEIGHTS)


def choose_card_player(rng: Random, fixture: FixtureState, side: str) -> dict:
    """A player on the pitch who has no yellow card yet."""
    not_booked = []

    for player in fixture.on_pitch[side]:
        if player["player_id"] not in fixture.booked[side]:
            not_booked.append(player)

    # Example: usually a defender or a midfielder
    return choose_weighted(rng, not_booked, CARD_WEIGHTS)


def booked_players_on_pitch(fixture: FixtureState, side: str) -> list[dict]:
    """Players on the pitch who already have a yellow card (a second yellow sends them off)."""
    booked = []

    for player in fixture.on_pitch[side]:
        if player["player_id"] in fixture.booked[side]:
            booked.append(player)

    # Example: [{"player_id": "pl-03-04", ...}]
    return booked


def send_off(fixture: FixtureState, side: str, player: dict) -> None:
    """The player leaves the pitch after a red card."""
    remaining = []

    for on_pitch_player in fixture.on_pitch[side]:
        if on_pitch_player["player_id"] != player["player_id"]:
            remaining.append(on_pitch_player)

    fixture.on_pitch[side] = remaining


def bring_back(fixture: FixtureState, side: str, player: dict) -> None:
    """The player returns after VAR overturns his red card."""
    fixture.on_pitch[side].append(player)


def substitute(rng: Random, fixture: FixtureState, side: str) -> tuple[dict, dict] | None:
    """Swap an outfield player for a substitute of the same position if possible. Returns (out, in) or None."""
    outfield_on_pitch = []

    for player in fixture.on_pitch[side]:
        if player["position"] != "goalkeeper":
            outfield_on_pitch.append(player)

    outfield_on_bench = []

    for player in fixture.bench[side]:
        if player["position"] != "goalkeeper":
            outfield_on_bench.append(player)

    if not outfield_on_pitch or not outfield_on_bench:
        # Example: every outfield substitute was already used, so this returns None
        return None

    player_in = rng.choice(outfield_on_bench)
    same_position = []

    for player in outfield_on_pitch:
        if player["position"] == player_in["position"]:
            same_position.append(player)

    if same_position:
        player_out = rng.choice(same_position)
    else:
        player_out = rng.choice(outfield_on_pitch)

    send_off(fixture, side, player_out)
    fixture.on_pitch[side].append(player_in)
    fixture.bench[side].remove(player_in)

    # Example: ({"player_id": "pl-03-09", ...}, {"player_id": "pl-03-19", ...})
    return player_out, player_in


def shootout_taker(fixture: FixtureState, side: str, kick_number: int) -> dict:
    """The player who takes a team's kick in a shootout: forwards first, the keeper last."""
    order = []

    for position in ("forward", "midfielder", "defender", "goalkeeper"):
        for player in fixture.on_pitch[side]:
            if player["position"] == position:
                order.append(player)

    # Example: kick 1 is taken by a forward; after everyone has kicked, the order starts again
    return order[(kick_number - 1) % len(order)]
