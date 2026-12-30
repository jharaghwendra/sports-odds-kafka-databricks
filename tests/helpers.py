"""Shared test helpers: build simulated records, load JSON Schemas, and controllable random generators."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from random import Random

from jsonschema import Draft202012Validator

from producer.records import OutgoingRecord
from producer.simulator import (
    SimulationContext,
    SimulationSettings,
    create_fixtures,
    simulate_fixture,
    simulate_matches,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCHEMA_DIR = PROJECT_ROOT / "schemas"

START_TIME = datetime(2026, 1, 1, 15, 0, 0, tzinfo=timezone.utc)
LIVEGAME_TOPIC = "sports.livegame.v1"
LIVEODDS_TOPIC = "sports.liveodds.v1"


def make_records(
    fixture_count: int = 4, seed: int = 42, settings: SimulationSettings | None = None
) -> list[OutgoingRecord]:
    """Simulate matches with a fixed seed and start time, so every test gets the same data."""
    rng = Random(seed)
    return simulate_matches(
        fixture_count=fixture_count,
        start_time=START_TIME,
        rng=rng,
        livegame_topic=LIVEGAME_TOPIC,
        liveodds_topic=LIVEODDS_TOPIC,
        settings=settings,
    )


def play_one_match(
    settings: SimulationSettings,
    seed: int = 42,
    home_goal_rate: float | None = None,
    away_goal_rate: float | None = None,
) -> list[OutgoingRecord]:
    """Simulate one match. Goal rates can be forced, e.g. 0 and 0 for a 0-0 that goes to penalties."""
    rng = Random(seed)
    context = SimulationContext(
        rng=rng, settings=settings, livegame_topic=LIVEGAME_TOPIC, liveodds_topic=LIVEODDS_TOPIC
    )
    fixture = create_fixtures(1, START_TIME, rng, settings)[0]

    if home_goal_rate is not None:
        fixture.home_goal_rate = home_goal_rate
    if away_goal_rate is not None:
        fixture.away_goal_rate = away_goal_rate

    return simulate_fixture(context, fixture)


def payloads_of(records: list[OutgoingRecord]) -> list[dict]:
    payloads = []
    for record in records:
        payloads.append(record.payload)
    return payloads


def payloads_of_type(records: list[OutgoingRecord], message_type: str) -> list[dict]:
    payloads = []
    for record in records:
        if record.payload["message_type"] == message_type:
            payloads.append(record.payload)
    return payloads


def is_update(payload: dict, feed_type: str) -> bool:
    """True for a match_update of the given feed type: "full", "delta" or "delta_update"."""
    return payload["message_type"] == "match_update" and payload["feed_type"] == feed_type


def full_states(payloads: list[dict]) -> list[dict]:
    """Every full update, with its pages joined: one dict per full update, its incidents from all pages."""
    states = []

    for payload in payloads:
        if not is_update(payload, "full"):
            continue
        if payload["page"] == 1:
            state = dict(payload)
            state["incidents"] = list(payload["incidents"])
            states.append(state)
        else:
            states[-1]["incidents"].extend(payload["incidents"])

    return states


def last_full(records: list[OutgoingRecord]) -> dict:
    """The last full update of a match (pages joined): the final state."""
    return full_states(payloads_of(records))[-1]


def apply_update(incidents: list[dict], payload: dict) -> list[dict]:
    """Apply one live-game message to a list of live incidents, as a consumer would.

    A full update's first page replaces the list, a later page adds to it; a delta adds its incidents;
    a delta_update replaces corrected incidents and removes deleted ones.
    """
    if payload["message_type"] != "match_update":
        return incidents  # match_list, lineup and match_stop carry no incidents

    if payload["feed_type"] == "full":
        if payload["page"] == 1:
            return list(payload["incidents"])
        return incidents + list(payload["incidents"])

    if payload["feed_type"] == "delta":
        return incidents + list(payload.get("incidents", []))

    corrected = {}
    for incident in payload.get("incidents", []):
        corrected[incident["incident_id"]] = incident

    deleted_ids = set()
    for incident in payload.get("deleted_incidents", []):
        deleted_ids.add(incident["incident_id"])

    result = []
    for incident in incidents:
        if incident["incident_id"] in deleted_ids:
            continue
        result.append(corrected.get(incident["incident_id"], incident))
    return result


def load_validator(file_name: str) -> Draft202012Validator:
    """Load one JSON Schema file from schemas/ and return a validator for it."""
    schema_path = SCHEMA_DIR / file_name
    with open(schema_path, encoding="utf-8") as schema_file:
        schema = json.load(schema_file)
    return Draft202012Validator(schema)


def load_validators() -> dict[str, Draft202012Validator]:
    """Return a contract 2.0 validator per event type."""
    validators = {}
    validators["livegame"] = load_validator("livegame-event.v2.schema.json")
    validators["liveodds"] = load_validator("liveodds-event.v2.schema.json")
    return validators


def records_for_fixture(records: list[OutgoingRecord], fixture_id: str) -> list[OutgoingRecord]:
    """Return the records of one fixture, in their original order."""
    result = []
    for record in records:
        if record.key == fixture_id:
            result.append(record)
    return result


# The two fake random generators below are plain classes on purpose, not subclasses of random.Random.
# On Python 3.10, random.Random subclasses pass their constructor arguments to the seed, so
# ScriptedRandom([0.0]) failed with "TypeError: unhashable type: 'list'" (Python 3.11+ ignores them).
# The fault functions only call rng.choice() or rng.random(), so a small stand-in class is enough.


class FixedChoiceRandom:
    """Stand-in random generator whose choice() always returns one given value. Forces a specific fault type."""

    def __init__(self, forced_choice: str) -> None:
        self.forced_choice = forced_choice

    def choice(self, options):
        return self.forced_choice


class ScriptedRandom:
    """Stand-in random generator whose random() returns scripted values first, then 0.99 (meaning 'no fault').

    Example: ScriptedRandom([0.0]) makes the FIRST check fire (0.0 < any rate) and every later check not fire.
    """

    def __init__(self, scripted_values: list[float]) -> None:
        self.scripted_values = list(scripted_values)

    def random(self) -> float:
        if self.scripted_values:
            return self.scripted_values.pop(0)
        return 0.99


def is_reason_message(payload: dict) -> bool:
    """An odds_change sent while bets are stopped, only to give the reason of the bet stop."""
    return payload["message_type"] == "odds_change" and "betstop_reason" in payload


def reason_of_stop(payloads: list[dict], stop_index: int) -> str:
    """The reason of a bet stop: on the bet_stop itself, or on the odds_change that follows it."""
    bet_stop = payloads[stop_index]
    if "reason" in bet_stop:
        return bet_stop["reason"]

    for later_index in range(stop_index + 1, len(payloads)):
        if is_reason_message(payloads[later_index]):
            return payloads[later_index]["betstop_reason"]
    raise AssertionError("the reason of the bet stop never came")


def is_fixture_key(key: str) -> bool:
    """False for the records that belong to no fixture: the match list and the producers' messages."""
    return key != "match_list" and not key.startswith("producer-")
