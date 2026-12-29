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
