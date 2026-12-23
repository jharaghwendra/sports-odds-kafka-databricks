"""Shared test helpers: build simulated records, load JSON Schemas, and controllable random generators."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from random import Random

from jsonschema import Draft202012Validator

from producer.records import OutgoingRecord
from producer.simulator import simulate_matches

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCHEMA_DIR = PROJECT_ROOT / "schemas"

START_TIME = datetime(2026, 1, 1, 15, 0, 0, tzinfo=timezone.utc)
LIVEGAME_TOPIC = "sports.livegame.v1"
LIVEODDS_TOPIC = "sports.liveodds.v1"


def make_records(fixture_count: int = 4, steps: int = 21, seed: int = 42) -> list[OutgoingRecord]:
    """Simulate matches with a fixed seed and start time, so every test gets the same data."""
    rng = Random(seed)
    return simulate_matches(
        fixture_count=fixture_count,
        steps=steps,
        start_time=START_TIME,
        rng=rng,
        livegame_topic=LIVEGAME_TOPIC,
        liveodds_topic=LIVEODDS_TOPIC,
    )


def load_validator(file_name: str) -> Draft202012Validator:
    """Load one JSON Schema file from schemas/ and return a validator for it."""
    schema_path = SCHEMA_DIR / file_name
    with open(schema_path, encoding="utf-8") as schema_file:
        schema = json.load(schema_file)
    return Draft202012Validator(schema)


def load_validators() -> dict[str, Draft202012Validator]:
    """Return a validator per event type."""
    validators = {}
    validators["livegame"] = load_validator("livegame-event.schema.json")
    validators["liveodds"] = load_validator("liveodds-event.schema.json")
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
