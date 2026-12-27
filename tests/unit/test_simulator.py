"""Unit tests for producer/simulator.py: match flow, ordering, odds and reproducibility."""

from __future__ import annotations

from datetime import datetime, timezone
from random import Random

from producer.simulator import (
    EVENTS_PER_FIXTURE_STEP,
    FULL_TIME_CLOCK,
    MAX_PRICE,
    MIN_PRICE,
    SELECTIONS,
    STEPS_PER_MATCH,
    fixture_prefix_for,
    simulate_matches,
)
from tests.helpers import LIVEGAME_TOPIC, LIVEODDS_TOPIC, START_TIME, make_records, records_for_fixture

# ---------- fixture IDs (DD-18) ----------


def test_fixture_prefix_is_built_from_the_start_time():
    start_time = datetime(2026, 12, 26, 14, 30, 0, tzinfo=timezone.utc)
    assert fixture_prefix_for(start_time) == "fx-20261226T143000"


def test_fixture_prefix_is_used_in_every_id_of_the_fixture():
    records = simulate_matches(
        fixture_count=1,
        steps=1,
        start_time=START_TIME,
        rng=Random(42),
        livegame_topic=LIVEGAME_TOPIC,
        liveodds_topic=LIVEODDS_TOPIC,
        fixture_prefix="fx-test",
    )

    for record in records:
        assert record.key == "fx-test-0001"
        assert record.payload["fixture_id"] == "fx-test-0001"

        if record.payload["event_type"] == "liveodds":
            assert record.payload["market_id"].startswith("fx-test-0001-")
            assert record.payload["selection_id"].startswith("fx-test-0001-")


def test_record_count_is_fixtures_times_steps_times_four():
    records = make_records(fixture_count=3, steps=5)
    assert len(records) == 3 * 5 * EVENTS_PER_FIXTURE_STEP


def test_every_fixture_gets_both_event_types():
    records = make_records(fixture_count=4)

    event_types_by_fixture = {}
    for record in records:
        fixture_id = record.payload["fixture_id"]
        if fixture_id not in event_types_by_fixture:
            event_types_by_fixture[fixture_id] = set()
        event_types_by_fixture[fixture_id].add(record.payload["event_type"])

    assert len(event_types_by_fixture) == 4
    for fixture_id, event_types in event_types_by_fixture.items():
        assert event_types == {"livegame", "liveodds"}, fixture_id


def test_kafka_key_is_the_fixture_id():
    for record in make_records():
        assert record.key == record.payload["fixture_id"]


def test_each_event_type_goes_to_its_own_topic():
    for record in make_records():
        if record.payload["event_type"] == "livegame":
            assert record.topic == LIVEGAME_TOPIC
        else:
            assert record.topic == LIVEODDS_TOPIC


def test_producer_sequence_increases_by_one_per_fixture():
    records = make_records(fixture_count=3)
    for fixture_id in ("fixture-0001", "fixture-0002", "fixture-0003"):
        expected_sequence = 1
        for record in records_for_fixture(records, fixture_id):
            assert record.payload["producer_sequence"] == expected_sequence
            expected_sequence = expected_sequence + 1


def test_event_time_strictly_increases_per_fixture():
    records = make_records(fixture_count=2)
    for fixture_id in ("fixture-0001", "fixture-0002"):
        previous_time = None
        for record in records_for_fixture(records, fixture_id):
            event_time = datetime.fromisoformat(record.payload["provider_event_time"].replace("Z", "+00:00"))
            if previous_time is not None:
                assert event_time > previous_time
            previous_time = event_time


def test_event_ids_are_unique():
    seen_ids = set()
    for record in make_records(fixture_count=6):
        event_id = record.payload["event_id"]
        assert event_id not in seen_ids
        seen_ids.add(event_id)


def test_full_match_ends_finished_at_ninety_minutes():
    records = make_records(fixture_count=4, steps=STEPS_PER_MATCH)
    for fixture_id in ("fixture-0001", "fixture-0002", "fixture-0003", "fixture-0004"):
        last_livegame = None
        for record in records_for_fixture(records, fixture_id):
            if record.payload["event_type"] == "livegame":
                last_livegame = record.payload

        assert last_livegame["status"] == "finished"
        assert last_livegame["period"] == "full_time"
        assert last_livegame["clock_seconds"] == FULL_TIME_CLOCK


def test_match_passes_through_every_period_in_order():
    records = make_records(fixture_count=1)

    periods_in_order = []
    for record in records:
        if record.payload["event_type"] != "livegame":
            continue
        period = record.payload["period"]
        if not periods_in_order or periods_in_order[-1] != period:
            periods_in_order.append(period)

    assert periods_in_order == ["pre_match", "first_half", "half_time", "second_half", "full_time"]


def test_no_events_after_full_time():
    records_full_match = make_records(fixture_count=2, steps=STEPS_PER_MATCH)
    records_extra_steps = make_records(fixture_count=2, steps=STEPS_PER_MATCH + 10)
    assert len(records_extra_steps) == len(records_full_match)


def test_odds_include_the_bookmaker_margin():
    """The three implied probabilities (1 / price) should add up to about 105%."""
    records = make_records(fixture_count=4)

    checked_groups = 0
    # Records come in groups of 4 per fixture per step: 1 live-game, then home, draw, away odds.
    for start in range(0, len(records), EVENTS_PER_FIXTURE_STEP):
        odds_records = records[start + 1 : start + EVENTS_PER_FIXTURE_STEP]
        prices = []
        for record in odds_records:
            prices.append(record.payload["decimal_price"])

        if MIN_PRICE in prices or MAX_PRICE in prices:
            continue  # a clamped price distorts the total, so skip that group

        total_probability = 0.0
        for price in prices:
            total_probability = total_probability + 1.0 / price
        assert 1.03 <= total_probability <= 1.07
        checked_groups = checked_groups + 1

    assert checked_groups > 0


def test_each_odds_update_covers_home_draw_away():
    records = make_records(fixture_count=1, steps=3)
    for start in range(0, len(records), EVENTS_PER_FIXTURE_STEP):
        selection_names = []
        for record in records[start + 1 : start + EVENTS_PER_FIXTURE_STEP]:
            selection_names.append(record.payload["selection_name"])
        assert tuple(selection_names) == SELECTIONS


def test_odds_are_suspended_when_a_goal_is_scored():
    records = make_records(fixture_count=4)

    previous_total_goals = {}
    goals_seen = 0
    for start in range(0, len(records), EVENTS_PER_FIXTURE_STEP):
        livegame = records[start].payload
        odds_records = records[start + 1 : start + EVENTS_PER_FIXTURE_STEP]

        fixture_id = livegame["fixture_id"]
        total_goals = livegame["score"]["home"] + livegame["score"]["away"]
        goal_scored = total_goals > previous_total_goals.get(fixture_id, 0)
        previous_total_goals[fixture_id] = total_goals

        if goal_scored and livegame["status"] != "finished":
            goals_seen = goals_seen + 1
            for odds_record in odds_records:
                assert odds_record.payload["is_active"] is False
                assert odds_record.payload["suspension_reason"] == "goal_scored"

    assert goals_seen > 0, "seed 42 should produce at least one goal"


def test_odds_are_closed_at_full_time():
    records = make_records(fixture_count=2)
    for start in range(0, len(records), EVENTS_PER_FIXTURE_STEP):
        livegame = records[start].payload
        if livegame["status"] != "finished":
            continue
        for odds_record in records[start + 1 : start + EVENTS_PER_FIXTURE_STEP]:
            assert odds_record.payload["is_active"] is False
            assert odds_record.payload["suspension_reason"] == "match_finished"


def test_same_seed_gives_identical_output():
    first_run = make_records(seed=42)
    second_run = make_records(seed=42)

    assert len(first_run) == len(second_run)
    for index in range(len(first_run)):
        assert first_run[index].value_text() == second_run[index].value_text()


def test_different_seeds_give_different_output():
    run_seed_1 = make_records(seed=1)
    run_seed_2 = make_records(seed=2)
    assert run_seed_1[0].payload["event_id"] != run_seed_2[0].payload["event_id"]
