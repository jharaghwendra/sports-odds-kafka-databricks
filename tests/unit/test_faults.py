"""Unit tests for producer/faults.py: every fault type, with controlled random numbers."""

from __future__ import annotations

import copy
import json
from random import Random

import pytest

from producer.faults import (
    FaultSummary,
    add_duplicates,
    apply_faults,
    delay_late_records,
    invalid_faults_for,
    make_invalid,
    swap_nearby_records,
)
from tests.helpers import FixedChoiceRandom, ScriptedRandom, make_records

ONE_MATCH = make_records(fixture_count=1)


def fresh_records(count: int):
    """A changeable copy of the first `count` records of one match."""
    return copy.deepcopy(ONE_MATCH[:count])


def first_record_of_type(message_type: str):
    """Return a fresh copy of the first record of the given message type."""
    for record in ONE_MATCH:
        if record.payload["message_type"] == message_type:
            return copy.deepcopy(record)
    raise AssertionError(f"no {message_type} record found")


def first_update_of_type(feed_type: str):
    """Return a fresh copy of the first match_update of a feed type: full, delta or delta_update."""
    for record in ONE_MATCH:
        payload = record.payload
        if payload["message_type"] == "match_update" and payload["feed_type"] == feed_type:
            return copy.deepcopy(record)
    raise AssertionError(f"no {feed_type} update found")


def event_ids(records) -> list[str]:
    ids = []
    for record in records:
        ids.append(record.payload["event_id"])
    return ids


# ---------- no faults ----------


def test_zero_rates_change_nothing():
    records = fresh_records(60)
    original_ids = event_ids(records)

    result, summary = apply_faults(
        records, Random(1), invalid_rate=0, duplicate_rate=0, late_rate=0, out_of_order_rate=0, late_shift=8
    )

    assert event_ids(result) == original_ids
    assert summary.invalid_total() == 0
    assert summary.duplicates == 0
    assert summary.late == 0
    assert summary.reordered == 0
    for record in result:
        assert record.faults == []


# ---------- invalid records ----------


def test_each_message_type_gets_its_own_invalid_faults():
    assert "unknown_stage" in invalid_faults_for(first_update_of_type("full").payload)
    assert "negative_clock" in invalid_faults_for(first_update_of_type("delta").payload)
    assert "unknown_coverage_level" in invalid_faults_for(first_record_of_type("match_list").payload)
    assert "unknown_stop_reason" in invalid_faults_for(first_record_of_type("match_stop").payload)
    assert "non_positive_price" in invalid_faults_for(first_record_of_type("odds_change").payload)
    assert "unknown_bet_stop_reason" in invalid_faults_for(first_record_of_type("bet_stop").payload)
    assert "unknown_settlement_result" in invalid_faults_for(first_record_of_type("bet_settlement").payload)
    assert "non_positive_price" not in invalid_faults_for(first_record_of_type("bet_stop").payload)
    assert "unknown_position" in invalid_faults_for(first_record_of_type("lineup").payload)
    assert "unknown_stage" not in invalid_faults_for(first_record_of_type("lineup").payload)


def test_missing_fixture_id_keeps_the_kafka_key():
    record = first_record_of_type("odds_change")
    make_invalid(record, FixedChoiceRandom("missing_fixture_id"))
    assert "fixture_id" not in record.payload
    assert record.key == "fixture-0001"
    assert record.faults == ["missing_fixture_id"]


def test_wrong_schema_version():
    record = first_record_of_type("bet_stop")
    make_invalid(record, FixedChoiceRandom("wrong_schema_version"))
    assert record.payload["schema_version"] == "0.9"


def test_invalid_json_cannot_be_parsed():
    record = first_update_of_type("full")
    make_invalid(record, FixedChoiceRandom("invalid_json"))
    with pytest.raises(json.JSONDecodeError):
        json.loads(record.value_text())


def test_negative_clock_on_a_full_update():
    record = first_update_of_type("full")
    make_invalid(record, FixedChoiceRandom("negative_clock"))
    assert record.payload["header"]["match_clock"]["match_minute"] < 0


def test_negative_clock_on_a_correction():
    record = first_update_of_type("delta_update")
    make_invalid(record, FixedChoiceRandom("negative_clock"))
    assert record.payload["header"]["match_clock"]["match_minute"] < 0


def test_unknown_stage():
    record = first_update_of_type("delta")
    make_invalid(record, FixedChoiceRandom("unknown_stage"))
    assert record.payload["header"]["stage"] == "unknown"


def test_missing_fixture_id_on_the_match_list_breaks_its_first_entry():
    record = first_record_of_type("match_list")
    make_invalid(record, FixedChoiceRandom("missing_fixture_id"))
    assert "fixture_id" not in record.payload["fixtures"][0]
    assert record.key == "match_list"


def test_unknown_coverage_level_and_stop_reason():
    match_list = first_record_of_type("match_list")
    make_invalid(match_list, FixedChoiceRandom("unknown_coverage_level"))
    assert match_list.payload["fixtures"][0]["coverage_level"] == "premium"

    match_stop = first_record_of_type("match_stop")
    make_invalid(match_stop, FixedChoiceRandom("unknown_stop_reason"))
    assert match_stop.payload["stop_reason"] == "unknown"


def test_non_positive_price():
    record = first_record_of_type("odds_change")
    make_invalid(record, FixedChoiceRandom("non_positive_price"))
    assert record.payload["markets"][0]["outcomes"][0]["price"] <= 0


def test_unknown_bet_stop_reason():
    record = first_record_of_type("bet_stop")
    make_invalid(record, FixedChoiceRandom("unknown_bet_stop_reason"))
    assert record.payload["reason"] == "unknown"


def test_unknown_settlement_result():
    record = first_record_of_type("bet_settlement")
    make_invalid(record, FixedChoiceRandom("unknown_settlement_result"))
    assert record.payload["markets"][0]["outcomes"][0]["result"] == "unknown"


def test_invalid_rate_of_one_breaks_every_record():
    records = fresh_records(60)
    result, summary = apply_faults(
        records, Random(1), invalid_rate=1.0, duplicate_rate=0, late_rate=0, out_of_order_rate=0, late_shift=8
    )
    assert summary.invalid_total() == len(result)
    for record in result:
        assert len(record.faults) == 1


# ---------- duplicates ----------


def test_duplicate_is_an_exact_copy_sent_right_after_the_original():
    records = fresh_records(10)
    summary = FaultSummary()

    result = add_duplicates(records, Random(1), duplicate_rate=1.0, summary=summary)

    assert len(result) == 2 * len(records)
    assert summary.duplicates == len(records)
    for index in range(0, len(result), 2):
        original = result[index]
        duplicate = result[index + 1]
        assert duplicate.value_text() == original.value_text()
        assert "duplicate" in duplicate.faults
        assert "duplicate" not in original.faults


def test_duplicate_payload_is_a_separate_copy():
    records = copy.deepcopy(ONE_MATCH[1:2])  # the pre-match full update (record 0 is the match list)
    result = add_duplicates(records, Random(1), duplicate_rate=1.0, summary=FaultSummary())

    original_update = result[0]
    duplicate_update = result[1]
    duplicate_update.payload["score"]["home"] = 99

    assert original_update.payload["score"]["home"] == 0


# ---------- late records ----------


def test_late_record_is_released_after_the_shift():
    records = fresh_records(12)
    ids_before = event_ids(records)
    summary = FaultSummary()

    # Only the first random() check fires: record 0 is held back by 3 positions.
    result = delay_late_records(records, ScriptedRandom([0.0]), late_rate=0.5, late_shift=3, summary=summary)

    ids_after = event_ids(result)
    expected_order = [ids_before[1], ids_before[2], ids_before[3], ids_before[0]] + ids_before[4:]
    assert ids_after == expected_order
    assert summary.late == 1
    assert "late" in result[3].faults


def test_late_record_near_the_end_is_sent_last():
    records = fresh_records(4)
    ids_before = event_ids(records)

    # Checks for records 0, 1, 2 do not fire; record 3 (the last) is held back.
    result = delay_late_records(
        records, ScriptedRandom([0.99, 0.99, 0.99, 0.0]), late_rate=0.5, late_shift=10, summary=FaultSummary()
    )

    assert event_ids(result) == ids_before


def test_late_faults_keep_every_record():
    records = fresh_records(100)
    ids_before = sorted(event_ids(records))

    result, summary = apply_faults(
        records, Random(5), invalid_rate=0, duplicate_rate=0, late_rate=0.2, out_of_order_rate=0, late_shift=12
    )

    assert sorted(event_ids(result)) == ids_before
    assert summary.late > 0


# ---------- reordered records ----------


def test_reordering_keeps_every_record():
    records = fresh_records(100)
    ids_before = sorted(event_ids(records))
    summary = FaultSummary()

    swap_nearby_records(records, Random(3), out_of_order_rate=0.2, summary=summary)

    assert sorted(event_ids(records)) == ids_before
    assert summary.reordered == int(len(records) * 0.2)


def test_reordering_changes_the_order():
    records = fresh_records(100)
    ids_before = event_ids(records)

    swap_nearby_records(records, Random(3), out_of_order_rate=0.2, summary=FaultSummary())

    assert event_ids(records) != ids_before
    reordered_count = 0
    for record in records:
        if "reordered" in record.faults:
            reordered_count = reordered_count + 1
    assert reordered_count > 0


def test_same_seed_gives_same_faults():
    first, first_summary = apply_faults(
        fresh_records(300),
        Random(9),
        invalid_rate=0.1,
        duplicate_rate=0.1,
        late_rate=0.1,
        out_of_order_rate=0.1,
        late_shift=48,
    )
    second, second_summary = apply_faults(
        fresh_records(300),
        Random(9),
        invalid_rate=0.1,
        duplicate_rate=0.1,
        late_rate=0.1,
        out_of_order_rate=0.1,
        late_shift=48,
    )

    assert first_summary == second_summary
    for index in range(len(first)):
        assert first[index].value_text() == second[index].value_text()
        assert first[index].faults == second[index].faults
