"""Silver validation rules (src/lakehouse/rules.py): reason codes, fault mapping and the generated SQL.

The SQL itself runs on Databricks; these tests check that the right rules exist, in the right order,
and that every fault the producer can inject has a rule that catches it.
"""

import pytest

from lakehouse.rules import (
    PRODUCER_FAULT_REASONS,
    REASON_CODES,
    missing_required_field_condition,
    quarantine_reasons_sql,
    rules_for,
)
from producer.faults import COMMON_INVALID_FAULTS, LIVEGAME_INVALID_FAULTS, LIVEODDS_INVALID_FAULTS


def reason_codes_of(event_type: str) -> list:
    codes = []
    for rule in rules_for(event_type):
        codes.append(rule.reason_code)
    return codes


def test_reason_codes_are_the_twelve_codes_of_dd05():
    assert len(REASON_CODES) == 12
    assert len(set(REASON_CODES)) == 12


def test_both_event_types_together_use_every_reason_code():
    used = set(reason_codes_of("livegame"))
    used.update(reason_codes_of("liveodds"))

    assert used == set(REASON_CODES)


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_rules_follow_dd05_order_so_primary_reason_is_stable(event_type):
    positions = []
    for code in reason_codes_of(event_type):
        positions.append(REASON_CODES.index(code))

    assert positions == sorted(positions)
    assert reason_codes_of(event_type)[0] == "invalid_json"


def test_livegame_has_game_rules_and_no_price_rule():
    codes = reason_codes_of("livegame")
    assert "invalid_status" in codes
    assert "negative_clock" in codes
    assert "negative_score" in codes
    assert "invalid_price" not in codes


def test_liveodds_has_price_rule_and_no_game_rules():
    codes = reason_codes_of("liveodds")
    assert "invalid_price" in codes
    assert "invalid_status" not in codes
    assert "negative_clock" not in codes


def test_every_producer_fault_maps_to_a_rule_of_its_event_type():
    faults_by_type = {
        "livegame": list(COMMON_INVALID_FAULTS) + list(LIVEGAME_INVALID_FAULTS),
        "liveodds": list(COMMON_INVALID_FAULTS) + list(LIVEODDS_INVALID_FAULTS),
    }
    for event_type, faults in faults_by_type.items():
        codes = reason_codes_of(event_type)
        for fault in faults:
            assert fault in PRODUCER_FAULT_REASONS, fault
            assert PRODUCER_FAULT_REASONS[fault] in codes, fault + " on " + event_type


def test_unknown_event_type_rule_checks_the_expected_type():
    for rule in rules_for("liveodds"):
        if rule.reason_code == "unknown_event_type":
            assert rule.failed_when == "event_type IS NULL OR event_type <> 'liveodds'"


def test_price_rule_includes_missing_price_and_the_one_boundary():
    for rule in rules_for("liveodds"):
        if rule.reason_code == "invalid_price":
            assert "decimal_price IS NULL" in rule.failed_when
            assert "decimal_price <= 1.0" in rule.failed_when


def test_missing_required_field_covers_fields_without_their_own_rule():
    livegame_condition = missing_required_field_condition("livegame")
    for column in ["sport", "competition", "home_team", "away_team", "status", "period", "clock_seconds"]:
        assert column + " IS NULL" in livegame_condition
    assert "home_score IS NULL" in livegame_condition
    assert "event_id" not in livegame_condition
    assert "fixture_id" not in livegame_condition

    liveodds_condition = missing_required_field_condition("liveodds")
    assert "trim(market_id) = ''" in liveodds_condition
    assert "trim(selection_id) = ''" in liveodds_condition
    assert "is_active IS NULL" in liveodds_condition
    # Optional field, and the price has its own rule.
    assert "suspension_reason" not in liveodds_condition
    assert "decimal_price" not in liveodds_condition


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_reasons_sql_lists_every_rule_once(event_type):
    sql = quarantine_reasons_sql(event_type)

    assert sql.startswith("array_compact(array(")
    for code in reason_codes_of(event_type):
        assert sql.count("THEN '" + code + "' END") == 1, code


@pytest.mark.parametrize("event_type", ["livegame", "liveodds"])
def test_content_rules_only_run_on_parsed_payloads(event_type):
    sql = quarantine_reasons_sql(event_type)
    guarded_rule_count = sql.count("WHEN parse_status = 'parsed' AND (")

    # Every rule except invalid_json is guarded, so broken JSON gets exactly one reason.
    assert guarded_rule_count == len(rules_for(event_type)) - 1
    assert "WHEN parse_status <> 'parsed' THEN 'invalid_json' END" in sql
