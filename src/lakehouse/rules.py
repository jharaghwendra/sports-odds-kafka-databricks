"""Silver validation rules: the fixed quarantine reason codes of DD-05.

Each rule is a reason code plus a SQL condition that is TRUE when a record breaks the rule. The pipeline turns
the list into one column, quarantine_reasons, holding the code of every rule the record breaks:

    []                                        -> valid, goes to the Silver event table
    ['missing_fixture_id']                    -> quarantine
    ['unsupported_schema_version', ...]       -> quarantine (every failed rule is listed)

The conditions use the Silver column names from event_schemas.py. The SQL text is tested without a Spark
session in tests/unit/test_rules.py and runs on Databricks.
"""

from dataclasses import dataclass

from lakehouse.event_schemas import (
    LIVEGAME_STATUSES,
    SUPPORTED_SCHEMA_VERSION,
    flattened_columns,
    get_event_schema,
)

# All reason codes, in the order of DD-05. The first failed code becomes primary_reason.
REASON_CODES = (
    "invalid_json",
    "unknown_event_type",
    "unsupported_schema_version",
    "missing_event_id",
    "missing_fixture_id",
    "missing_required_field",
    "invalid_event_time",
    "invalid_sequence",
    "invalid_status",
    "negative_clock",
    "negative_score",
    "invalid_price",
)

# Reason code expected for each fault the producer injects (header 'synthetic-fault').
# Used to reconcile what was injected with what Silver detected.
PRODUCER_FAULT_REASONS = {
    "invalid_json": "invalid_json",
    "missing_fixture_id": "missing_fixture_id",
    "wrong_schema_version": "unsupported_schema_version",
    "negative_clock": "negative_clock",
    "unknown_status": "invalid_status",
    "non_positive_price": "invalid_price",
}

# Required fields that already have their own reason code; all other required fields are
# covered by 'missing_required_field'.
FIELDS_WITH_OWN_RULE = (
    "event_type",
    "schema_version",
    "event_id",
    "fixture_id",
    "provider_event_time",
    "producer_sequence",
    "decimal_price",
)


@dataclass(frozen=True)
class Rule:
    """One validation rule. failed_when is a SQL condition that is TRUE when the record breaks the rule."""

    reason_code: str
    failed_when: str


def missing_required_field_condition(event_type: str) -> str:
    """SQL condition: any required contract field (without its own rule) is missing or empty."""
    event_schema = get_event_schema(event_type)
    checks = []
    for column in flattened_columns(event_schema):
        if not column.required:
            continue
        if column.name in FIELDS_WITH_OWN_RULE:
            continue
        if column.name in event_schema.non_empty_fields:
            checks.append("(" + column.name + " IS NULL OR trim(" + column.name + ") = '')")
        else:
            checks.append(column.name + " IS NULL")
    # Example: missing_required_field_condition("livegame") returns
    #   "sport IS NULL OR competition IS NULL OR home_team IS NULL OR away_team IS NULL OR status IS NULL
    #    OR period IS NULL OR clock_seconds IS NULL OR home_score IS NULL OR away_score IS NULL"
    # and for "liveodds" (market_id and selection_id must also not be empty):
    #   "(market_id IS NULL OR trim(market_id) = '') OR market_type IS NULL
    #    OR (selection_id IS NULL OR trim(selection_id) = '') OR selection_name IS NULL OR is_active IS NULL"
    return " OR ".join(checks)


def rules_for(event_type: str) -> list:
    """All rules for 'livegame' or 'liveodds', in DD-05 order."""
    rules = []
    rules.append(Rule("invalid_json", "parse_status <> 'parsed'"))
    rules.append(Rule("unknown_event_type", "event_type IS NULL OR event_type <> '" + event_type + "'"))
    rules.append(
        Rule(
            "unsupported_schema_version",
            "schema_version IS NULL OR schema_version <> '" + SUPPORTED_SCHEMA_VERSION + "'",
        )
    )
    rules.append(Rule("missing_event_id", "event_id IS NULL OR trim(event_id) = ''"))
    rules.append(Rule("missing_fixture_id", "fixture_id IS NULL OR trim(fixture_id) = ''"))
    rules.append(Rule("missing_required_field", missing_required_field_condition(event_type)))
    rules.append(Rule("invalid_event_time", "provider_event_time IS NULL"))
    rules.append(Rule("invalid_sequence", "producer_sequence IS NULL OR producer_sequence < 1"))

    if event_type == "livegame":
        allowed_statuses = "'" + "', '".join(LIVEGAME_STATUSES) + "'"
        # A missing status is reported by missing_required_field; this rule catches unknown values.
        rules.append(Rule("invalid_status", "status NOT IN (" + allowed_statuses + ")"))
        rules.append(Rule("negative_clock", "clock_seconds < 0"))
        rules.append(Rule("negative_score", "home_score < 0 OR away_score < 0"))

    if event_type == "liveodds":
        # DD-08: price must be above 1.0 always, also while the selection is suspended.
        rules.append(Rule("invalid_price", "decimal_price IS NULL OR decimal_price <= 1.0"))

    # Example: rules_for("liveodds") returns 9 rules, in DD-05 order:
    #   [Rule("invalid_json",               "parse_status <> 'parsed'"),
    #    Rule("unknown_event_type",         "event_type IS NULL OR event_type <> 'liveodds'"),
    #    Rule("unsupported_schema_version", "schema_version IS NULL OR schema_version <> '1.0'"),
    #    Rule("missing_event_id",           "event_id IS NULL OR trim(event_id) = ''"),
    #    Rule("missing_fixture_id",         "fixture_id IS NULL OR trim(fixture_id) = ''"),
    #    Rule("missing_required_field",     "(market_id IS NULL OR trim(market_id) = '') OR ... OR is_active IS NULL"),
    #    Rule("invalid_event_time",         "provider_event_time IS NULL"),
    #    Rule("invalid_sequence",           "producer_sequence IS NULL OR producer_sequence < 1"),
    #    Rule("invalid_price",              "decimal_price IS NULL OR decimal_price <= 1.0")]
    #   (each Rule is Rule(reason_code, failed_when))
    # rules_for("livegame") returns 11 rules: the same first 8, then invalid_status, negative_clock, negative_score.
    return rules


def quarantine_reasons_sql(event_type: str) -> str:
    """One SQL expression giving the array of failed reason codes ([] when the record is valid).

    Every rule becomes 'CASE WHEN <failed> THEN '<code>' END' (null when the rule passes), and
    array_compact removes the nulls. Content rules only run on parsed payloads, so a broken JSON
    record gets exactly one reason: invalid_json.
    """
    parts = []
    for rule in rules_for(event_type):
        if rule.reason_code == "invalid_json":
            condition = rule.failed_when
        else:
            condition = "parse_status = 'parsed' AND (" + rule.failed_when + ")"
        parts.append("CASE WHEN " + condition + " THEN '" + rule.reason_code + "' END")
    # Example: quarantine_reasons_sql("liveodds") returns one long SQL expression (shortened here):
    #   "array_compact(array(
    #       CASE WHEN parse_status <> 'parsed' THEN 'invalid_json' END,
    #       CASE WHEN parse_status = 'parsed' AND (event_type IS NULL OR event_type <> 'liveodds')
    #            THEN 'unknown_event_type' END,
    #       ...
    #       CASE WHEN parse_status = 'parsed' AND (decimal_price IS NULL OR decimal_price <= 1.0)
    #            THEN 'invalid_price' END))"
    # What that expression gives for one record in Spark:
    #   valid odds record                     -> []
    #   decimal_price = 0.0                   -> ['invalid_price']
    #   schema_version "0.9" and no fixture   -> ['unsupported_schema_version', 'missing_fixture_id']
    #   JSON cut in half                      -> ['invalid_json']
    return "array_compact(array(" + ", ".join(parts) + "))"
