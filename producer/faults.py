"""Fault injection: deliberately add data-quality problems so the pipeline can prove it handles them.

Faults are applied in this order:

1. invalid       - break the record so it fails the contract (pipeline must quarantine it)
2. duplicate     - send an exact copy, same event_id (pipeline must deduplicate it)
3. late          - hold a record back and send it much later (beyond the 10-minute lateness threshold)
4. reordered     - swap a record with a nearby one (pipeline must not let older
                   events overwrite newer current state)

Every faulted record lists its faults in ``record.faults``. The publisher sends
them as the Kafka header ``synthetic-fault``, so tests can compare what was
injected with what the pipeline detected. The payload itself is never marked.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from random import Random

from producer.records import OutgoingRecord

COMMON_INVALID_FAULTS = ("missing_fixture_id", "wrong_schema_version", "invalid_json")
LIVEGAME_INVALID_FAULTS = ("negative_clock", "unknown_status")
LIVEODDS_INVALID_FAULTS = ("non_positive_price",)

REORDER_DISTANCE = 4  # a reordered record swaps with one up to 4 positions away


@dataclass
class FaultSummary:
    """Counts of every fault injected, printed at the end of a run."""

    invalid_by_type: dict[str, int] = field(default_factory=dict)
    duplicates: int = 0
    late: int = 0
    reordered: int = 0

    def invalid_total(self) -> int:
        total = 0
        for count in self.invalid_by_type.values():
            total = total + count
        return total


def apply_faults(
    records: list[OutgoingRecord],
    rng: Random,
    invalid_rate: float,
    duplicate_rate: float,
    late_rate: float,
    out_of_order_rate: float,
    late_shift: int,
) -> tuple[list[OutgoingRecord], FaultSummary]:
    """Apply all fault types and return the new record list plus a summary."""
    summary = FaultSummary()

    for record in records:
        if rng.random() < invalid_rate:
            fault_name = make_invalid(record, rng)
            previous_count = summary.invalid_by_type.get(fault_name, 0)
            summary.invalid_by_type[fault_name] = previous_count + 1

    records = add_duplicates(records, rng, duplicate_rate, summary)
    records = delay_late_records(records, rng, late_rate, late_shift, summary)
    swap_nearby_records(records, rng, out_of_order_rate, summary)
    return records, summary


def make_invalid(record: OutgoingRecord, rng: Random) -> str:
    """Break one record in a random way that the pipeline must detect. Returns the fault name."""
    possible_faults = list(COMMON_INVALID_FAULTS)
    if record.payload["event_type"] == "livegame":
        possible_faults.extend(LIVEGAME_INVALID_FAULTS)
    else:
        possible_faults.extend(LIVEODDS_INVALID_FAULTS)

    fault_name = rng.choice(possible_faults)

    if fault_name == "missing_fixture_id":
        del record.payload["fixture_id"]
    elif fault_name == "wrong_schema_version":
        record.payload["schema_version"] = "0.9"
    elif fault_name == "invalid_json":
        # Cut the JSON text in half so it can no longer be parsed.
        full_text = record.value_text()
        record.raw_text = full_text[: len(full_text) // 2]
    elif fault_name == "negative_clock":
        record.payload["clock_seconds"] = -60
    elif fault_name == "unknown_status":
        record.payload["status"] = "unknown"
    elif fault_name == "non_positive_price":
        record.payload["decimal_price"] = 0.0

    record.faults.append(fault_name)
    return fault_name


def add_duplicates(
    records: list[OutgoingRecord], rng: Random, duplicate_rate: float, summary: FaultSummary
) -> list[OutgoingRecord]:
    """Return a new list where some records are followed by an exact copy (same event_id)."""
    result = []
    for record in records:
        result.append(record)
        if rng.random() < duplicate_rate:
            duplicate_faults = list(record.faults)
            duplicate_faults.append("duplicate")
            duplicate = OutgoingRecord(
                topic=record.topic,
                key=record.key,
                payload=copy.deepcopy(record.payload),
                faults=duplicate_faults,
                raw_text=record.raw_text,
            )
            result.append(duplicate)
            summary.duplicates = summary.duplicates + 1
    return result


def delay_late_records(
    records: list[OutgoingRecord], rng: Random, late_rate: float, late_shift: int, summary: FaultSummary
) -> list[OutgoingRecord]:
    """Hold some records back and send them ``late_shift`` positions later.

    Because event time moves 5 minutes per simulation step, holding a record back
    by several steps makes its event time more than 10 minutes older than the
    fixture's latest event time when it arrives.
    """
    result = []
    held_back = []  # list of [release_position, record]

    for position in range(len(records)):
        record = records[position]
        if rng.random() < late_rate:
            record.faults.append("late")
            held_back.append([position + late_shift, record])
            summary.late = summary.late + 1
        else:
            result.append(record)

        # Release any held-back records whose time has come.
        still_held = []
        for item in held_back:
            release_position = item[0]
            if release_position <= position:
                result.append(item[1])
            else:
                still_held.append(item)
        held_back = still_held

    # Anything still held at the end is sent last.
    for item in held_back:
        result.append(item[1])
    return result


def swap_nearby_records(
    records: list[OutgoingRecord], rng: Random, out_of_order_rate: float, summary: FaultSummary
) -> None:
    """Swap some records with a nearby record (changes the list in place)."""
    if out_of_order_rate <= 0 or len(records) < 2:
        return

    swap_count = int(len(records) * out_of_order_rate)
    if swap_count < 1:
        swap_count = 1

    for _ in range(swap_count):
        first = rng.randrange(len(records) - 1)
        second = first + rng.randint(1, REORDER_DISTANCE)
        if second >= len(records):
            second = len(records) - 1

        moved_record = records[first]
        records[first] = records[second]
        records[second] = moved_record

        if "reordered" not in moved_record.faults:
            moved_record.faults.append("reordered")
        summary.reordered = summary.reordered + 1
