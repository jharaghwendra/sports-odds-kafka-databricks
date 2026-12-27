"""Command-line entry point: simulate matches, inject faults, then print or publish the events.

Examples:
    python -m producer --dry-run --seed 42                 # print events, no Kafka needed
    python -m producer --seed 42                           # publish to the Kafka cluster in .env (Aiven)
    python -m producer --local                             # publish to local Kafka (localhost:9092)
    python -m producer --duplicates 0.05 --out-of-order 0.1 --invalid-rate 0.03 --late-rate 0.02
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import KafkaException
from dotenv import load_dotenv

from producer.faults import FaultSummary, apply_faults
from producer.kafka_publisher import KafkaPublisher, PublishError, build_kafka_config
from producer.records import OutgoingRecord
from producer.simulator import (
    EVENTS_PER_FIXTURE_STEP,
    STEP_SECONDS,
    STEPS_PER_MATCH,
    fixture_prefix_for,
    simulate_matches,
)

DEFAULT_LIVEGAME_TOPIC = "sports.livegame.v1"
DEFAULT_LIVEODDS_TOPIC = "sports.liveodds.v1"
LATE_DELAY_STEPS = 3  # late records arrive 3 steps (15 minutes of event time) after they were due


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m producer",
        description="Simulate football matches and produce live-game and live-odds events to Kafka.",
    )
    parser.add_argument("--fixtures", type=int, default=4, help="number of matches to simulate (default 4)")
    parser.add_argument(
        "--steps",
        type=int,
        default=STEPS_PER_MATCH,
        help=f"simulation steps of 5 match-minutes each; {STEPS_PER_MATCH} plays a full match (default)",
    )
    parser.add_argument("--seed", type=int, help="random seed; same seed + same --start-time = identical output")
    parser.add_argument(
        "--start-time",
        help="event time of the first step, ISO-8601 UTC, e.g. 2026-01-01T15:00:00Z "
        "(default: chosen so the simulated matches end now)",
    )
    parser.add_argument(
        "--fixture-prefix",
        help="prefix of the fixture IDs, e.g. 'fx-demo' gives fx-demo-0001 "
        "(default: built from the start time, e.g. fx-20261226T143000, so every run has new fixture IDs)",
    )
    parser.add_argument("--duplicates", type=float, default=0.0, metavar="RATE", help="share of records sent twice")
    parser.add_argument("--out-of-order", type=float, default=0.0, metavar="RATE", help="share of records swapped")
    parser.add_argument("--invalid-rate", type=float, default=0.0, metavar="RATE", help="share of records broken")
    parser.add_argument("--late-rate", type=float, default=0.0, metavar="RATE", help="share of records sent late")
    parser.add_argument("--interval-ms", type=int, default=0, help="pause between messages, to mimic a live feed")
    parser.add_argument(
        "--livegame-topic",
        default=os.getenv("KAFKA_LIVEGAME_TOPIC", DEFAULT_LIVEGAME_TOPIC),
        help=f"topic for live-game events (default: KAFKA_LIVEGAME_TOPIC or {DEFAULT_LIVEGAME_TOPIC})",
    )
    parser.add_argument(
        "--liveodds-topic",
        default=os.getenv("KAFKA_LIVEODDS_TOPIC", DEFAULT_LIVEODDS_TOPIC),
        help=f"topic for live-odds events (default: KAFKA_LIVEODDS_TOPIC or {DEFAULT_LIVEODDS_TOPIC})",
    )
    parser.add_argument("--local", action="store_true", help="use a local Kafka broker instead of the cloud cluster")
    parser.add_argument("--dry-run", action="store_true", help="print events as JSON lines instead of sending them")
    parser.add_argument("--timeout", type=float, default=30.0, help="seconds to wait for Kafka (default 30)")
    return parser.parse_args(argv)


def validate_args(args: argparse.Namespace) -> None:
    if args.fixtures < 1:
        raise ValueError("--fixtures must be at least 1")
    if args.steps < 1:
        raise ValueError("--steps must be at least 1")
    if args.interval_ms < 0:
        raise ValueError("--interval-ms cannot be negative")

    rates = {
        "--duplicates": args.duplicates,
        "--out-of-order": args.out_of_order,
        "--invalid-rate": args.invalid_rate,
        "--late-rate": args.late_rate,
    }
    for option_name, value in rates.items():
        if value < 0 or value > 1:
            raise ValueError(f"{option_name} must be between 0 and 1")


def choose_start_time(start_time_text: str | None, steps: int) -> datetime:
    """Use --start-time if given; otherwise start in the past so the matches end at the current time."""
    if start_time_text:
        parsed = datetime.fromisoformat(start_time_text.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    now = datetime.now(timezone.utc).replace(microsecond=0)
    return now - timedelta(seconds=steps * STEP_SECONDS)


def print_dry_run(records: list[OutgoingRecord]) -> None:
    """Print one JSON line per record: topic, key, value and any injected faults."""
    for record in records:
        if record.raw_text is not None:
            value = record.raw_text  # broken JSON is shown as plain text
        else:
            value = record.payload
        line = {"topic": record.topic, "key": record.key, "value": value, "faults": record.faults}
        print(json.dumps(line, separators=(",", ":")))


def print_summary(records: list[OutgoingRecord], summary: FaultSummary, args: argparse.Namespace) -> None:
    """Print run statistics to stderr, so stdout stays clean JSON lines in dry-run mode."""
    livegame_count = 0
    liveodds_count = 0
    for record in records:
        if record.payload["event_type"] == "livegame":
            livegame_count = livegame_count + 1
        else:
            liveodds_count = liveodds_count + 1

    print(
        f"Records: {len(records)} (livegame: {livegame_count} -> {args.livegame_topic}, "
        f"liveodds: {liveodds_count} -> {args.liveodds_topic})",
        file=sys.stderr,
    )
    print(
        f"Faults:  invalid={summary.invalid_total()} {summary.invalid_by_type}, duplicates={summary.duplicates}, "
        f"late={summary.late}, reordered={summary.reordered}",
        file=sys.stderr,
    )


def publish(records: list[OutgoingRecord], args: argparse.Namespace) -> int:
    """Send every record to Kafka and report delivery results. Returns the process exit code."""
    try:
        config = build_kafka_config(use_local_kafka=args.local)
        publisher = KafkaPublisher(config)
        publisher.check_topics_exist([args.livegame_topic, args.liveodds_topic], args.timeout)
    except PublishError as error:
        print(f"[FAIL] {error}", file=sys.stderr)
        return 2
    except KafkaException as error:
        print(f"[FAIL] Invalid Kafka configuration: {error}", file=sys.stderr)
        return 2

    if args.local:
        target = "local Kafka"
    else:
        target = "the Kafka cluster"
    print(f"[OK] Connected to {target}; topics found. Publishing {len(records)} records...", file=sys.stderr)

    for record in records:
        publisher.send(record)
        if args.interval_ms:
            time.sleep(args.interval_ms / 1000)

    undelivered = publisher.finish(args.timeout)
    failed = publisher.failed + undelivered

    if failed:
        print(f"[FAIL] {failed} of {len(records)} records were not delivered.", file=sys.stderr)
        for error_text in publisher.first_errors:
            print(f"       {error_text}", file=sys.stderr)
        return 1

    print(f"[OK] Delivered {publisher.delivered} of {len(records)} records.", file=sys.stderr)
    return 0


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    args = parse_args(argv)
    try:
        validate_args(args)
        start_time = choose_start_time(args.start_time, args.steps)
    except ValueError as error:
        print(f"Configuration error: {error}", file=sys.stderr)
        return 2

    # Unique fixture IDs per run (DD-18). Built from the start time, so the same --seed and --start-time
    # still give identical output.
    fixture_prefix = args.fixture_prefix

    if not fixture_prefix:
        fixture_prefix = fixture_prefix_for(start_time)

    rng = random.Random(args.seed)
    records = simulate_matches(
        fixture_count=args.fixtures,
        steps=args.steps,
        start_time=start_time,
        rng=rng,
        livegame_topic=args.livegame_topic,
        liveodds_topic=args.liveodds_topic,
        fixture_prefix=fixture_prefix,
    )

    late_shift = args.fixtures * EVENTS_PER_FIXTURE_STEP * LATE_DELAY_STEPS
    records, summary = apply_faults(
        records,
        rng,
        invalid_rate=args.invalid_rate,
        duplicate_rate=args.duplicates,
        late_rate=args.late_rate,
        out_of_order_rate=args.out_of_order,
        late_shift=late_shift,
    )

    if args.dry_run:
        print_dry_run(records)
        print_summary(records, summary, args)
        return 0

    print_summary(records, summary, args)
    return publish(records, args)


if __name__ == "__main__":
    raise SystemExit(main())
