"""Command-line entry point: simulate matches, inject faults, then print or publish the messages.

Examples:
    python -m producer --dry-run --seed 42                 # print messages at once, no Kafka needed
    python -m producer --seed 42                           # publish at once to the Kafka cluster in .env (Aiven)
    python -m producer --speed 10                          # publish like a live feed, 10x faster than real time
    python -m producer --speed 1                           # publish in real time: a match takes about 2 hours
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
from producer.simulator import MATCH_MINUTES_ESTIMATE, SimulationSettings, fixture_prefix_for, simulate_matches

DEFAULT_LIVEGAME_TOPIC = "sports.livegame.v1"
DEFAULT_LIVEODDS_TOPIC = "sports.liveodds.v1"
LATE_DELAY_MINUTES = 15  # late records arrive about 15 minutes of event time after they were due
PROGRESS_EVERY_SECONDS = 10  # a paced run prints a progress line this often (wall-clock seconds)
SCENARIO_NAMES = (
    "goal_cancelled",
    "card_deleted",
    "recovery_update",
    "scout_disconnected",
    "sent_after_reconnect",
    "abandoned",
    "producer_down",
    "incorrect_odds",
    "cancel_widened",
    "late_goal",
    "settlement_rolled_back",
)


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m producer",
        description="Simulate football matches and produce live-game and live-odds messages (contract 2.0) to Kafka.",
    )
    parser.add_argument("--fixtures", type=int, default=4, help="number of matches to simulate (default 4)")
    parser.add_argument(
        "--speed",
        type=float,
        default=0.0,
        help="pacing: 0 sends everything at once (default), 1 sends in real time, 10 sends 10x faster",
    )
    parser.add_argument("--seed", type=int, help="random seed; same seed + same --start-time = identical output")
    parser.add_argument(
        "--start-time",
        help="event time of the first pre-match update, ISO-8601 UTC, e.g. 2026-01-01T15:00:00Z "
        "(default: now with --speed above 0, otherwise chosen so the matches end about now)",
    )
    parser.add_argument(
        "--fixture-prefix",
        help="prefix of the fixture IDs, e.g. 'fx-demo' gives fx-demo-0001 "
        "(default: built from the start time, e.g. fx-20261226T143000, so every run has new fixture IDs)",
    )
    parser.add_argument(
        "--knockout-rate", type=float, default=0.5, metavar="RATE", help="share of cup matches (extra time possible)"
    )
    parser.add_argument(
        "--deep-coverage-rate",
        type=float,
        default=0.5,
        metavar="RATE",
        help="share of matches with deep coverage: attacks, shots, set pieces, possession and pitch positions",
    )
    parser.add_argument(
        "--var-rate", type=float, default=0.8, metavar="RATE", help="share of matches with a video referee (VAR)"
    )
    parser.add_argument(
        "--delay-rate", type=float, default=0.1, metavar="RATE", help="share of matches that kick off 5-15 minutes late"
    )
    parser.add_argument(
        "--interruption-rate",
        type=float,
        default=0.15,
        metavar="RATE",
        help="share of matches with a temporary interruption (water break, injury, ...)",
    )
    parser.add_argument(
        "--goal-cancel-rate", type=float, default=0.05, metavar="RATE", help="share of goals cancelled by VAR"
    )
    parser.add_argument(
        "--card-delete-rate",
        type=float,
        default=0.03,
        metavar="RATE",
        help="share of yellow cards entered by mistake and deleted",
    )
    parser.add_argument(
        "--recovery-rate", type=float, default=0.0, metavar="RATE", help="share of matches with a recovery full update"
    )
    parser.add_argument(
        "--scout-disconnect-rate",
        type=float,
        default=0.0,
        metavar="RATE",
        help="share of matches whose scout goes offline for 2-5 minutes; held updates arrive late",
    )
    parser.add_argument("--abandon-rate", type=float, default=0.0, metavar="RATE", help="share of matches abandoned")
    parser.add_argument(
        "--producer-down-rate",
        type=float,
        default=0.0,
        metavar="RATE",
        help="chance that the live odds producer goes down once for 40-90 s (no alive, then a recovery)",
    )
    parser.add_argument(
        "--incorrect-odds-rate",
        type=float,
        default=0.0,
        metavar="RATE",
        help="share of matches with wrong prices for 30-90 s; the bets taken meanwhile are cancelled",
    )
    parser.add_argument(
        "--late-goal-rate",
        type=float,
        default=0.0,
        metavar="RATE",
        help="share of goals the feed learns about 15-30 s late; the bets taken meanwhile are cancelled",
    )
    parser.add_argument("--duplicates", type=float, default=0.0, metavar="RATE", help="share of records sent twice")
    parser.add_argument("--out-of-order", type=float, default=0.0, metavar="RATE", help="share of records swapped")
    parser.add_argument("--invalid-rate", type=float, default=0.0, metavar="RATE", help="share of records broken")
    parser.add_argument("--late-rate", type=float, default=0.0, metavar="RATE", help="share of records sent late")
    parser.add_argument(
        "--livegame-topic",
        default=os.getenv("KAFKA_LIVEGAME_TOPIC", DEFAULT_LIVEGAME_TOPIC),
        help=f"topic for live-game messages (default: KAFKA_LIVEGAME_TOPIC or {DEFAULT_LIVEGAME_TOPIC})",
    )
    parser.add_argument(
        "--liveodds-topic",
        default=os.getenv("KAFKA_LIVEODDS_TOPIC", DEFAULT_LIVEODDS_TOPIC),
        help=f"topic for live-odds messages (default: KAFKA_LIVEODDS_TOPIC or {DEFAULT_LIVEODDS_TOPIC})",
    )
    parser.add_argument("--local", action="store_true", help="use a local Kafka broker instead of the cloud cluster")
    parser.add_argument("--dry-run", action="store_true", help="print messages as JSON lines instead of sending them")
    parser.add_argument("--timeout", type=float, default=30.0, help="seconds to wait for Kafka (default 30)")
    return parser.parse_args(argv)


def validate_args(args: argparse.Namespace) -> None:
    if args.fixtures < 1:
        raise ValueError("--fixtures must be at least 1")
    if args.speed < 0:
        raise ValueError("--speed cannot be negative")

    rates = {
        "--knockout-rate": args.knockout_rate,
        "--deep-coverage-rate": args.deep_coverage_rate,
        "--var-rate": args.var_rate,
        "--delay-rate": args.delay_rate,
        "--interruption-rate": args.interruption_rate,
        "--goal-cancel-rate": args.goal_cancel_rate,
        "--card-delete-rate": args.card_delete_rate,
        "--recovery-rate": args.recovery_rate,
        "--scout-disconnect-rate": args.scout_disconnect_rate,
        "--abandon-rate": args.abandon_rate,
        "--producer-down-rate": args.producer_down_rate,
        "--incorrect-odds-rate": args.incorrect_odds_rate,
        "--late-goal-rate": args.late_goal_rate,
        "--duplicates": args.duplicates,
        "--out-of-order": args.out_of_order,
        "--invalid-rate": args.invalid_rate,
        "--late-rate": args.late_rate,
    }

    for option_name, value in rates.items():
        if value < 0 or value > 1:
            raise ValueError(f"{option_name} must be between 0 and 1")


def choose_start_time(start_time_text: str | None, speed: float) -> datetime:
    """Use --start-time if given. Otherwise start now for a paced run, or in the past so an instant run ends now."""
    if start_time_text:
        parsed = datetime.fromisoformat(start_time_text.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        # Example: "2026-01-01T15:00:00Z" returns datetime(2026, 1, 1, 15, 0, tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    now = datetime.now(timezone.utc).replace(microsecond=0)

    if speed > 0:
        return now

    return now - timedelta(minutes=MATCH_MINUTES_ESTIMATE)


def parse_event_time(record: OutgoingRecord) -> datetime:
    text = record.payload["provider_event_time"]
    # Example: a record sent at "2026-01-01T15:10:00.000Z" returns datetime(2026, 1, 1, 15, 10, tzinfo=timezone.utc)
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


def late_shift_for(records: list[OutgoingRecord], late_minutes: int) -> int:
    """How many positions hold a late record back: the number of records in `late_minutes` of event time."""
    if len(records) < 2:
        return 1

    first_time = parse_event_time(records[0])
    last_time = parse_event_time(records[-1])
    run_minutes = (last_time - first_time).total_seconds() / 60

    if run_minutes <= 0:
        return 1

    records_per_minute = len(records) / run_minutes

    # Example: 3,000 records over 120 minutes and late_minutes 15 return 375
    return max(1, int(records_per_minute * late_minutes))


def seconds_to_wait(first_event_time: datetime, event_time: datetime, speed: float, seconds_elapsed: float) -> float:
    """How long to wait before sending a record, so the feed keeps pace with event time.

    A record is due (event time - first event time) / speed seconds after the run started. Late and
    reordered records are already due, so they never wait.
    """
    if speed <= 0:
        return 0.0

    due_after = (event_time - first_event_time).total_seconds() / speed
    wait = due_after - seconds_elapsed

    if wait < 0:
        return 0.0

    # Example: a record 60 s of event time after the first one, at --speed 10, 2 s into the run, returns 4.0
    return wait


def print_record(record: OutgoingRecord) -> None:
    """Print one JSON line: topic, key, value and any injected faults."""
    if record.raw_text is not None:
        value = record.raw_text  # broken JSON is shown as plain text
    else:
        value = record.payload
    line = {"topic": record.topic, "key": record.key, "value": value, "faults": record.faults}
    print(json.dumps(line, separators=(",", ":")), flush=True)


def progress_line(sent: int, total: int, event_time: datetime) -> str:
    """One progress line for a paced run, e.g. while a consumer is watching the topic."""
    percent = int(sent * 100 / total)
    line = f"[producer] sent {sent} of {total} records ({percent}%), event time {event_time:%H:%M:%S}"

    # Example: progress_line(340, 2723, 13:22:10) -> "[producer] sent 340 of 2723 records (12%), event time 13:22:10"
    return line


def send_paced(records: list[OutgoingRecord], speed: float, send_one) -> int:
    """Give every record to send_one (a function), waiting between records as --speed asks. Returns the count sent.

    A paced run (--speed above 0) prints a progress line to stderr every PROGRESS_EVERY_SECONDS.
    """
    if not records:
        return 0

    first_event_time = parse_event_time(records[0])
    run_started = time.monotonic()
    next_progress_at = PROGRESS_EVERY_SECONDS
    sent = 0

    for record in records:
        event_time = parse_event_time(record)
        seconds_elapsed = time.monotonic() - run_started
        wait = seconds_to_wait(first_event_time, event_time, speed, seconds_elapsed)
        if wait > 0:
            time.sleep(wait)

        send_one(record)
        sent = sent + 1

        seconds_elapsed = time.monotonic() - run_started
        if speed > 0 and seconds_elapsed >= next_progress_at:
            print(progress_line(sent, len(records), event_time), file=sys.stderr, flush=True)
            next_progress_at = seconds_elapsed + PROGRESS_EVERY_SECONDS

    # Example: 3,000 records sent returns 3000
    return sent


def count_scenarios(records: list[OutgoingRecord]) -> dict[str, int]:
    counts = {}

    for name in SCENARIO_NAMES:
        counts[name] = 0

    for record in records:
        for fault in record.faults:
            if fault in counts:
                counts[fault] = counts[fault] + 1

    # Example: {"goal_cancelled": 1, "recovery_update": 0, "abandoned": 0}
    return counts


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
    print(f"Scenarios: {count_scenarios(records)}", file=sys.stderr)
    print(
        f"Faults:  invalid={summary.invalid_total()} {summary.invalid_by_type}, duplicates={summary.duplicates}, "
        f"late={summary.late}, reordered={summary.reordered}",
        file=sys.stderr,
    )

    if args.speed > 0 and records:
        event_minutes = (parse_event_time(records[-1]) - parse_event_time(records[0])).total_seconds() / 60
        print(f"Pacing:  --speed {args.speed:g}, about {event_minutes / args.speed:.0f} minutes", file=sys.stderr)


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

    try:
        send_paced(records, args.speed, publisher.send)
    except KeyboardInterrupt:
        # Ctrl+C during a long paced run: stop sending, but still wait for what was already sent.
        print("[STOP] Interrupted; waiting for the records already sent.", file=sys.stderr)

    undelivered = publisher.finish(args.timeout)
    failed = publisher.failed + undelivered

    if failed:
        print(f"[FAIL] {failed} records were not delivered.", file=sys.stderr)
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
        start_time = choose_start_time(args.start_time, args.speed)
    except ValueError as error:
        print(f"Configuration error: {error}", file=sys.stderr)
        return 2

    # Unique fixture IDs per run (DD-18). Built from the start time, so the same --seed and --start-time
    # still give identical output.
    fixture_prefix = args.fixture_prefix

    if not fixture_prefix:
        fixture_prefix = fixture_prefix_for(start_time)

    settings = SimulationSettings(
        knockout_rate=args.knockout_rate,
        deep_coverage_rate=args.deep_coverage_rate,
        var_rate=args.var_rate,
        delay_rate=args.delay_rate,
        interruption_rate=args.interruption_rate,
        goal_cancel_rate=args.goal_cancel_rate,
        card_delete_rate=args.card_delete_rate,
        recovery_rate=args.recovery_rate,
        scout_disconnect_rate=args.scout_disconnect_rate,
        abandon_rate=args.abandon_rate,
        producer_down_rate=args.producer_down_rate,
        incorrect_odds_rate=args.incorrect_odds_rate,
        late_goal_rate=args.late_goal_rate,
    )
    rng = random.Random(args.seed)
    records = simulate_matches(
        fixture_count=args.fixtures,
        start_time=start_time,
        rng=rng,
        livegame_topic=args.livegame_topic,
        liveodds_topic=args.liveodds_topic,
        fixture_prefix=fixture_prefix,
        settings=settings,
    )

    records, summary = apply_faults(
        records,
        rng,
        invalid_rate=args.invalid_rate,
        duplicate_rate=args.duplicates,
        late_rate=args.late_rate,
        out_of_order_rate=args.out_of_order,
        late_shift=late_shift_for(records, LATE_DELAY_MINUTES),
    )

    print_summary(records, summary, args)

    if args.dry_run:
        send_paced(records, args.speed, print_record)
        return 0

    return publish(records, args)


if __name__ == "__main__":
    raise SystemExit(main())
