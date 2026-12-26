"""Connectivity check: publish test messages to the cloud Kafka cluster (Aiven; Confluent Cloud until DD-17).

Reads credentials from a local, git-ignored ``.env`` (see ``.env.example``),
verifies authentication and topic metadata, publishes N small JSON messages and
reports the partition/offset of each delivery. Never prints credentials.

Usage:
    python tools/connectivity/send_test_message.py --count 3
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import KafkaError, KafkaException, Message, Producer
from dotenv import load_dotenv

REQUIRED_ENV = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_USERNAME", "KAFKA_PASSWORD")
DEFAULT_SASL_MECHANISM = "SCRAM-SHA-256"


class DeliveryTracker:
    """Collects one delivery result ('receipt') per message sent."""

    def __init__(self) -> None:
        self.results = []  # list of (succeeded, detail_text)

    def on_delivery(self, error: KafkaError | None, message: Message) -> None:
        if error is not None:
            self.results.append((False, str(error)))
        else:
            detail = f"partition={message.partition()} offset={message.offset()}"
            self.results.append((True, detail))

    def failed_count(self) -> int:
        failed = 0
        for succeeded, _detail in self.results:
            if not succeeded:
                failed = failed + 1
        return failed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--topic", default=None, help="Defaults to KAFKA_CONNECTIVITY_TOPIC or connectivity.test")
    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=30.0, help="Seconds to wait for metadata and delivery")
    return parser.parse_args()


def build_config() -> dict:
    missing = []
    for name in REQUIRED_ENV:
        if not os.getenv(name):
            missing.append(name)

    if missing:
        raise SystemExit(
            "Missing environment variables: " + ", ".join(missing) + ". Copy .env.example to .env and fill it in."
        )

    config = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": os.getenv("KAFKA_SASL_MECHANISM", DEFAULT_SASL_MECHANISM),
        "sasl.username": os.environ["KAFKA_USERNAME"],
        "sasl.password": os.environ["KAFKA_PASSWORD"],
        "client.id": "sports-odds-connectivity-check",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
    }

    # Aiven's own CA certificate (ca.pem); without it the system's trusted CAs are used.
    ca_location = os.getenv("KAFKA_SSL_CA_LOCATION")

    if ca_location:
        config["ssl.ca.location"] = ca_location

    return config


def main() -> int:
    load_dotenv()
    args = parse_args()
    topic = args.topic
    if topic is None:
        topic = os.getenv("KAFKA_CONNECTIVITY_TOPIC", "connectivity.test")
    producer = Producer(build_config())

    # 1. Authentication + topic existence (fails fast on bad key/secret or wrong bootstrap).
    try:
        metadata = producer.list_topics(timeout=args.timeout)
    except KafkaException as exc:
        print(f"[FAIL] Could not fetch cluster metadata: {exc}", file=sys.stderr)
        return 1
    if topic not in metadata.topics:
        print(f"[FAIL] Authenticated, but topic '{topic}' does not exist.", file=sys.stderr)
        return 1
    partitions = len(metadata.topics[topic].partitions)
    print(f"[OK] Authenticated; topic '{topic}' found with {partitions} partition(s).")

    # 2. Publish and confirm every delivery.
    check_id = str(uuid.uuid4())
    tracker = DeliveryTracker()

    for seq in range(1, args.count + 1):
        value = {
            "check_id": check_id,
            "seq": seq,
            "sent_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "source": "local-connectivity-check",
        }
        producer.produce(topic, key=f"connectivity-{seq}", value=json.dumps(value), on_delivery=tracker.on_delivery)
    remaining = producer.flush(args.timeout)

    for succeeded, detail in tracker.results:
        if succeeded:
            print(f"[OK] {detail}")
        else:
            print(f"[FAIL] {detail}")

    failed = tracker.failed_count() + remaining
    if failed:
        print(f"[FAIL] {failed} of {args.count} message(s) not delivered.", file=sys.stderr)
        return 1
    print(f"[OK] Delivered {args.count} message(s). check_id={check_id}")
    print("     Use this check_id to find the messages in the Databricks notebook.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
