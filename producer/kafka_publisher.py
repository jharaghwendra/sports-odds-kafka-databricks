"""Kafka connection settings and the publisher that sends records with delivery confirmation."""

from __future__ import annotations

import os

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from producer.records import OutgoingRecord

CONFLUENT_REQUIRED_SETTINGS = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET")
DEFAULT_LOCAL_BOOTSTRAP = "localhost:9092"
FAULT_HEADER = "synthetic-fault"


class PublishError(Exception):
    """Raised when Kafka cannot be reached or a topic is missing."""


def build_kafka_config(use_local_kafka: bool) -> dict:
    """Return the confluent-kafka settings for Confluent Cloud (default) or a local broker."""
    config = {
        "client.id": "sports-odds-producer",
        # Reliability: wait for all in-sync replicas, never create duplicates on retry.
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 30000,
        # Same key -> same partition as the Java client would choose (murmur2 hashing).
        "partitioner": "murmur2_random",
        # Small batching delay and compression: fewer, smaller network requests.
        "linger.ms": 20,
        "compression.type": "lz4",
    }

    if use_local_kafka:
        config["bootstrap.servers"] = os.getenv("KAFKA_LOCAL_BOOTSTRAP_SERVERS", DEFAULT_LOCAL_BOOTSTRAP)
        config["security.protocol"] = "PLAINTEXT"
        return config

    missing_settings = []
    for name in CONFLUENT_REQUIRED_SETTINGS:
        if not os.getenv(name):
            missing_settings.append(name)
    if missing_settings:
        raise PublishError(
            "Missing settings: " + ", ".join(missing_settings) + ". Copy .env.example to .env and fill it in, "
            "or use --local for a local Kafka broker."
        )

    config["bootstrap.servers"] = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    config["security.protocol"] = "SASL_SSL"
    config["sasl.mechanisms"] = "PLAIN"
    config["sasl.username"] = os.environ["KAFKA_API_KEY"]
    config["sasl.password"] = os.environ["KAFKA_API_SECRET"]
    return config


class KafkaPublisher:
    """Sends records to Kafka and counts a delivery receipt for every message."""

    def __init__(self, config: dict) -> None:
        self.producer = Producer(config)
        self.delivered = 0
        self.failed = 0
        self.first_errors = []  # keep the first few error messages for the report

    def check_topics_exist(self, topic_names: list[str], timeout_seconds: float) -> None:
        """Contact the cluster (proves login works) and check every topic exists."""
        try:
            metadata = self.producer.list_topics(timeout=timeout_seconds)
        except KafkaException as error:
            raise PublishError(f"Could not reach Kafka or log in: {error}") from error

        for topic_name in topic_names:
            if topic_name not in metadata.topics:
                raise PublishError(f"Topic '{topic_name}' does not exist on the cluster.")

    def on_delivery(self, error: KafkaError | None, message: Message) -> None:
        """Called once per message by the Kafka client with the delivery result (the 'receipt')."""
        if error is None:
            self.delivered = self.delivered + 1
            return
        self.failed = self.failed + 1
        if len(self.first_errors) < 5:
            self.first_errors.append(str(error))

    def send(self, record: OutgoingRecord) -> None:
        """Queue one record for sending. Waits briefly if the local send queue is full."""
        headers = []
        if record.faults:
            headers.append((FAULT_HEADER, ",".join(record.faults)))

        while True:
            try:
                self.producer.produce(
                    topic=record.topic,
                    key=record.key,
                    value=record.value_text(),
                    headers=headers,
                    on_delivery=self.on_delivery,
                )
                break
            except BufferError:
                # Local queue is full: let pending deliveries finish, then try again.
                self.producer.poll(1.0)

        # Serve any delivery receipts that are ready (does not wait).
        self.producer.poll(0)

    def finish(self, timeout_seconds: float) -> int:
        """Wait until every queued message has a receipt. Returns how many are still undelivered."""
        return self.producer.flush(timeout_seconds)
