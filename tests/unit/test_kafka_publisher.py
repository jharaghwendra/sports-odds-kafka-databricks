"""Unit tests for producer/kafka_publisher.py: connection settings and delivery receipts (no network)."""

from __future__ import annotations

import pytest

from producer.kafka_publisher import KafkaPublisher, PublishError, build_kafka_config

CONFLUENT_VARIABLES = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET")


@pytest.fixture
def confluent_env(monkeypatch):
    """Set dummy Confluent settings for one test (real .env values are never used)."""
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "pkc-test.example.confluent.cloud:9092")
    monkeypatch.setenv("KAFKA_API_KEY", "test-key")
    monkeypatch.setenv("KAFKA_API_SECRET", "test-secret")


@pytest.fixture
def no_confluent_env(monkeypatch):
    for name in CONFLUENT_VARIABLES:
        monkeypatch.delenv(name, raising=False)


def test_confluent_config_uses_sasl_ssl(confluent_env):
    config = build_kafka_config(use_local_kafka=False)

    assert config["bootstrap.servers"] == "pkc-test.example.confluent.cloud:9092"
    assert config["security.protocol"] == "SASL_SSL"
    assert config["sasl.mechanisms"] == "PLAIN"
    assert config["sasl.username"] == "test-key"
    assert config["sasl.password"] == "test-secret"


def test_reliability_settings_are_always_on(confluent_env):
    for use_local_kafka in (False, True):
        config = build_kafka_config(use_local_kafka=use_local_kafka)
        assert config["acks"] == "all"
        assert config["enable.idempotence"] is True
        assert config["partitioner"] == "murmur2_random"


def test_local_config_has_no_credentials(no_confluent_env, monkeypatch):
    monkeypatch.delenv("KAFKA_LOCAL_BOOTSTRAP_SERVERS", raising=False)

    config = build_kafka_config(use_local_kafka=True)

    assert config["bootstrap.servers"] == "localhost:9092"
    assert config["security.protocol"] == "PLAINTEXT"
    assert "sasl.username" not in config
    assert "sasl.password" not in config


def test_local_bootstrap_can_be_overridden(monkeypatch):
    monkeypatch.setenv("KAFKA_LOCAL_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
    config = build_kafka_config(use_local_kafka=True)
    assert config["bootstrap.servers"] == "127.0.0.1:19092"


def test_missing_confluent_settings_are_listed(no_confluent_env):
    with pytest.raises(PublishError) as error_info:
        build_kafka_config(use_local_kafka=False)

    message = str(error_info.value)
    for name in CONFLUENT_VARIABLES:
        assert name in message


def test_error_message_never_contains_the_secret(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "pkc-test.example.confluent.cloud:9092")
    monkeypatch.setenv("KAFKA_API_KEY", "test-key")
    monkeypatch.delenv("KAFKA_API_SECRET", raising=False)

    with pytest.raises(PublishError) as error_info:
        build_kafka_config(use_local_kafka=False)

    assert "test-key" not in str(error_info.value)


def make_offline_publisher() -> KafkaPublisher:
    """A publisher that is never used to send; log_level 0 silences connection attempts."""
    return KafkaPublisher({"bootstrap.servers": "localhost:9092", "log_level": 0})


def test_delivery_receipts_are_counted():
    publisher = make_offline_publisher()

    publisher.on_delivery(None, None)
    publisher.on_delivery(None, None)
    publisher.on_delivery("broker rejected message", None)

    assert publisher.delivered == 2
    assert publisher.failed == 1
    assert publisher.first_errors == ["broker rejected message"]


def test_only_the_first_five_errors_are_kept():
    publisher = make_offline_publisher()
    for number in range(8):
        publisher.on_delivery(f"error {number}", None)

    assert publisher.failed == 8
    assert len(publisher.first_errors) == 5
