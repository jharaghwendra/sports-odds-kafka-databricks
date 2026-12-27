"""Unit tests for producer/cli.py: option checks, dry-run output and exit codes, using a fake Kafka publisher."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from producer import cli
from producer.kafka_publisher import PublishError

DRY_RUN_ARGS = ["--dry-run", "--seed", "42", "--fixtures", "1", "--steps", "2", "--start-time", "2026-01-01T15:00:00Z"]


def skip_dotenv(*args, **kwargs):
    """Stand-in for load_dotenv, so tests never read the developer's real .env file."""
    return False


@pytest.fixture(autouse=True)
def isolate_environment(monkeypatch):
    monkeypatch.setattr(cli, "load_dotenv", skip_dotenv)
    monkeypatch.delenv("KAFKA_LIVEGAME_TOPIC", raising=False)
    monkeypatch.delenv("KAFKA_LIVEODDS_TOPIC", raising=False)


# ---------- fake Kafka publishers (no network) ----------


class FakePublisher:
    """Pretends to send: every record is 'delivered'. Remembers the last instance for assertions."""

    last_instance = None

    def __init__(self, config):
        self.config = config
        self.sent_records = []
        self.delivered = 0
        self.failed = 0
        self.first_errors = []
        FakePublisher.last_instance = self

    def check_topics_exist(self, topic_names, timeout_seconds):
        self.checked_topics = topic_names

    def send(self, record):
        self.sent_records.append(record)
        self.delivered = self.delivered + 1

    def finish(self, timeout_seconds):
        return 0


class UndeliveredPublisher(FakePublisher):
    """Pretends two messages never got a delivery receipt."""

    def finish(self, timeout_seconds):
        return 2


class MissingTopicPublisher(FakePublisher):
    def check_topics_exist(self, topic_names, timeout_seconds):
        raise PublishError("Topic 'sports.livegame.v1' does not exist on the cluster.")


def fake_build_kafka_config(use_local_kafka):
    return {"use_local_kafka": use_local_kafka}


def use_fake_kafka(monkeypatch, publisher_class):
    monkeypatch.setattr(cli, "build_kafka_config", fake_build_kafka_config)
    monkeypatch.setattr(cli, "KafkaPublisher", publisher_class)


# ---------- option validation ----------


@pytest.mark.parametrize(
    "bad_args",
    [
        ["--fixtures", "0"],
        ["--steps", "0"],
        ["--interval-ms", "-1"],
        ["--duplicates", "1.5"],
        ["--out-of-order", "-0.1"],
        ["--invalid-rate", "2"],
        ["--late-rate", "1.01"],
    ],
)
def test_invalid_options_are_rejected(bad_args):
    args = cli.parse_args(bad_args)
    with pytest.raises(ValueError):
        cli.validate_args(args)


def test_default_options_are_valid():
    args = cli.parse_args([])
    cli.validate_args(args)
    assert args.fixtures == 4
    assert args.steps == 21
    assert args.livegame_topic == "sports.livegame.v1"
    assert args.liveodds_topic == "sports.liveodds.v1"


def test_bad_option_returns_exit_code_2(capsys):
    exit_code = cli.main(["--dry-run", "--duplicates", "1.5"])
    assert exit_code == 2
    assert "Configuration error" in capsys.readouterr().err


def test_bad_start_time_returns_exit_code_2():
    assert cli.main(["--dry-run", "--start-time", "not-a-date"]) == 2


# ---------- start time ----------


def test_start_time_with_z_suffix_is_utc():
    start = cli.choose_start_time("2026-01-01T15:00:00Z", steps=21)
    assert start == datetime(2026, 1, 1, 15, 0, 0, tzinfo=timezone.utc)


def test_default_start_time_makes_matches_end_now():
    start = cli.choose_start_time(None, steps=21)
    expected = datetime.now(timezone.utc) - timedelta(seconds=21 * 300)
    difference = abs((start - expected).total_seconds())
    assert difference < 5


# ---------- dry run ----------


def test_dry_run_prints_one_json_line_per_record(capsys):
    exit_code = cli.main(DRY_RUN_ARGS)
    output = capsys.readouterr()

    assert exit_code == 0
    lines = output.out.strip().splitlines()
    assert len(lines) == 1 * 2 * 4

    for line in lines:
        parsed = json.loads(line)
        assert set(parsed.keys()) == {"topic", "key", "value", "faults"}
        assert parsed["key"] == "fx-20260101T150000-0001"
    assert "Records: 8" in output.err


# ---------- fixture IDs ----------


def first_key(capsys, argv: list[str]) -> str:
    """Run a dry run and return the Kafka key (the fixture_id) of the first record."""
    cli.main(argv)
    first_line = capsys.readouterr().out.splitlines()[0]
    return json.loads(first_line)["key"]


def test_fixture_ids_come_from_the_start_time_by_default(capsys):
    key = first_key(capsys, DRY_RUN_ARGS)
    assert key == "fx-20260101T150000-0001"


def test_runs_with_different_start_times_get_different_fixture_ids(capsys):
    # Same as DRY_RUN_ARGS, but the matches start one hour later.
    later_run_args = list(DRY_RUN_ARGS)
    later_run_args[-1] = "2026-01-01T16:00:00Z"

    first_run_key = first_key(capsys, DRY_RUN_ARGS)
    later_run_key = first_key(capsys, later_run_args)

    assert first_run_key != later_run_key


def test_fixture_prefix_can_be_overridden(capsys):
    key = first_key(capsys, DRY_RUN_ARGS + ["--fixture-prefix", "fx-demo"])
    assert key == "fx-demo-0001"


def test_dry_run_output_is_reproducible(capsys):
    cli.main(DRY_RUN_ARGS)
    first_output = capsys.readouterr().out
    cli.main(DRY_RUN_ARGS)
    second_output = capsys.readouterr().out
    assert first_output == second_output


def test_dry_run_never_contacts_kafka(monkeypatch):
    use_fake_kafka(monkeypatch, MissingTopicPublisher)  # would fail if it were used
    assert cli.main(DRY_RUN_ARGS) == 0


# ---------- publishing (fake Kafka) ----------


def test_successful_publish_returns_exit_code_0(monkeypatch, capsys):
    use_fake_kafka(monkeypatch, FakePublisher)

    exit_code = cli.main(["--seed", "1", "--fixtures", "2", "--steps", "3"])

    assert exit_code == 0
    publisher = FakePublisher.last_instance
    assert len(publisher.sent_records) == 2 * 3 * 4
    assert publisher.checked_topics == ["sports.livegame.v1", "sports.liveodds.v1"]
    assert "Delivered 24 of 24" in capsys.readouterr().err


def test_local_flag_is_passed_to_the_config(monkeypatch):
    use_fake_kafka(monkeypatch, FakePublisher)
    cli.main(["--local", "--fixtures", "1", "--steps", "1"])
    assert FakePublisher.last_instance.config == {"use_local_kafka": True}


def test_undelivered_messages_return_exit_code_1(monkeypatch, capsys):
    use_fake_kafka(monkeypatch, UndeliveredPublisher)

    exit_code = cli.main(["--fixtures", "1", "--steps", "1"])

    assert exit_code == 1
    assert "not delivered" in capsys.readouterr().err


def test_missing_topic_returns_exit_code_2(monkeypatch, capsys):
    use_fake_kafka(monkeypatch, MissingTopicPublisher)

    exit_code = cli.main(["--fixtures", "1", "--steps", "1"])

    assert exit_code == 2
    assert "does not exist" in capsys.readouterr().err


def test_topic_options_override_defaults(monkeypatch):
    use_fake_kafka(monkeypatch, FakePublisher)
    cli.main(["--fixtures", "1", "--steps", "1", "--livegame-topic", "test.game", "--liveodds-topic", "test.odds"])

    publisher = FakePublisher.last_instance
    assert publisher.checked_topics == ["test.game", "test.odds"]
    for record in publisher.sent_records:
        assert record.topic in ("test.game", "test.odds")
