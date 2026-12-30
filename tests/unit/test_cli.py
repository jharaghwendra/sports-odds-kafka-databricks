"""Unit tests for producer/cli.py: option checks, pacing, dry-run output and exit codes, with a fake Kafka publisher."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from producer import cli
from producer.kafka_publisher import PublishError
from tests.helpers import is_fixture_key, make_records

DRY_RUN_ARGS = ["--dry-run", "--seed", "42", "--fixtures", "1", "--start-time", "2026-01-01T15:00:00Z"]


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


class FakeClock:
    """Stands in for time.monotonic() and time.sleep(): sleeping moves the fake clock forward at once."""

    def __init__(self) -> None:
        self.now = 0.0
        self.total_slept = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now = self.now + seconds
        self.total_slept = self.total_slept + seconds


def use_fake_clock(monkeypatch) -> FakeClock:
    clock = FakeClock()
    monkeypatch.setattr(cli.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(cli.time, "sleep", clock.sleep)
    return clock


def records_line(error_text: str) -> int:
    """The record count from the 'Records: N (...)' summary line."""
    for line in error_text.splitlines():
        if line.startswith("Records: "):
            return int(line.split()[1])
    raise AssertionError("no Records line")


# ---------- option validation ----------


@pytest.mark.parametrize(
    "bad_args",
    [
        ["--fixtures", "0"],
        ["--speed", "-1"],
        ["--knockout-rate", "1.5"],
        ["--deep-coverage-rate", "1.5"],
        ["--var-rate", "1.2"],
        ["--delay-rate", "-0.1"],
        ["--interruption-rate", "-0.5"],
        ["--goal-cancel-rate", "-0.1"],
        ["--recovery-rate", "2"],
        ["--abandon-rate", "1.01"],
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
    assert args.speed == 0.0
    assert args.knockout_rate == 0.5
    assert args.deep_coverage_rate == 0.5
    assert args.var_rate == 0.8
    assert args.delay_rate == 0.1
    assert args.interruption_rate == 0.15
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
    start = cli.choose_start_time("2026-01-01T15:00:00Z", speed=0)
    assert start == datetime(2026, 1, 1, 15, 0, 0, tzinfo=timezone.utc)


def test_instant_run_starts_in_the_past_so_matches_end_about_now():
    start = cli.choose_start_time(None, speed=0)
    expected = datetime.now(timezone.utc) - timedelta(minutes=cli.MATCH_MINUTES_ESTIMATE)
    assert abs((start - expected).total_seconds()) < 5


def test_paced_run_starts_now():
    start = cli.choose_start_time(None, speed=10)
    assert abs((start - datetime.now(timezone.utc)).total_seconds()) < 5


# ---------- pacing ----------


def test_seconds_to_wait():
    first = datetime(2026, 1, 1, 15, 0, 0, tzinfo=timezone.utc)
    one_minute_later = first + timedelta(minutes=1)

    assert cli.seconds_to_wait(first, one_minute_later, speed=10, seconds_elapsed=2) == 4.0
    assert cli.seconds_to_wait(first, one_minute_later, speed=1, seconds_elapsed=0) == 60.0
    assert cli.seconds_to_wait(first, one_minute_later, speed=0, seconds_elapsed=0) == 0.0
    assert cli.seconds_to_wait(first, one_minute_later, speed=10, seconds_elapsed=30) == 0.0  # already due


def test_speed_zero_never_waits(monkeypatch):
    clock = use_fake_clock(monkeypatch)
    sent = []
    cli.send_paced(make_records(fixture_count=1), 0, sent.append)
    assert clock.total_slept == 0
    assert len(sent) > 0


def test_paced_run_takes_event_time_divided_by_speed(monkeypatch):
    clock = use_fake_clock(monkeypatch)
    records = make_records(fixture_count=1)
    event_seconds = (cli.parse_event_time(records[-1]) - cli.parse_event_time(records[0])).total_seconds()

    sent_count = cli.send_paced(records, 60, FakePublisher(None).send)

    assert sent_count == len(records)
    assert clock.total_slept == pytest.approx(event_seconds / 60, abs=0.01)


def test_paced_run_prints_progress_every_ten_seconds(monkeypatch, capsys):
    use_fake_clock(monkeypatch)
    records = make_records(fixture_count=1)
    event_seconds = (cli.parse_event_time(records[-1]) - cli.parse_event_time(records[0])).total_seconds()

    cli.send_paced(records, 60, FakePublisher(None).send)

    progress_lines = []
    for line in capsys.readouterr().err.splitlines():
        if line.startswith("[producer] sent "):
            progress_lines.append(line)
    # The run takes event_seconds / 60 seconds on the clock; one line per 10 s (give or take one).
    expected_lines = int(event_seconds / 60 / cli.PROGRESS_EVERY_SECONDS)
    assert abs(len(progress_lines) - expected_lines) <= 1
    assert " of " + str(len(records)) + " records (" in progress_lines[0]
    assert ", event time " in progress_lines[0]


def test_unpaced_run_prints_no_progress(monkeypatch, capsys):
    use_fake_clock(monkeypatch)
    cli.send_paced(make_records(fixture_count=1), 0, FakePublisher(None).send)
    assert "[producer] sent " not in capsys.readouterr().err


def test_progress_line():
    event_time = datetime(2026, 12, 30, 13, 22, 10, tzinfo=timezone.utc)
    line = cli.progress_line(340, 2723, event_time)
    assert line == "[producer] sent 340 of 2723 records (12%), event time 13:22:10"


def test_late_shift_covers_the_requested_minutes():
    records = make_records(fixture_count=1)
    run_minutes = (cli.parse_event_time(records[-1]) - cli.parse_event_time(records[0])).total_seconds() / 60
    shift = cli.late_shift_for(records, 15)
    assert shift == int(len(records) / run_minutes * 15)


# ---------- dry run ----------


def test_dry_run_prints_one_json_line_per_record(capsys):
    exit_code = cli.main(DRY_RUN_ARGS)
    output = capsys.readouterr()

    assert exit_code == 0
    lines = output.out.strip().splitlines()
    assert len(lines) == records_line(output.err)

    for line in lines:
        parsed = json.loads(line)
        assert set(parsed.keys()) == {"topic", "key", "value", "faults"}
        assert parsed["key"] in ("match_list", "producer-prematch", "producer-live", "fx-20260101T150000-0001")
        assert parsed["value"]["schema_version"] == "2.0"


def test_summary_reports_scenarios(capsys):
    cli.main(DRY_RUN_ARGS + ["--recovery-rate", "1"])
    error_text = capsys.readouterr().err
    assert "'recovery_update': 1" in error_text


# ---------- fixture IDs ----------


def first_key(capsys, argv: list[str]) -> str:
    """Run a dry run and return the Kafka key (the fixture_id) of the first record of a fixture."""
    cli.main(argv)

    for line in capsys.readouterr().out.splitlines():
        key = json.loads(line)["key"]
        if is_fixture_key(key):
            return key
    raise AssertionError("no fixture record")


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

    exit_code = cli.main(["--seed", "1", "--fixtures", "1"])

    assert exit_code == 0
    publisher = FakePublisher.last_instance
    error_text = capsys.readouterr().err
    record_count = records_line(error_text)
    assert len(publisher.sent_records) == record_count
    assert publisher.checked_topics == ["sports.livegame.v1", "sports.liveodds.v1"]
    assert f"Delivered {record_count} of {record_count}" in error_text


def test_local_flag_is_passed_to_the_config(monkeypatch):
    use_fake_kafka(monkeypatch, FakePublisher)
    cli.main(["--local", "--fixtures", "1"])
    assert FakePublisher.last_instance.config == {"use_local_kafka": True}


def test_undelivered_messages_return_exit_code_1(monkeypatch, capsys):
    use_fake_kafka(monkeypatch, UndeliveredPublisher)

    exit_code = cli.main(["--fixtures", "1"])

    assert exit_code == 1
    assert "not delivered" in capsys.readouterr().err


def test_missing_topic_returns_exit_code_2(monkeypatch, capsys):
    use_fake_kafka(monkeypatch, MissingTopicPublisher)

    exit_code = cli.main(["--fixtures", "1"])

    assert exit_code == 2
    assert "does not exist" in capsys.readouterr().err


def test_topic_options_override_defaults(monkeypatch):
    use_fake_kafka(monkeypatch, FakePublisher)
    cli.main(["--fixtures", "1", "--livegame-topic", "test.game", "--liveodds-topic", "test.odds"])

    publisher = FakePublisher.last_instance
    assert publisher.checked_topics == ["test.game", "test.odds"]
    for record in publisher.sent_records:
        assert record.topic in ("test.game", "test.odds")
