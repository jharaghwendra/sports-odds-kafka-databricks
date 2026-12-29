"""Unit tests for producer/simulator.py: match flow, timing, odds, settlement, extra time and scenarios."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from producer.messages import FULL_PAGE_SIZE
from producer.simulator import (
    MATCH_LIST_KEY,
    ODDS_INTERVAL_SECONDS,
    PRE_MATCH_MINUTES,
    REOPEN_AFTER_GOAL,
    SimulationSettings,
    fixture_prefix_for,
    shootout_winner,
)
from tests.helpers import (
    LIVEGAME_TOPIC,
    LIVEODDS_TOPIC,
    START_TIME,
    apply_update,
    full_states,
    is_update,
    last_full,
    make_records,
    payloads_of,
    payloads_of_type,
    play_one_match,
    records_for_fixture,
)

LEAGUE = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, delay_rate=0.0)
KNOCKOUT = SimulationSettings(knockout_rate=1.0, goal_cancel_rate=0.0, delay_rate=0.0)

# Simulated once per test run and shared, because a match has hundreds of messages.
RECORDS = make_records(fixture_count=4, seed=42)
LEAGUE_MATCH = play_one_match(LEAGUE, seed=42)
PENALTIES_MATCH = play_one_match(KNOCKOUT, seed=42, home_goal_rate=0.0, away_goal_rate=0.0)


def event_time(payload: dict) -> datetime:
    return datetime.fromisoformat(payload["provider_event_time"].replace("Z", "+00:00"))


def stage_order(records) -> list[str]:
    """The stages a match passes through, from its full updates (recovery updates repeat a stage)."""
    stages = []
    for state in full_states(payloads_of(records)):
        if state["update_reason"] != "recovery":
            stages.append(state["header"]["stage"])
    return stages


def settlement(records, scope: str) -> dict:
    for payload in payloads_of_type(records, "bet_settlement"):
        if payload["settlement_scope"] == scope:
            return payload
    raise AssertionError("no " + scope + " settlement")


def settled_market(settlement_payload: dict, market_key_suffix: str) -> dict:
    """The market of a settlement whose ID ends with e.g. '-1x2' or '-total-2.5'."""
    for market in settlement_payload["markets"]:
        if market["market_id"].endswith("-" + market_key_suffix):
            return market
    raise AssertionError("no market " + market_key_suffix)


def results_by_outcome(market: dict) -> dict[str, str]:
    results = {}
    for outcome in market["outcomes"]:
        results[outcome["outcome"]] = outcome["result"]
    return results


def find_knockout_match(final_stage: str) -> list:
    """A knockout match (natural goal rates) that ends in the given stage; searches a few seeds."""
    for seed in range(1, 120):
        records = play_one_match(KNOCKOUT, seed=seed)
        if last_full(records)["header"]["stage"] == final_stage:
            return records
    raise AssertionError("no seed gives " + final_stage)


def fixture_ids_of(records) -> list[str]:
    ids = []
    for record in records:
        if record.key != MATCH_LIST_KEY and record.key not in ids:
            ids.append(record.key)
    return ids


def incident_types_of(payload: dict) -> list[str]:
    types = []
    for incident in payload.get("incidents", []):
        types.append(incident["incident_type"])
    return types


# ---------- fixture IDs (DD-18), keys, topics and message types ----------


def test_fixture_prefix_is_built_from_the_start_time():
    start_time = datetime(2026, 12, 26, 14, 30, 0, tzinfo=timezone.utc)
    assert fixture_prefix_for(start_time) == "fx-20261226T143000"


def test_every_id_of_a_fixture_starts_with_its_fixture_id():
    for record in RECORDS:
        payload = record.payload
        if record.key == MATCH_LIST_KEY:
            assert "fixture_id" not in payload
            continue
        assert record.key == payload["fixture_id"]

        if "markets" in payload:
            for market in payload["markets"]:
                assert market["market_id"].startswith(payload["fixture_id"] + "-")
                for outcome in market["outcomes"]:
                    assert outcome["outcome_id"].startswith(market["market_id"] + "-")


def test_each_event_type_goes_to_its_own_topic():
    for record in RECORDS:
        if record.payload["event_type"] == "livegame":
            assert record.topic == LIVEGAME_TOPIC
        else:
            assert record.topic == LIVEODDS_TOPIC


def test_every_fixture_sends_every_message_type_and_feed_type():
    for fixture_id in fixture_ids_of(RECORDS):
        message_types = set()
        feed_types = set()
        for payload in payloads_of(records_for_fixture(RECORDS, fixture_id)):
            message_types.add(payload["message_type"])
            if payload["message_type"] == "match_update":
                feed_types.add(payload["feed_type"])
        livegame_types = {"lineup", "match_update", "match_stop"}
        liveodds_types = {"odds_change", "bet_stop", "bet_settlement"}
        assert message_types == livegame_types | liveodds_types
        assert feed_types == {"full", "delta", "delta_update"}


def test_the_run_starts_with_a_match_list_of_every_fixture():
    first = RECORDS[0]
    assert first.key == MATCH_LIST_KEY
    assert first.payload["message_type"] == "match_list"
    assert first.payload["producer_sequence"] == 1
    assert event_time(first.payload) == START_TIME - timedelta(seconds=1)

    listed_ids = []
    for entry in first.payload["fixtures"]:
        listed_ids.append(entry["fixture_id"])
    assert listed_ids == fixture_ids_of(RECORDS)

    for record in RECORDS[1:]:
        assert record.payload["message_type"] != "match_list"


def test_every_match_ends_with_a_match_stop_after_its_last_settlement():
    for fixture_id in fixture_ids_of(RECORDS):
        payloads = payloads_of(records_for_fixture(RECORDS, fixture_id))
        assert payloads[-1]["message_type"] == "match_stop"
        assert payloads[-1]["stop_reason"] == "ended"
        assert payloads[-2]["message_type"] == "bet_settlement"


# ---------- order and time ----------


def test_producer_sequence_increases_by_one_per_fixture_across_both_topics():
    for fixture_id in fixture_ids_of(RECORDS):
        expected_sequence = 1
        for record in records_for_fixture(RECORDS, fixture_id):
            assert record.payload["producer_sequence"] == expected_sequence
            expected_sequence = expected_sequence + 1


def test_event_time_strictly_increases_per_fixture():
    for fixture_id in fixture_ids_of(RECORDS):
        previous_time = None
        for record in records_for_fixture(RECORDS, fixture_id):
            this_time = event_time(record.payload)
            if previous_time is not None:
                assert this_time > previous_time
            previous_time = this_time


def test_fixtures_are_interleaved_in_event_time_order():
    previous_time = None
    for record in RECORDS:
        this_time = event_time(record.payload)
        if previous_time is not None:
            assert this_time >= previous_time
        previous_time = this_time


def test_event_ids_are_unique():
    seen_ids = set()
    for record in RECORDS:
        event_id = record.payload["event_id"]
        assert event_id not in seen_ids
        seen_ids.add(event_id)


def test_match_starts_with_a_pre_match_full_update_and_kicks_off_ten_minutes_later():
    first = LEAGUE_MATCH[0].payload
    assert is_update(first, "full")
    assert first["update_reason"] == "pre_match"
    assert first["header"]["stage"] == "not_started"
    assert first["header"]["bet_status"] == "not_started"
    assert event_time(first) == START_TIME

    kick_off = START_TIME + timedelta(minutes=PRE_MATCH_MINUTES)
    assert first["match_info"]["scheduled_start"] == kick_off.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def test_league_match_passes_through_every_stage_in_order():
    assert stage_order(LEAGUE_MATCH) == ["not_started", "first_half", "half_time", "second_half", "ended"]


def test_every_match_update_carries_the_header():
    for payload in payloads_of_type(RECORDS, "match_update"):
        header = payload["header"]
        assert header["stage"] is not None
        assert header["match_clock"]["running"] == (
            header["stage"] in ("first_half", "second_half", "extra_time_first_half", "extra_time_second_half")
        )


def test_match_clock_ticks_once_per_minute_including_stoppage_time():
    """The header of the deltas shows every minute 1 ... 45 of the first half, then 45+1, 45+2 ... up to the
    added time (the last tick is missing when the referee blows exactly on time)."""
    clocks = []

    for payload in payloads_of(LEAGUE_MATCH):
        if is_update(payload, "full") and payload["header"]["stage"] == "half_time":
            half_time = payload
            break

        if is_update(payload, "delta"):
            clock = payload["header"]["match_clock"]
            minute = (clock["match_minute"], clock["stoppage_minute"])
            if len(clocks) == 0 or clocks[-1] != minute:
                clocks.append(minute)

    for index in range(1, len(clocks)):
        assert clocks[index] > clocks[index - 1]

    stoppage = half_time["header"]["match_clock"]["stoppage_minute"]
    expected = []
    for minute in range(0, 46):
        expected.append((minute, 0))
    for added in range(1, stoppage + 1):
        expected.append((45, added))
    assert clocks == expected or clocks == expected[:-1]
    assert half_time["header"]["match_clock"]["match_minute"] == 45


def test_odds_change_every_5_to_15_seconds_while_markets_are_open():
    stage = None
    previous_odds_time = None
    gaps_checked = 0

    for payload in payloads_of(LEAGUE_MATCH):
        message_type = payload["message_type"]

        if is_update(payload, "full") and payload["update_reason"] != "recovery":
            stage = payload["header"]["stage"]
            previous_odds_time = None
        elif message_type == "bet_stop":
            previous_odds_time = None
        elif message_type == "odds_change" and stage in ("first_half", "second_half"):
            this_time = event_time(payload)
            if previous_odds_time is not None:
                gap_seconds = (this_time - previous_odds_time).total_seconds()
                assert ODDS_INTERVAL_SECONDS[0] - 0.1 <= gap_seconds <= ODDS_INTERVAL_SECONDS[1] + 0.1
                gaps_checked = gaps_checked + 1
            previous_odds_time = this_time

    assert gaps_checked > 300


def test_header_bet_status_follows_the_odds_feed():
    """After a bet stop, the live-game header says stopped until the markets reopen."""
    checked = 0

    for fixture_id in fixture_ids_of(RECORDS):
        markets_stopped = False
        for payload in payloads_of(records_for_fixture(RECORDS, fixture_id)):
            if payload["message_type"] == "bet_stop":
                markets_stopped = True
            elif payload["message_type"] == "odds_change":
                markets_stopped = False
            elif payload["message_type"] == "match_update" and markets_stopped:
                assert payload["header"]["bet_status"] == "stopped"
                checked = checked + 1

    assert checked > 20


# ---------- goals, bet stops and prices ----------


def has_score(payload: dict) -> bool:
    """A live-game message that carries the score: a full update, a goal delta or a deleted goal."""
    return payload["message_type"] == "match_update" and "score" in payload


def goal_changes(records) -> list[tuple[int, str]]:
    """(index, scoring side) of every delta that adds a goal."""
    goals = []
    payloads = payloads_of(records)

    for index in range(len(payloads)):
        payload = payloads[index]
        if is_update(payload, "delta"):
            for incident in payload.get("incidents", []):
                if incident["incident_type"] == "goal":
                    goals.append((index, incident["side"]))

    return goals


def score_before(payloads: list[dict], index: int) -> dict:
    """The score as the messages before `index` left it."""
    score = {"home": 0, "away": 0}

    for payload in payloads[:index]:
        if has_score(payload):
            score = payload["score"]

    return score


def last_odds_message_before(payloads: list[dict], index: int) -> dict:
    for earlier_index in range(index - 1, -1, -1):
        if payloads[earlier_index]["event_type"] == "liveodds":
            return payloads[earlier_index]
    raise AssertionError("no odds message before index " + str(index))


def first_odds_change_after(payloads: list[dict], index: int) -> dict:
    for later_index in range(index + 1, len(payloads)):
        if payloads[later_index]["message_type"] == "odds_change":
            return payloads[later_index]
    raise AssertionError("no odds_change after index " + str(index))


def test_every_goal_is_preceded_by_a_bet_stop_and_reopened_a_minute_later():
    """A goal from open play stops bets for "goal"; a penalty goal for "penalty" (or "var_review" when VAR
    checked the penalty first)."""
    goals_checked = 0

    for fixture_id in fixture_ids_of(RECORDS):
        records = records_for_fixture(RECORDS, fixture_id)
        payloads = payloads_of(records)

        for goal in goal_changes(records):
            index = goal[0]
            bet_stop = last_odds_message_before(payloads, index)
            assert bet_stop["message_type"] == "bet_stop"
            assert bet_stop["reason"] in ("goal", "penalty", "var_review")

            reopening = first_odds_change_after(payloads, index)
            seconds_closed = (event_time(reopening) - event_time(bet_stop)).total_seconds()
            assert seconds_closed >= REOPEN_AFTER_GOAL - 1
            goals_checked = goals_checked + 1

    assert goals_checked > 0


def home_price_of_1x2(odds_change: dict) -> float:
    for market in odds_change["markets"]:
        if market["market_type"] == "1x2":
            for outcome in market["outcomes"]:
                if outcome["outcome"] == "home":
                    return outcome["price"]
    raise AssertionError("no 1x2 market")


def test_a_goal_moves_the_price_of_the_scoring_team_down():
    goals_checked = 0

    for seed in (1, 2, 3):
        records = play_one_match(LEAGUE, seed=seed)
        payloads = payloads_of(records)

        for index, side in goal_changes(records):
            # The last prices before the play that led to the goal (a penalty can stop bets twice: for the
            # penalty, then for a VAR review).
            odds_index = index - 1
            while payloads[odds_index]["message_type"] != "odds_change":
                odds_index = odds_index - 1

            price_before = home_price_of_1x2(payloads[odds_index])
            price_after = home_price_of_1x2(first_odds_change_after(payloads, index))
            if price_before == price_after:
                continue  # an already decided market stays at its limit price
            if side == "home":
                assert price_after < price_before
            else:
                assert price_after > price_before
            goals_checked = goals_checked + 1

    assert goals_checked > 0


def test_prices_are_within_limits_and_active_markets_carry_a_five_percent_margin():
    markets_checked = 0

    for payload in payloads_of_type(RECORDS, "odds_change"):
        for market in payload["markets"]:
            prices = []
            for outcome in market["outcomes"]:
                assert 1.01 <= outcome["price"] <= 500.0
                prices.append(outcome["price"])

            if market["market_status"] != "active" or 1.01 in prices or 500.0 in prices:
                continue

            implied_total = 0.0
            for price in prices:
                implied_total = implied_total + 1.0 / price
            if market["market_type"] == "double_chance":
                implied_total = implied_total / 2  # every score wins two of the three outcomes

            assert 1.04 <= implied_total <= 1.06
            markets_checked = markets_checked + 1

    assert markets_checked > 1000


def test_a_line_that_is_already_passed_is_no_longer_active():
    """After the second goal, "over 1.5" is certain: the market is suspended, not offered."""
    lines_checked = 0

    for seed in (1, 2, 3, 4):
        goals = 0
        for payload in payloads_of(play_one_match(LEAGUE, seed=seed)):
            if has_score(payload):
                goals = payload["score"]["home"] + payload["score"]["away"]

            if payload["message_type"] == "odds_change" and goals >= 2:
                for market in payload["markets"]:
                    if market["market_id"].endswith("-total-1.5"):
                        assert market["market_status"] != "active"
                        lines_checked = lines_checked + 1

    assert lines_checked > 0


# ---------- half time and full time ----------


def test_half_time_markets_close_and_settle_on_the_half_time_score():
    half_time_update = None
    for state in full_states(payloads_of(LEAGUE_MATCH)):
        if state["header"]["stage"] == "half_time":
            half_time_update = state
    home_goals = half_time_update["score"]["home"]
    away_goals = half_time_update["score"]["away"]

    half_time = settlement(LEAGUE_MATCH, "half_time")
    assert event_time(half_time) > event_time(half_time_update)

    ht_1x2_results = results_by_outcome(settled_market(half_time, "ht_1x2"))
    if home_goals > away_goals:
        assert ht_1x2_results == {"home": "won", "draw": "lost", "away": "lost"}
    elif home_goals == away_goals:
        assert ht_1x2_results == {"home": "lost", "draw": "won", "away": "lost"}
    else:
        assert ht_1x2_results == {"home": "lost", "draw": "lost", "away": "won"}

    ht_total_results = results_by_outcome(settled_market(half_time, "ht_total-1.5"))
    if home_goals + away_goals > 1.5:
        assert ht_total_results["over"] == "won"
    else:
        assert ht_total_results["under"] == "won"


def test_settled_markets_are_no_longer_offered():
    half_time_settled = False

    for payload in payloads_of(LEAGUE_MATCH):
        if payload["message_type"] == "bet_settlement" and payload["settlement_scope"] == "half_time":
            half_time_settled = True

        if payload["message_type"] == "odds_change" and half_time_settled:
            for market in payload["markets"]:
                assert market["market_type"] not in ("ht_1x2", "ht_total")


def test_markets_are_closed_in_the_odds_change_just_before_their_settlement():
    payloads = payloads_of(LEAGUE_MATCH)

    for index in range(len(payloads)):
        if payloads[index]["message_type"] != "bet_settlement":
            continue

        closing_odds = last_odds_message_before(payloads, index)
        closed_ids = set()
        for market in closing_odds["markets"]:
            if market["market_status"] == "closed":
                closed_ids.add(market["market_id"])

        for market in payloads[index]["markets"]:
            assert market["market_id"] in closed_ids


def test_full_time_settlement_follows_the_final_score():
    final = last_full(LEAGUE_MATCH)
    home_goals = final["score"]["home"]
    away_goals = final["score"]["away"]
    full_time = settlement(LEAGUE_MATCH, "full_time")
    assert event_time(full_time) > event_time(final)

    results_1x2 = results_by_outcome(settled_market(full_time, "1x2"))
    won_count = 0
    for outcome in results_1x2:
        if results_1x2[outcome] == "won":
            won_count = won_count + 1
    assert won_count == 1

    for line in ("1.5", "2.5", "3.5"):
        total_results = results_by_outcome(settled_market(full_time, "total-" + line))
        if home_goals + away_goals > float(line):
            assert total_results == {"over": "won", "under": "lost"}
        else:
            assert total_results == {"over": "lost", "under": "won"}

    draw_no_bet_results = results_by_outcome(settled_market(full_time, "draw_no_bet"))
    if home_goals == away_goals:
        assert draw_no_bet_results == {"home": "void", "away": "void"}
    else:
        assert "void" not in draw_no_bet_results.values()


def test_league_match_offers_no_to_qualify_market():
    assert last_full(LEAGUE_MATCH)["match_info"]["knockout"] is False
    for payload in payloads_of_type(LEAGUE_MATCH, "odds_change"):
        for market in payload["markets"]:
            assert market["market_type"] != "to_qualify"


def test_nothing_but_the_match_stop_is_sent_after_the_last_settlement():
    assert LEAGUE_MATCH[-2].payload["message_type"] == "bet_settlement"
    assert LEAGUE_MATCH[-1].payload["message_type"] == "match_stop"


# ---------- extra time and penalties ----------


def test_level_knockout_match_goes_to_extra_time_then_penalties():
    assert stage_order(PENALTIES_MATCH) == [
        "not_started",
        "first_half",
        "half_time",
        "second_half",
        "awaiting_extra_time",
        "extra_time_first_half",
        "extra_time_half_time",
        "extra_time_second_half",
        "awaiting_penalties",
        "penalties",
        "ended_after_penalties",
    ]


def test_penalty_match_settles_90_minute_markets_as_a_draw():
    full_time = settlement(PENALTIES_MATCH, "full_time")
    assert results_by_outcome(settled_market(full_time, "1x2")) == {"home": "lost", "draw": "won", "away": "lost"}
    assert results_by_outcome(settled_market(full_time, "draw_no_bet")) == {"home": "void", "away": "void"}

    for market in full_time["markets"]:
        assert market["market_type"] != "to_qualify"


def test_penalty_shootout_decides_to_qualify():
    final = last_full(PENALTIES_MATCH)
    assert len(final["period_scores"]) == 4
    penalty_score = final["penalty_score"]
    assert penalty_score["home"] != penalty_score["away"]

    if penalty_score["home"] > penalty_score["away"]:
        expected = {"home": "won", "away": "lost"}
    else:
        expected = {"home": "lost", "away": "won"}

    after_penalties = settlement(PENALTIES_MATCH, "after_penalties")
    assert results_by_outcome(settled_market(after_penalties, "to_qualify")) == expected


def test_bets_stop_before_the_shootout():
    payloads = payloads_of(PENALTIES_MATCH)
    for index in range(len(payloads)):
        payload = payloads[index]
        if is_update(payload, "full") and payload["header"]["stage"] == "penalties":
            bet_stop = last_odds_message_before(payloads, index)
            assert bet_stop["message_type"] == "bet_stop"
            assert bet_stop["reason"] == "penalty_shootout"
            return
    raise AssertionError("no penalties full update")


def test_only_to_qualify_is_offered_during_extra_time():
    stage = None
    checked = 0

    for payload in payloads_of(PENALTIES_MATCH):
        if payload["message_type"] == "match_update":
            stage = payload["header"]["stage"]
        if payload["message_type"] == "odds_change" and stage and stage.startswith("extra_time"):
            for market in payload["markets"]:
                assert market["market_type"] == "to_qualify"
            checked = checked + 1

    assert checked > 0


def test_match_won_in_extra_time_settles_to_qualify_after_extra_time():
    records = find_knockout_match("ended_after_extra_time")
    final = last_full(records)
    assert "penalty_score" not in final

    if final["score"]["home"] > final["score"]["away"]:
        expected = {"home": "won", "away": "lost"}
    else:
        expected = {"home": "lost", "away": "won"}

    after_extra_time = settlement(records, "after_extra_time")
    assert results_by_outcome(settled_market(after_extra_time, "to_qualify")) == expected

    full_time = settlement(records, "full_time")
    assert results_by_outcome(settled_market(full_time, "1x2"))["draw"] == "won"


def test_knockout_match_won_in_90_minutes_settles_to_qualify_at_full_time():
    records = find_knockout_match("ended")
    full_time = settlement(records, "full_time")
    to_qualify_results = results_by_outcome(settled_market(full_time, "to_qualify"))
    winner_1x2 = results_by_outcome(settled_market(full_time, "1x2"))

    assert winner_1x2["draw"] == "lost"
    assert to_qualify_results["home"] == winner_1x2["home"]
    assert to_qualify_results["away"] == winner_1x2["away"]


@pytest.mark.parametrize(
    "penalty_score,kicks,expected",
    [
        ({"home": 3, "away": 0}, {"home": 3, "away": 3}, "home"),  # away can score 2 more at most
        ({"home": 3, "away": 1}, {"home": 3, "away": 3}, None),
        ({"home": 4, "away": 3}, {"home": 5, "away": 4}, None),  # away still has its fifth kick
        ({"home": 4, "away": 4}, {"home": 5, "away": 5}, None),  # level: sudden death
        ({"home": 5, "away": 4}, {"home": 6, "away": 5}, None),  # sudden death: away still kicks
        ({"home": 5, "away": 4}, {"home": 6, "away": 6}, "home"),
        ({"home": 2, "away": 4}, {"home": 4, "away": 4}, "away"),
    ],
)
def test_shootout_winner(penalty_score, kicks, expected):
    assert shootout_winner(penalty_score, kicks) == expected


# ---------- late kick-off ----------


def test_late_kick_off_shows_the_delayed_stage_and_keeps_pre_match_prices():
    settings = SimulationSettings(knockout_rate=0.0, delay_rate=1.0)
    records = play_one_match(settings, seed=9)
    payloads = payloads_of(records)
    states = full_states(payloads)

    assert stage_order(records)[:3] == ["not_started", "delayed", "first_half"]
    delayed = states[1]
    kick_off = states[2]
    assert delayed["header"]["bet_status"] == "not_started"
    assert "attendance" not in delayed["match_info"]

    late_seconds = (event_time(kick_off) - event_time(delayed)).total_seconds()
    assert 300 <= late_seconds <= 900

    odds_while_delayed = 0
    for payload in payloads_of_type(records, "odds_change"):
        if event_time(delayed) < event_time(payload) < event_time(kick_off):
            odds_while_delayed = odds_while_delayed + 1
    assert odds_while_delayed >= 2


# ---------- scenarios ----------


def test_goal_cancelled_by_var_deletes_the_goal_incident():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=1.0, var_rate=1.0, delay_rate=0.0)
    records = play_one_match(settings, seed=5, home_goal_rate=3.0, away_goal_rate=3.0)
    payloads = payloads_of(records)

    goal_ids = set()  # goals from open play; a penalty goal is never cancelled in this scenario
    for goal in goal_changes(records):
        for incident in payloads[goal[0]]["incidents"]:
            if incident["incident_type"] == "goal" and incident.get("goal_type") != "penalty":
                goal_ids.add(incident["incident_id"])

    cancelled_count = 0
    for index in range(len(records)):
        if "goal_cancelled" not in records[index].faults:
            continue
        deletion = payloads[index]
        assert is_update(deletion, "delta_update")
        deleted_goal = deletion["deleted_incidents"][0]
        assert deleted_goal["incident_id"] in goal_ids

        var_stop = last_odds_message_before(payloads, index)
        assert var_stop["message_type"] == "bet_stop"
        assert var_stop["reason"] == "var_review"

        score_then = score_before(payloads, index)
        side = deleted_goal["side"]
        assert deletion["score"][side] == score_then[side] - 1
        cancelled_count = cancelled_count + 1

    assert cancelled_count == len(goal_ids)
    assert cancelled_count > 0
    # Only penalty goals are left, and the final score counts exactly those.
    penalty_goals = {"home": 0, "away": 0}
    for incident in last_full(records)["incidents"]:
        if incident["incident_type"] == "goal":
            assert incident["goal_type"] == "penalty"
            penalty_goals[incident["side"]] = penalty_goals[incident["side"]] + 1
    assert last_full(records)["score"] == penalty_goals


def test_recovery_update_repeats_the_current_state():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, recovery_rate=1.0)
    records = play_one_match(settings, seed=8)
    payloads = payloads_of(records)

    recovery_indexes = []
    for index in range(len(records)):
        if "recovery_update" in records[index].faults and payloads[index]["page"] == 1:
            recovery_indexes.append(index)
    assert len(recovery_indexes) == 1

    index = recovery_indexes[0]
    recovery = payloads[index]
    assert recovery["update_reason"] == "recovery"
    assert recovery["header"]["stage"] in ("first_half", "second_half")
    assert recovery["score"] == score_before(payloads, index)

    merged = None
    for state in full_states(payloads):
        if state["event_id"] == recovery["event_id"]:
            merged = state
    assert merged["incidents"] == live_incidents_before(payloads, index)


def test_abandoned_match_voids_every_open_market():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, abandon_rate=1.0, delay_rate=0.0)
    records = play_one_match(settings, seed=3)
    payloads = payloads_of(records)

    assert stage_order(records)[-1] == "abandoned"

    abandoned_updates = 0
    for record in records:
        if "abandoned" in record.faults:
            assert is_update(record.payload, "full")
            abandoned_updates = abandoned_updates + 1
    assert abandoned_updates >= 1

    interrupted = False
    for payload in payloads:
        if is_update(payload, "delta") and payload["header"]["stage"] == "interrupted":
            assert payload["header"]["interruption_reason"] == "weather"
            interrupted = True
    assert interrupted

    assert payloads[-1]["message_type"] == "match_stop"
    assert payloads[-1]["stop_reason"] == "abandoned"

    last_settlement = payloads[-2]
    assert last_settlement["message_type"] == "bet_settlement"
    assert last_settlement["settlement_scope"] == "abandoned"
    for market in last_settlement["markets"]:
        for outcome in market["outcomes"]:
            assert outcome["result"] == "void"

    scopes = []
    for payload in payloads_of_type(records, "bet_settlement"):
        scopes.append(payload["settlement_scope"])
    assert scopes == ["half_time", "abandoned"]


# ---------- incidents: replay, IDs, corrections and deletions ----------

EVERY_SCENARIO = SimulationSettings(
    knockout_rate=0.5,
    goal_cancel_rate=0.3,
    card_delete_rate=0.3,
    recovery_rate=1.0,
    feed_health_rate=1.0,
    scout_disconnect_rate=1.0,
)
SCENARIO_RECORDS = make_records(fixture_count=4, seed=11, settings=EVERY_SCENARIO)


def live_incidents_before(payloads: list[dict], index: int) -> list[dict]:
    """The live incidents as the live-game messages before `index` left them."""
    incidents = []

    for payload in payloads[:index]:
        if payload["event_type"] == "livegame":
            incidents = apply_update(incidents, payload)

    return incidents


def test_every_full_update_equals_the_replay_of_the_updates_before_it():
    """Applying every delta and correction in order gives exactly the incidents of the next full update."""
    fulls_checked = 0

    for records in (RECORDS, SCENARIO_RECORDS):
        for fixture_id in fixture_ids_of(records):
            payloads = payloads_of(records_for_fixture(records, fixture_id))
            states = full_states(payloads)
            state_number = 0

            for index in range(len(payloads)):
                if is_update(payloads[index], "full") and payloads[index]["page"] == 1:
                    assert states[state_number]["incidents"] == live_incidents_before(payloads, index)
                    state_number = state_number + 1
                    fulls_checked = fulls_checked + 1

    assert fulls_checked > 40


def test_totals_of_deltas_and_corrections_add_up_to_the_next_full_update():
    """A consumer that keeps the latest score and statistics from every update has the full update's values.
    Recovery updates are left out: they also repair what was lost while the scout was offline."""
    fulls_checked = 0

    for records in (RECORDS, SCENARIO_RECORDS):
        for fixture_id in fixture_ids_of(records):
            score = None
            stats = {}

            for payload in payloads_of(records_for_fixture(records, fixture_id)):
                if payload["message_type"] != "match_update":
                    continue

                is_checked_full = payload["feed_type"] == "full" and payload["update_reason"] != "recovery"
                if is_checked_full and payload["page"] == 1 and score is not None:
                    assert payload["score"] == score
                    assert payload["stats"] == stats
                    fulls_checked = fulls_checked + 1

                if "score" in payload:
                    score = payload["score"]
                for stat_name in payload.get("stats", {}):
                    stats[stat_name] = payload["stats"][stat_name]

    assert fulls_checked > 25


def test_full_update_incidents_add_up_to_its_totals():
    for state in full_states(payloads_of(SCENARIO_RECORDS)):
        counts = {}
        for incident in state["incidents"]:
            key = incident["incident_type"] + "-" + incident["side"]
            counts[key] = counts.get(key, 0) + 1

        stats = state["stats"]
        for side in ("home", "away"):
            assert counts.get("goal-" + side, 0) == state["score"][side]
            assert counts.get("yellow_card-" + side, 0) == stats["yellow_cards"][side]
            red_cards = counts.get("red_card-" + side, 0) + counts.get("yellow_red_card-" + side, 0)
            assert red_cards == stats["red_cards"][side]
            assert counts.get("corner-" + side, 0) == stats["corners"][side]
            assert counts.get("penalty_awarded-" + side, 0) == stats["penalties"][side]
            if "penalty_score" in state:
                assert counts.get("shootout_scored-" + side, 0) == state["penalty_score"][side]


def test_full_updates_are_paged_when_they_have_many_incidents():
    paged = 0

    for payload in payloads_of_type(SCENARIO_RECORDS, "match_update"):
        if payload["feed_type"] != "full":
            continue
        assert 1 <= payload["page"] <= payload["page_count"]
        assert len(payload["incidents"]) <= FULL_PAGE_SIZE
        if payload["page"] < payload["page_count"]:
            assert len(payload["incidents"]) == FULL_PAGE_SIZE
            paged = paged + 1

    assert paged > 0


def test_pages_of_a_full_update_follow_each_other():
    for fixture_id in fixture_ids_of(SCENARIO_RECORDS):
        payloads = payloads_of(records_for_fixture(SCENARIO_RECORDS, fixture_id))
        for index in range(len(payloads)):
            payload = payloads[index]
            if is_update(payload, "full") and payload["page"] > 1:
                previous = payloads[index - 1]
                assert is_update(previous, "full")
                assert previous["page"] == payload["page"] - 1
                assert previous["header"] == payload["header"]
                assert previous["stats"] == payload["stats"]


def test_incident_ids_are_unique_and_follow_the_fixture_id():
    for fixture_id in fixture_ids_of(RECORDS):
        seen_ids = set()
        for payload in payloads_of_type(records_for_fixture(RECORDS, fixture_id), "match_update"):
            if payload["feed_type"] != "delta":
                continue
            for incident in payload.get("incidents", []):
                incident_id = incident["incident_id"]
                assert incident_id.startswith(fixture_id + "-inc-")
                assert incident_id not in seen_ids
                seen_ids.add(incident_id)


def test_corrections_add_the_player_to_an_incident_sent_earlier():
    updates_checked = 0

    for fixture_id in fixture_ids_of(RECORDS):
        sent_incidents = {}

        for payload in payloads_of_type(records_for_fixture(RECORDS, fixture_id), "match_update"):
            if payload["feed_type"] == "delta":
                for incident in payload.get("incidents", []):
                    sent_incidents[incident["incident_id"]] = incident

            if payload["feed_type"] == "delta_update" and "incidents" in payload:
                corrected = payload["incidents"][0]
                original = sent_incidents[corrected["incident_id"]]
                assert "player" not in original
                assert corrected["incident_type"] in ("goal", "yellow_card", "red_card")

                for field_name in original:
                    assert corrected[field_name] == original[field_name]

                recorded_at = datetime.fromisoformat(corrected["recorded_at"].replace("Z", "+00:00"))
                seconds_later = (event_time(payload) - recorded_at).total_seconds()
                assert 29 <= seconds_later <= 91
                updates_checked = updates_checked + 1

    assert updates_checked > 10


def test_incident_match_clock_moves_forward_within_each_period():
    for fixture_id in fixture_ids_of(RECORDS):
        previous_seconds = -1
        for payload in payloads_of_type(records_for_fixture(RECORDS, fixture_id), "match_update"):
            if payload["feed_type"] != "delta":
                continue
            for incident in payload.get("incidents", []):
                minutes_text, seconds_text = incident["match_clock"].split(":")
                clock_seconds = int(minutes_text) * 60 + int(seconds_text)
                if incident["incident_type"] == "kick_off":
                    previous_seconds = clock_seconds  # a new period starts its own clock
                assert clock_seconds >= previous_seconds
                previous_seconds = clock_seconds


def test_card_entered_by_mistake_is_deleted():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, card_delete_rate=1.0)
    records = play_one_match(settings, seed=4)
    payloads = payloads_of(records)

    deleted_count = 0
    for index in range(len(records)):
        if "card_deleted" not in records[index].faults:
            continue
        deletion = payloads[index]
        assert deletion["deleted_incidents"][0]["incident_type"] == "yellow_card"
        assert list(deletion["stats"].keys()) == ["yellow_cards"]
        deleted_count = deleted_count + 1

    assert deleted_count > 0
    assert last_full(records)["stats"]["yellow_cards"] == {"home": 0, "away": 0}

    for payload in payloads_of_type(records, "match_update"):
        if payload["feed_type"] == "delta_update" and "incidents" in payload:
            assert payload["incidents"][0]["incident_type"] != "yellow_card"


# ---------- bet stops without a match event, feed health and the scout connection ----------


def test_possible_goal_alarm_reopens_without_a_goal():
    alarms_checked = 0
    payloads = payloads_of(LEAGUE_MATCH)

    for index in range(len(payloads)):
        payload = payloads[index]
        if payload["message_type"] != "bet_stop" or payload["reason"] != "possible_goal":
            continue

        reopening = first_odds_change_after(payloads, index)
        seconds_closed = (event_time(reopening) - event_time(payload)).total_seconds()
        assert 19 <= seconds_closed <= 41

        for between in payloads[index + 1 :]:
            if between is reopening:
                break
            assert "goal" not in incident_types_of(between)
        alarms_checked = alarms_checked + 1

    assert alarms_checked > 0


def test_feed_health_stop_is_followed_by_a_recovery_update_then_new_prices():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, feed_health_rate=1.0)
    records = play_one_match(settings, seed=6)
    payloads = payloads_of(records)

    stop_indexes = []
    for index in range(len(records)):
        if "feed_health" in records[index].faults:
            stop_indexes.append(index)
    assert len(stop_indexes) == 1

    index = stop_indexes[0]
    assert payloads[index]["message_type"] == "bet_stop"
    assert payloads[index]["reason"] == "feed_health"

    reopening = first_odds_change_after(payloads, index)
    seconds_closed = (event_time(reopening) - event_time(payloads[index])).total_seconds()
    assert seconds_closed >= 29

    recovery_found = False
    for between in payloads[index + 1 :]:
        if between is reopening:
            break
        if is_update(between, "full") and between["update_reason"] == "recovery":
            recovery_found = True
    assert recovery_found


def find_disconnect_match_with_held_updates() -> list:
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, scout_disconnect_rate=1.0)
    for seed in range(1, 60):
        records = play_one_match(settings, seed=seed)
        for record in records:
            if "sent_after_reconnect" in record.faults:
                return records
    raise AssertionError("no seed gives a held update")


def test_scout_disconnect_holds_updates_and_sends_them_late_on_reconnect():
    records = find_disconnect_match_with_held_updates()
    payloads = payloads_of(records)

    disconnect_index = None
    for index in range(len(records)):
        if "scout_disconnected" in records[index].faults:
            disconnect_index = index
    disconnect = payloads[disconnect_index]
    assert is_update(disconnect, "delta")
    assert disconnect["header"]["scout_connected"] is False
    assert disconnect["header"]["bet_status"] == "stopped"

    bet_stop = payloads[disconnect_index - 1]
    assert bet_stop["message_type"] == "bet_stop"
    assert bet_stop["reason"] == "feed_health"

    # While offline nothing reaches the feed: no live-game updates and no prices.
    reconnect_index = disconnect_index + 1
    while payloads[reconnect_index]["message_type"] != "match_update":
        assert payloads[reconnect_index]["message_type"] != "odds_change"
        reconnect_index = reconnect_index + 1
    assert payloads[reconnect_index]["header"]["scout_connected"] is True

    # On reconnect: the held updates, late, then a full update, then new prices.
    index = reconnect_index + 1
    held_count = 0
    while "sent_after_reconnect" in records[index].faults:
        held = payloads[index]
        incidents = held.get("incidents", []) + held.get("deleted_incidents", [])
        for incident in incidents:
            recorded_at = datetime.fromisoformat(incident["recorded_at"].replace("Z", "+00:00"))
            assert event_time(held) > recorded_at
        held_count = held_count + 1
        index = index + 1

    assert held_count > 0
    assert is_update(payloads[index], "full")
    assert payloads[index]["update_reason"] == "recovery"
    assert payloads[index]["header"]["scout_connected"] is True

    while is_update(payloads[index], "full"):
        index = index + 1
    assert payloads[index]["message_type"] == "odds_change"


# ---------- realism and reproducibility ----------


def test_match_statistics_are_realistic_on_average():
    records = make_records(fixture_count=12, seed=3)
    goals = 0
    yellow_cards = 0
    corners = 0

    for fixture_id in fixture_ids_of(records):
        final = last_full(records_for_fixture(records, fixture_id))
        goals = goals + final["score"]["home"] + final["score"]["away"]
        yellow_cards = yellow_cards + final["stats"]["yellow_cards"]["home"] + final["stats"]["yellow_cards"]["away"]
        corners = corners + final["stats"]["corners"]["home"] + final["stats"]["corners"]["away"]

    assert 1.5 <= goals / 12 <= 4.5
    assert 2.0 <= yellow_cards / 12 <= 6.0
    assert 6.0 <= corners / 12 <= 15.0


def test_same_seed_gives_identical_output():
    first_run = make_records(fixture_count=2, seed=42)
    second_run = make_records(fixture_count=2, seed=42)

    assert len(first_run) == len(second_run)
    for index in range(len(first_run)):
        assert first_run[index].value_text() == second_run[index].value_text()


def test_different_seeds_give_different_output():
    run_seed_1 = make_records(fixture_count=1, seed=1)
    run_seed_2 = make_records(fixture_count=1, seed=2)
    assert run_seed_1[0].payload["event_id"] != run_seed_2[0].payload["event_id"]
