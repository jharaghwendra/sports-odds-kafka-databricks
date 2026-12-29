"""Unit tests for producer/simulator.py: match flow, timing, odds, settlement, extra time and scenarios."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from producer.simulator import (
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
    make_records,
    payloads_of,
    payloads_of_type,
    play_one_match,
    records_for_fixture,
)

LEAGUE = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0)
KNOCKOUT = SimulationSettings(knockout_rate=1.0, goal_cancel_rate=0.0)

# Simulated once per test run and shared, because a match has hundreds of messages.
RECORDS = make_records(fixture_count=4, seed=42)
LEAGUE_MATCH = play_one_match(LEAGUE, seed=42)
PENALTIES_MATCH = play_one_match(KNOCKOUT, seed=42, home_goal_rate=0.0, away_goal_rate=0.0)


def event_time(payload: dict) -> datetime:
    return datetime.fromisoformat(payload["provider_event_time"].replace("Z", "+00:00"))


def stage_order(records) -> list[str]:
    """The stages a match passes through, from its snapshots (recovery snapshots repeat a stage)."""
    stages = []
    for payload in payloads_of_type(records, "match_snapshot"):
        if payload["snapshot_reason"] != "recovery":
            stages.append(payload["stage"])
    return stages


def last_snapshot(records) -> dict:
    return payloads_of_type(records, "match_snapshot")[-1]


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
        if last_snapshot(records)["stage"] == final_stage:
            return records
    raise AssertionError("no seed gives " + final_stage)


# ---------- fixture IDs (DD-18), keys and topics ----------


def test_fixture_prefix_is_built_from_the_start_time():
    start_time = datetime(2026, 12, 26, 14, 30, 0, tzinfo=timezone.utc)
    assert fixture_prefix_for(start_time) == "fx-20261226T143000"


def test_every_id_of_a_fixture_starts_with_its_fixture_id():
    for record in RECORDS:
        payload = record.payload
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


def test_every_fixture_sends_every_message_type():
    for fixture_number in (1, 2, 3, 4):
        message_types = set()
        for payload in payloads_of(records_for_fixture(RECORDS, f"fixture-{fixture_number:04d}")):
            message_types.add(payload["message_type"])
        livegame_types = {"match_snapshot", "match_change", "lineup"}
        liveodds_types = {"odds_change", "bet_stop", "bet_settlement"}
        assert message_types == livegame_types | liveodds_types


# ---------- order and time ----------


def test_producer_sequence_increases_by_one_per_fixture_across_both_topics():
    for fixture_number in (1, 2, 3, 4):
        expected_sequence = 1
        for record in records_for_fixture(RECORDS, f"fixture-{fixture_number:04d}"):
            assert record.payload["producer_sequence"] == expected_sequence
            expected_sequence = expected_sequence + 1


def test_event_time_strictly_increases_per_fixture():
    for fixture_number in (1, 2, 3, 4):
        previous_time = None
        for record in records_for_fixture(RECORDS, f"fixture-{fixture_number:04d}"):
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


def test_match_starts_with_a_pre_match_snapshot_and_kicks_off_ten_minutes_later():
    first = LEAGUE_MATCH[0].payload
    assert first["message_type"] == "match_snapshot"
    assert first["snapshot_reason"] == "pre_match"
    assert event_time(first) == START_TIME

    kick_off = START_TIME + timedelta(minutes=PRE_MATCH_MINUTES)
    assert first["scheduled_start"] == kick_off.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def test_league_match_passes_through_every_stage_in_order():
    assert stage_order(LEAGUE_MATCH) == ["not_started", "first_half", "half_time", "second_half", "ended"]


def test_match_clock_ticks_once_per_minute_including_stoppage_time():
    """45 + 2 minutes in the first half give clock changes 1, 2 ... 45, 45+1 and, when the referee plays a few
    seconds beyond the added time, 45+2 (the whistle sets the final 45+2)."""
    half_time_snapshot = None
    clock_changes_in_first_half = 0
    previous_clock = (0, 0)

    for payload in payloads_of(LEAGUE_MATCH):
        if payload["message_type"] == "match_snapshot" and payload["stage"] == "half_time":
            half_time_snapshot = payload
            break

        if payload["message_type"] == "match_change" and payload["change_type"] == "match_clock":
            clock = (payload["value"]["match_minute"], payload["value"]["stoppage_minute"])
            assert clock > previous_clock
            previous_clock = clock
            clock_changes_in_first_half = clock_changes_in_first_half + 1

    stoppage = half_time_snapshot["stoppage_minute"]
    assert clock_changes_in_first_half in (45 + stoppage - 1, 45 + stoppage)
    assert half_time_snapshot["match_minute"] == 45


def test_odds_change_every_5_to_15_seconds_while_markets_are_open():
    stage = None
    previous_odds_time = None
    gaps_checked = 0

    for payload in payloads_of(LEAGUE_MATCH):
        message_type = payload["message_type"]

        if message_type == "match_snapshot" and payload["snapshot_reason"] != "recovery":
            stage = payload["stage"]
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


# ---------- goals, bet stops and prices ----------


def is_score_message(payload: dict) -> bool:
    """A score change, or the deletion of a goal (which carries the corrected score)."""
    if payload["message_type"] != "match_change":
        return False
    if payload["change_type"] == "score":
        return True
    is_deletion = payload["change_type"] == "incident_deleted"
    return is_deletion and payload["deleted_incident"]["incident_type"] == "goal"


def goal_changes(records) -> list[tuple[int, str]]:
    """(index, scoring side) of every score change that adds a goal."""
    goals = []
    payloads = payloads_of(records)

    for index in range(len(payloads)):
        payload = payloads[index]
        if payload["message_type"] == "match_change" and payload["change_type"] == "score":
            goals.append((index, payload["incident"]["side"]))

    return goals


def score_before(payloads: list[dict], index: int) -> dict:
    """The score as the messages before `index` left it."""
    score = {"home": 0, "away": 0}

    for payload in payloads[:index]:
        if is_score_message(payload):
            score = {"home": payload["value"]["home"], "away": payload["value"]["away"]}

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

    for fixture_number in (1, 2, 3, 4):
        records = records_for_fixture(RECORDS, f"fixture-{fixture_number:04d}")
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
            bet_stop_index = index - 1
            while payloads[bet_stop_index]["message_type"] != "bet_stop":
                bet_stop_index = bet_stop_index - 1

            price_before = home_price_of_1x2(last_odds_message_before(payloads, bet_stop_index))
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
            if is_score_message(payload):
                goals = payload["value"]["home"] + payload["value"]["away"]

            if payload["message_type"] == "odds_change" and goals >= 2:
                for market in payload["markets"]:
                    if market["market_id"].endswith("-total-1.5"):
                        assert market["market_status"] != "active"
                        lines_checked = lines_checked + 1

    assert lines_checked > 0


# ---------- half time and full time ----------


def test_half_time_markets_close_and_settle_on_the_half_time_score():
    half_time_snapshot = None
    for payload in payloads_of_type(LEAGUE_MATCH, "match_snapshot"):
        if payload["stage"] == "half_time":
            half_time_snapshot = payload
    home_goals = half_time_snapshot["score"]["home"]
    away_goals = half_time_snapshot["score"]["away"]

    half_time = settlement(LEAGUE_MATCH, "half_time")
    assert event_time(half_time) > event_time(half_time_snapshot)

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
    final = last_snapshot(LEAGUE_MATCH)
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
    assert last_snapshot(LEAGUE_MATCH)["knockout"] is False
    for payload in payloads_of_type(LEAGUE_MATCH, "odds_change"):
        for market in payload["markets"]:
            assert market["market_type"] != "to_qualify"


def test_nothing_is_sent_after_the_last_settlement():
    assert LEAGUE_MATCH[-1].payload["message_type"] == "bet_settlement"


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
    final = last_snapshot(PENALTIES_MATCH)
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
        if payload["message_type"] == "match_snapshot" and payload["stage"] == "penalties":
            bet_stop = last_odds_message_before(payloads, index)
            assert bet_stop["message_type"] == "bet_stop"
            assert bet_stop["reason"] == "penalty_shootout"
            return
    raise AssertionError("no penalties snapshot")


def test_only_to_qualify_is_offered_during_extra_time():
    stage = None
    checked = 0

    for payload in payloads_of(PENALTIES_MATCH):
        if payload["message_type"] == "match_snapshot":
            stage = payload["stage"]
        if payload["message_type"] == "odds_change" and stage and stage.startswith("extra_time"):
            for market in payload["markets"]:
                assert market["market_type"] == "to_qualify"
            checked = checked + 1

    assert checked > 0


def test_match_won_in_extra_time_settles_to_qualify_after_extra_time():
    records = find_knockout_match("ended_after_extra_time")
    final = last_snapshot(records)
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


# ---------- scenarios ----------


def test_goal_cancelled_by_var_deletes_the_goal_incident():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=1.0)
    records = play_one_match(settings, seed=5, home_goal_rate=3.0, away_goal_rate=3.0)
    payloads = payloads_of(records)

    goal_ids = set()
    for goal in goal_changes(records):
        goal_ids.add(payloads[goal[0]]["incident"]["incident_id"])

    cancelled_count = 0
    for index in range(len(records)):
        if "goal_cancelled" not in records[index].faults:
            continue
        deletion = payloads[index]
        assert deletion["change_type"] == "incident_deleted"
        assert deletion["deleted_incident"]["incident_id"] in goal_ids

        var_stop = last_odds_message_before(payloads, index)
        assert var_stop["message_type"] == "bet_stop"
        assert var_stop["reason"] == "var_review"

        score_then = score_before(payloads, index)
        side = deletion["deleted_incident"]["side"]
        assert deletion["value"][side] == score_then[side] - 1
        cancelled_count = cancelled_count + 1

    assert cancelled_count == len(goal_ids)
    assert cancelled_count > 0
    assert last_snapshot(records)["score"] == {"home": 0, "away": 0}

    for incident in last_snapshot(records)["incidents"]:
        assert incident["incident_type"] != "goal"


def test_recovery_snapshot_repeats_the_current_state():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, recovery_rate=1.0)
    records = play_one_match(settings, seed=8)
    payloads = payloads_of(records)

    recovery_indexes = []
    for index in range(len(records)):
        if "recovery_snapshot" in records[index].faults:
            recovery_indexes.append(index)
    assert len(recovery_indexes) == 1

    index = recovery_indexes[0]
    recovery = payloads[index]
    assert recovery["snapshot_reason"] == "recovery"
    assert recovery["stage"] in ("first_half", "second_half")
    assert recovery["score"] == score_before(payloads, index)
    assert recovery["incidents"] == live_incidents_before(payloads, index)


def test_abandoned_match_voids_every_open_market():
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, abandon_rate=1.0)
    records = play_one_match(settings, seed=3)
    payloads = payloads_of(records)

    assert stage_order(records)[-1] == "abandoned"
    assert "abandoned" in records[-3].faults
    assert payloads[-3]["message_type"] == "match_snapshot"

    interrupted = False
    for payload in payloads_of_type(records, "match_change"):
        if payload["change_type"] == "stage" and payload["value"]["stage"] == "interrupted":
            interrupted = True
    assert interrupted

    last = payloads[-1]
    assert last["message_type"] == "bet_settlement"
    assert last["settlement_scope"] == "abandoned"
    for market in last["markets"]:
        for outcome in market["outcomes"]:
            assert outcome["result"] == "void"

    scopes = []
    for payload in payloads_of_type(records, "bet_settlement"):
        scopes.append(payload["settlement_scope"])
    assert scopes == ["half_time", "abandoned"]


# ---------- incidents: IDs, corrections and deletions ----------

# The incident types each change type can carry. incident_added carries the incidents that change no total.
INCIDENT_CHANGE_TYPES = {
    "score": ("goal",),
    "yellow_cards": ("yellow_card",),
    "red_cards": ("red_card", "yellow_red_card"),
    "corners": ("corner",),
    "penalty_score": ("shootout_scored",),
    "incident_added": (
        "penalty_awarded",
        "penalty_missed",
        "shootout_missed",
        "substitution",
        "var_review",
        "var_decision",
    ),
}
EVERY_SCENARIO = SimulationSettings(
    knockout_rate=0.5,
    goal_cancel_rate=0.3,
    card_delete_rate=0.3,
    recovery_rate=1.0,
    feed_health_rate=1.0,
    scout_disconnect_rate=1.0,
)
SCENARIO_RECORDS = make_records(fixture_count=4, seed=11, settings=EVERY_SCENARIO)


def apply_to_incidents(incidents: list[dict], payload: dict) -> list[dict]:
    """Apply one live-game message to a list of live incidents, as a consumer would."""
    if payload["message_type"] == "match_snapshot":
        # Example: a snapshot replaces the list with its own, complete list
        return list(payload["incidents"])

    if payload["message_type"] != "match_change":
        return incidents  # a lineup carries no incidents

    change_type = payload["change_type"]
    result = []

    if change_type in INCIDENT_CHANGE_TYPES:
        result = list(incidents)
        result.append(payload["incident"])
    elif change_type == "incident_update":
        for incident in incidents:
            if incident["incident_id"] == payload["incident"]["incident_id"]:
                result.append(payload["incident"])
            else:
                result.append(incident)
    elif change_type == "incident_deleted":
        for incident in incidents:
            if incident["incident_id"] != payload["deleted_incident"]["incident_id"]:
                result.append(incident)
    else:
        result = incidents

    return result


def live_incidents_before(payloads: list[dict], index: int) -> list[dict]:
    """The live incidents as the live-game messages before `index` left them."""
    incidents = []

    for payload in payloads[:index]:
        if payload["event_type"] == "livegame":
            incidents = apply_to_incidents(incidents, payload)

    return incidents


def fixture_ids_of(records) -> list[str]:
    ids = []
    for record in records:
        if record.key not in ids:
            ids.append(record.key)
    return ids


def test_every_snapshot_equals_the_replay_of_the_changes_before_it():
    """Applying every change in order gives exactly the incident list of the next snapshot."""
    snapshots_checked = 0

    for records in (RECORDS, SCENARIO_RECORDS):
        for fixture_id in fixture_ids_of(records):
            payloads = payloads_of(records_for_fixture(records, fixture_id))

            for index in range(1, len(payloads)):
                if payloads[index]["message_type"] == "match_snapshot":
                    assert payloads[index]["incidents"] == live_incidents_before(payloads, index)
                    snapshots_checked = snapshots_checked + 1

    assert snapshots_checked > 40


def test_snapshot_incidents_add_up_to_its_totals():
    for payload in payloads_of_type(SCENARIO_RECORDS, "match_snapshot"):
        counts = {}
        for incident in payload["incidents"]:
            key = incident["incident_type"] + "-" + incident["side"]
            counts[key] = counts.get(key, 0) + 1

        stats = payload["stats"]
        for side in ("home", "away"):
            assert counts.get("goal-" + side, 0) == payload["score"][side]
            assert counts.get("yellow_card-" + side, 0) == stats["yellow_cards"][side]
            red_cards = counts.get("red_card-" + side, 0) + counts.get("yellow_red_card-" + side, 0)
            assert red_cards == stats["red_cards"][side]
            assert counts.get("corner-" + side, 0) == stats["corners"][side]
            if "penalty_score" in payload:
                assert counts.get("shootout_scored-" + side, 0) == payload["penalty_score"][side]


def test_every_counted_change_carries_its_incident():
    changes_checked = 0

    for payload in payloads_of_type(RECORDS, "match_change"):
        change_type = payload["change_type"]
        if change_type in INCIDENT_CHANGE_TYPES:
            assert payload["incident"]["incident_type"] in INCIDENT_CHANGE_TYPES[change_type]
            changes_checked = changes_checked + 1
        else:
            assert "incident" not in payload or change_type == "incident_update"

    assert changes_checked > 30


def test_incident_ids_are_unique_and_follow_the_fixture_id():
    for fixture_id in fixture_ids_of(RECORDS):
        seen_ids = set()
        for payload in payloads_of_type(records_for_fixture(RECORDS, fixture_id), "match_change"):
            if payload["change_type"] in INCIDENT_CHANGE_TYPES:
                incident_id = payload["incident"]["incident_id"]
                assert incident_id.startswith(fixture_id + "-inc-")
                assert incident_id not in seen_ids
                seen_ids.add(incident_id)


def test_corrections_add_the_player_to_an_incident_sent_earlier():
    updates_checked = 0

    for fixture_id in fixture_ids_of(RECORDS):
        sent_incidents = {}

        for payload in payloads_of_type(records_for_fixture(RECORDS, fixture_id), "match_change"):
            if payload["change_type"] in INCIDENT_CHANGE_TYPES:
                sent_incidents[payload["incident"]["incident_id"]] = payload["incident"]

            if payload["change_type"] == "incident_update":
                corrected = payload["incident"]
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


def test_incident_match_clock_moves_forward():
    for fixture_id in fixture_ids_of(RECORDS):
        previous_seconds = -1
        for payload in payloads_of_type(records_for_fixture(RECORDS, fixture_id), "match_change"):
            if payload["change_type"] not in INCIDENT_CHANGE_TYPES:
                continue
            minutes_text, seconds_text = payload["incident"]["match_clock"].split(":")
            clock_seconds = int(minutes_text) * 60 + int(seconds_text)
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
        assert deletion["deleted_incident"]["incident_type"] == "yellow_card"
        assert set(deletion["value"].keys()) == {"home", "away"}
        deleted_count = deleted_count + 1

    assert deleted_count > 0
    assert last_snapshot(records)["stats"]["yellow_cards"] == {"home": 0, "away": 0}

    for payload in payloads_of_type(records, "match_change"):
        if payload["change_type"] == "incident_update":
            assert payload["incident"]["incident_type"] != "yellow_card"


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
            assert not is_score_message(between)
        alarms_checked = alarms_checked + 1

    assert alarms_checked > 0


def test_feed_health_stop_is_followed_by_a_recovery_snapshot_then_new_prices():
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
        if between["message_type"] == "match_snapshot" and between["snapshot_reason"] == "recovery":
            recovery_found = True
    assert recovery_found


def find_disconnect_match_with_held_changes() -> list:
    settings = SimulationSettings(knockout_rate=0.0, goal_cancel_rate=0.0, scout_disconnect_rate=1.0)
    for seed in range(1, 60):
        records = play_one_match(settings, seed=seed)
        for record in records:
            if "sent_after_reconnect" in record.faults:
                return records
    raise AssertionError("no seed gives a held change")


def test_scout_disconnect_holds_changes_and_sends_them_late_on_reconnect():
    records = find_disconnect_match_with_held_changes()
    payloads = payloads_of(records)

    disconnect_index = None
    reconnect_index = None
    for index in range(len(payloads)):
        payload = payloads[index]
        if payload["message_type"] == "match_change" and payload["change_type"] == "scout_connection":
            if payload["value"]["scout_connected"]:
                reconnect_index = index
            else:
                disconnect_index = index

    assert "scout_disconnected" in records[disconnect_index].faults
    first_odds_after = last_odds_message_before(payloads, disconnect_index + 2)
    assert first_odds_after["message_type"] == "bet_stop"
    assert first_odds_after["reason"] == "feed_health"

    # While offline nothing reaches the feed: no match changes and no prices.
    for payload in payloads[disconnect_index + 2 : reconnect_index]:
        assert payload["message_type"] != "match_change"
        assert payload["message_type"] != "odds_change"

    # On reconnect: the held changes, late, then a full snapshot, then new prices.
    index = reconnect_index + 1
    held_count = 0
    while "sent_after_reconnect" in records[index].faults:
        held = payloads[index]
        if "incident" in held:
            recorded_at = datetime.fromisoformat(held["incident"]["recorded_at"].replace("Z", "+00:00"))
            assert event_time(held) > recorded_at
        held_count = held_count + 1
        index = index + 1

    assert held_count > 0
    assert payloads[index]["message_type"] == "match_snapshot"
    assert payloads[index]["snapshot_reason"] == "recovery"
    assert payloads[index]["scout_connected"] is True
    assert payloads[index + 1]["message_type"] == "odds_change"


# ---------- realism and reproducibility ----------


def test_match_statistics_are_realistic_on_average():
    records = make_records(fixture_count=12, seed=3)
    goals = 0
    yellow_cards = 0
    corners = 0

    for fixture_number in range(1, 13):
        final = last_snapshot(records_for_fixture(records, f"fixture-{fixture_number:04d}"))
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
