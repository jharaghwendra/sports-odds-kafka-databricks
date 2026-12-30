"""Build the message bodies of the live-odds topic (contract 2.0, DD-21) from the state of a fixture.

The topic is shaped like a live odds feed:
    odds_change              the markets whose price or status changed (the full set at kick-off, after a
                             reopen and in a recovery), always with the match status as the odds side sees it
    bet_stop                 stop bets now; the reason is often only sent later, on an odds_change
    bet_settlement           the results: live right away, confirmed after the match
    bet_settlement_rollback  a settlement was wrong; the markets are open again
    bet_cancel               bets in a time window are cancelled because of an error
    bet_cancel_rollback      a bet_cancel is undone
    fixture_change           a fixture is new, or its kick-off time changed
alive and snapshot_complete belong to a producer, not a fixture; the simulator builds those itself.

Two producers price a fixture, one after the other: "prematch" before kick-off, "live" from kick-off. At
kick-off the prematch producer hands every market over to the live producer.
"""

from __future__ import annotations

import copy

from producer.fixture import (
    BEFORE_KICK_OFF_STAGES,
    EXTRA_TIME_STAGES,
    PLAYING_STAGES,
    REGULAR_TIME_STAGES,
    FixtureState,
    first_half_score,
    minutes_left_in_extra_time,
    minutes_left_in_first_half,
    minutes_left_in_regular_time,
    regular_time_score,
    team_goal_rate,
    total_score,
)
from producer.markets import (
    ALL_MARKETS,
    MAX_PRICE,
    OUTCOMES,
    Market,
    final_score_table,
    is_decided,
    market_chances,
    market_id,
    market_key,
    price_from_chance,
    settle_outcome,
    specifiers_of,
    to_qualify_chances,
)
from producer.messages import ENDED_STAGES, match_clock_text, time_text

PENALTY_HOME_CHANCE = 0.5  # a penalty shootout is treated as a coin toss when pricing
PERIOD_END_MINUTES = {1: 45, 2: 90, 3: 105, 4: 120}  # where the clock of each period stops: 45:00, 90:00, ...
PENALTIES_PERIOD = 5  # the shootout is period 5 in the match status
COUNTED_CARD_TYPES = (
    ("yellow_cards", "yellow_card"),
    ("red_cards", "red_card"),
    ("yellow_red_cards", "yellow_red_card"),
    ("corners", "corner"),
)

# --- Which markets a fixture has ---------------------------------------------------------------------


def fixture_markets(fixture: FixtureState) -> list[Market]:
    """Every market of the fixture, settled or not (to_qualify only in knockout matches)."""
    markets = []

    for market in ALL_MARKETS:
        if market.market_type == "to_qualify" and not fixture.knockout:
            continue
        markets.append(market)

    # Example: a league match has 9 markets, a cup match 10
    return markets


def offered_markets(fixture: FixtureState) -> list[Market]:
    """Markets that can still be bet on later: not settled and not cancelled."""
    markets = []

    for market in fixture_markets(fixture):
        key = market_key(market)
        if key in fixture.settled_market_keys or key in fixture.cancelled_market_keys:
            continue
        markets.append(market)

    # Example: after the half-time settlement, every market except ht_1x2 and ht_total
    return markets


def markets_in_scopes(fixture: FixtureState, scopes: tuple[str, ...]) -> list[Market]:
    """Offered markets whose result is decided by one of the scopes, e.g. ("first_half",)."""
    markets = []

    for market in offered_markets(fixture):
        if market.scope in scopes:
            markets.append(market)

    # Example: markets_in_scopes(fixture, ("first_half",)) returns [ht_1x2, ht_total 1.5]
    return markets


def find_market(fixture: FixtureState, key: str) -> Market:
    """The market with this key, e.g. "total-2.5"."""
    for market in fixture_markets(fixture):
        if market_key(market) == key:
            # Example: find_market(fixture, "1x2") returns Market("1x2", None, "regular_time")
            return market
    raise KeyError(key)


# --- Pricing -----------------------------------------------------------------------------------------


def priced_goal_rate(fixture: FixtureState, side: str) -> float:
    """The goal rate the prices are made from: the real rate, moved by the pre-match drift."""
    rate = team_goal_rate(fixture, side)

    if side == "home":
        # Example: a home rate of 1.5 with a drift of 0.02 returns 1.53
        return rate * (1 + fixture.price_drift)
    return rate * (1 - fixture.price_drift)


def regular_time_table(fixture: FixtureState) -> list[tuple[int, int, float]]:
    """Possible scores after 90 minutes, from the regular-time score and the minutes left."""
    score = regular_time_score(fixture)
    minutes = minutes_left_in_regular_time(fixture)
    home_expected = priced_goal_rate(fixture, "home") * minutes / 90
    away_expected = priced_goal_rate(fixture, "away") * minutes / 90

    # Example: at 1-0 with 30 minutes left, the table starts with (1, 0, 0.36), (1, 1, 0.12), ...
    return final_score_table(score["home"], score["away"], home_expected, away_expected)


def first_half_table(fixture: FixtureState) -> list[tuple[int, int, float]]:
    """Possible half-time scores."""
    score = first_half_score(fixture)
    minutes = minutes_left_in_first_half(fixture)
    home_expected = priced_goal_rate(fixture, "home") * minutes / 90
    away_expected = priced_goal_rate(fixture, "away") * minutes / 90

    # Example: at 0-0 with 10 minutes of the first half left, (0, 0, 0.75) comes first
    return final_score_table(score["home"], score["away"], home_expected, away_expected)


def qualify_chances(fixture: FixtureState) -> dict[str, float]:
    """Chance of each team going through, for to_qualify."""
    if fixture.stage in REGULAR_TIME_STAGES:
        # A draw after 90 minutes goes to extra time, which starts at 0-0 for this purpose.
        minutes = minutes_left_in_extra_time(fixture)
        home_expected = priced_goal_rate(fixture, "home") * minutes / 90
        away_expected = priced_goal_rate(fixture, "away") * minutes / 90
        extra_time_table = final_score_table(0, 0, home_expected, away_expected)
        home_chance_after_draw = to_qualify_chances(extra_time_table, PENALTY_HOME_CHANCE)["home"]
        chances = to_qualify_chances(regular_time_table(fixture), home_chance_after_draw)

    elif fixture.stage in EXTRA_TIME_STAGES:
        score = total_score(fixture)
        minutes = minutes_left_in_extra_time(fixture)
        home_expected = priced_goal_rate(fixture, "home") * minutes / 90
        away_expected = priced_goal_rate(fixture, "away") * minutes / 90
        table = final_score_table(score["home"], score["away"], home_expected, away_expected)
        chances = to_qualify_chances(table, PENALTY_HOME_CHANCE)

    else:
        chances = {"home": PENALTY_HOME_CHANCE, "away": 1.0 - PENALTY_HOME_CHANCE}

    # Example: {"home": 0.62, "away": 0.38}
    return chances


def chances_of(fixture: FixtureState, market: Market, regular_table: list, half_table: list) -> dict[str, float]:
    """The chance of each outcome of a market, from the score tables."""
    if market.market_type == "to_qualify":
        # Example: {"home": 0.62, "away": 0.38}
        return qualify_chances(fixture)

    if market.scope == "first_half":
        return market_chances(market, half_table)

    return market_chances(market, regular_table)


def main_total_line(fixture: FixtureState, regular_table: list) -> str | None:
    """The key of the most balanced total line: the one whose over chance is closest to evens."""
    best_key = None
    best_distance = 2.0

    for market in offered_markets(fixture):
        if market.market_type != "total":
            continue

        over_chance = market_chances(market, regular_table)["over"]
        distance = abs(over_chance - 0.5)

        if distance < best_distance:
            best_distance = distance
            best_key = market_key(market)

    # Example: before kick-off, with 2.7 goals expected, returns "total-2.5"
    return best_key


# --- odds_change -------------------------------------------------------------------------------------


def event_status_of(fixture: FixtureState) -> str:
    """Where the match is, as the odds side reports it."""
    if fixture.odds_closed:
        # Example: after the confirmed settlement returns "closed"
        return "closed"

    if fixture.stage in BEFORE_KICK_OFF_STAGES:
        return "not_started"

    if fixture.stage == "abandoned":
        return "abandoned"

    if fixture.stage in ENDED_STAGES:
        return "ended"

    return "live"


def odds_clock(fixture: FixtureState) -> dict:
    """The clock of the current period: match_time stops at the end of the period (45:00), the time beyond
    it is stoppage_time."""
    period = len(fixture.period_scores)
    end_seconds = PERIOD_END_MINUTES[period] * 60

    if fixture.clock_seconds <= end_seconds:
        clock = {
            "match_time": match_clock_text(fixture.clock_seconds),
            "remaining_time_in_period": match_clock_text(end_seconds - fixture.clock_seconds),
        }
    else:
        clock = {
            "match_time": match_clock_text(end_seconds),
            "stoppage_time": match_clock_text(fixture.clock_seconds - end_seconds),
        }

    if fixture.added_minutes is not None:
        clock["stoppage_time_announced"] = fixture.added_minutes

    # Example: at 46:12 in the first half with 3 minutes added:
    # {"match_time": "45:00", "stoppage_time": "1:12", "stoppage_time_announced": 3}
    return clock


def card_and_corner_counts(fixture: FixtureState) -> dict:
    """Cards and corners per team, counted from the live incidents (deleted ones do not count)."""
    statistics = {}

    for stat_name, incident_type in COUNTED_CARD_TYPES:
        counts = {"home": 0, "away": 0}

        for incident in fixture.incidents:
            if incident["incident_type"] == incident_type:
                counts[incident["side"]] = counts[incident["side"]] + 1

        statistics[stat_name] = counts

    # Example: {"yellow_cards": {"home": 2, "away": 1}, "red_cards": {...}, "yellow_red_cards": {...}, "corners": {...}}
    return statistics


def typed_period_scores(fixture: FixtureState) -> list[dict]:
    """The score of every period, with its type; the shootout is period 5."""
    periods = []

    for period_score in fixture.period_scores:
        if period_score["period"] <= 2:
            period_type = "regular_period"
        else:
            period_type = "overtime"
        periods.append(
            {
                "period": period_score["period"],
                "period_type": period_type,
                "home": period_score["home"],
                "away": period_score["away"],
            }
        )

    if fixture.penalties_started:
        periods.append(
            {
                "period": PENALTIES_PERIOD,
                "period_type": "penalties",
                "home": fixture.penalty_score["home"],
                "away": fixture.penalty_score["away"],
            }
        )

    # Example: [{"period": 1, "period_type": "regular_period", "home": 1, "away": 0}, ...]
    return periods


def match_status_body(fixture: FixtureState) -> dict:
    """The match as the odds producer sees it: status, stage, score, clock and cards."""
    status = {
        "event_status": event_status_of(fixture),
        "stage": fixture.stage,
        "reporting": fixture.scout_connected,
        "score": total_score(fixture),
        "period_scores": typed_period_scores(fixture),
    }

    period_is_on = fixture.stage in PLAYING_STAGES or fixture.stage == "interrupted"

    if period_is_on and len(fixture.period_scores) > 0:
        status["clock"] = odds_clock(fixture)

    if fixture.stage not in BEFORE_KICK_OFF_STAGES:
        status["statistics"] = card_and_corner_counts(fixture)

    # Example: {"event_status": "live", "stage": "second_half", "reporting": True, "score": {...}, ...}
    return status


def market_status_of(
    fixture: FixtureState, market: Market, chances: dict | None, closing_scopes: tuple[str, ...], handing_over: bool
) -> str:
    """The status of one market right now."""
    key = market_key(market)

    if key in fixture.cancelled_market_keys:
        # Example: a market whose bets were all cancelled returns "cancelled"
        return "cancelled"

    if key in fixture.settled_market_keys:
        return "settled"

    if handing_over:
        return "handed_over"

    if market.scope in closing_scopes or is_decided(chances):
        return "deactivated"  # its period is over, or its result is (almost) certain

    if not fixture.markets_open:
        return "suspended"

    return "active"


def priced_outcomes(fixture: FixtureState, market: Market, chances: dict) -> list[dict]:
    """The outcomes of a market with price, probability and whether they are offered.

    In the incorrect-odds scenario, the market priced wrongly gets its prices in reverse order (home and
    away swapped), as a pricing mistake would.
    """
    this_market_id = market_id(fixture.fixture_id, market)
    names = OUTCOMES[market.market_type]
    prices = []
    probabilities = []

    for outcome in names:
        prices.append(price_from_chance(chances[outcome]))
        probabilities.append(round(chances[outcome], 4))

    if market_key(market) == fixture.wrong_market_key:
        prices.reverse()
        probabilities.reverse()

    outcomes = []

    for index in range(len(names)):
        outcomes.append(
            {
                "outcome_id": this_market_id + "-" + names[index],
                "outcome": names[index],
                "price": prices[index],
                "probability": probabilities[index],
                "active": prices[index] < MAX_PRICE,
            }
        )

    # Example: [{"outcome_id": "fx-...-1x2-home", "outcome": "home", "price": 1.85, "probability": 0.5148, ...}]
    return outcomes


def market_entry(
    fixture: FixtureState,
    market: Market,
    tables: tuple[list, list],
    main_line: str | None,
    closing_scopes: tuple[str, ...],
    handing_over: bool,
) -> dict:
    """One market of an odds_change. Only active and suspended markets carry their outcomes."""
    key = market_key(market)
    chances = None

    if key not in fixture.settled_market_keys and key not in fixture.cancelled_market_keys:
        chances = chances_of(fixture, market, tables[0], tables[1])

    status = market_status_of(fixture, market, chances, closing_scopes, handing_over)
    entry = {
        "market_id": market_id(fixture.fixture_id, market),
        "market_type": market.market_type,
        "specifiers": specifiers_of(market),
        "market_status": status,
    }

    if status == "active" or status == "suspended":
        if market.market_type == "total":
            entry["is_main_line"] = key == main_line
        entry["outcomes"] = priced_outcomes(fixture, market, chances)

    # Example: {"market_id": "fx-...-total-2.5", "market_status": "active", "is_main_line": True, "outcomes": [...]}
    return entry


def what_was_sent(entry: dict) -> tuple:
    """The part of a market that counts as a change: status, main line, and every price and active flag.
    The probability moves with every tick and alone is no reason to send a market."""
    prices = []

    for outcome in entry.get("outcomes", []):
        prices.append((outcome["outcome"], outcome["price"], outcome["active"]))

    # Example: ("active", True, (("over", 1.95, True), ("under", 1.8, True)))
    return (entry["market_status"], entry.get("is_main_line"), tuple(prices))


def odds_change_body(
    fixture: FixtureState,
    full: bool = False,
    closing_scopes: tuple[str, ...] = (),
    handing_over: bool = False,
    betstop_reason: str | None = None,
    betting_status: str | None = None,
) -> dict:
    """An odds_change: the match status and the markets that changed since they were last sent.

    full: send every market of the fixture, changed or not (kick-off, reopen, recovery).
    closing_scopes: markets of these scopes are deactivated (their period is over; a settlement follows).
    handing_over: the prematch producer hands every open market over to the live producer.
    """
    body = {"match_status": match_status_body(fixture)}

    if betstop_reason is not None:
        body["betstop_reason"] = betstop_reason

    if betting_status is not None:
        body["betting_status"] = betting_status

    if fixture.odds_producer == "prematch":
        home_rate = priced_goal_rate(fixture, "home")
        away_rate = priced_goal_rate(fixture, "away")
        body["expected_totals"] = round(home_rate + away_rate, 2)
        body["expected_supremacy"] = round(home_rate - away_rate, 2)

    regular_table = regular_time_table(fixture)
    tables = (regular_table, first_half_table(fixture))
    main_line = main_total_line(fixture, regular_table)
    markets = []

    for market in fixture_markets(fixture):
        entry = market_entry(fixture, market, tables, main_line, closing_scopes, handing_over)
        key = market_key(market)
        sent = what_was_sent(entry)

        if full or fixture.sent_markets.get(key) != sent:
            markets.append(entry)
            fixture.sent_markets[key] = sent

    body["markets"] = markets

    # Example: {"match_status": {...}, "markets": [{"market_id": "fx-...-1x2", "market_status": "active", ...}]}
    return body


# --- bet_stop and settlements ------------------------------------------------------------------------


def bet_stop_body(reason: str | None, market_status: str | None = None) -> dict:
    """Stop all bets. Without a reason, the reason follows on an odds_change."""
    body = {}

    if reason is not None:
        body["reason"] = reason

    body["market_group"] = "all"

    if market_status is not None:
        body["market_status"] = market_status

    # Example: bet_stop_body("goal") returns {"reason": "goal", "market_group": "all"}
    return body


def outcome_result(fixture: FixtureState, market: Market, outcome: str) -> str:
    """Won, lost or void (draw no bet on a draw) from the score that counts for the market."""
    if market.market_type == "to_qualify":
        if outcome == fixture.qualified_side:
            result = "won"
        else:
            result = "lost"
    else:
        if market.scope == "first_half":
            score = first_half_score(fixture)
        else:
            score = regular_time_score(fixture)
        result = settle_outcome(market.market_type, market.line, outcome, score["home"], score["away"])

    # Example: "over" of total 2.5 after a 2-1 regular-time score returns "won"
    return result


def market_reference(fixture: FixtureState, market: Market) -> dict:
    # Example: {"market_id": "fx-...-total-2.5", "market_type": "total", "specifiers": {"total": "2.5"}}
    return {
        "market_id": market_id(fixture.fixture_id, market),
        "market_type": market.market_type,
        "specifiers": specifiers_of(market),
    }


def settled_market(fixture: FixtureState, market: Market, settlement_scope: str) -> dict:
    """One market with the result of every outcome. A returned stake is a lost result with void_factor 1.0."""
    this_market_id = market_id(fixture.fixture_id, market)
    entry = market_reference(fixture, market)
    outcomes = []
    void_reason = None

    for outcome in OUTCOMES[market.market_type]:
        settled_outcome = {"outcome_id": this_market_id + "-" + outcome, "outcome": outcome}

        if settlement_scope == "abandoned":
            settled_outcome["result"] = "lost"
            settled_outcome["void_factor"] = 1.0
            void_reason = "event_abandoned"
        else:
            result = outcome_result(fixture, market, outcome)
            if result == "void":
                settled_outcome["result"] = "lost"
                settled_outcome["void_factor"] = 1.0
                void_reason = "draw"
            else:
                settled_outcome["result"] = result

        outcomes.append(settled_outcome)

    if void_reason is not None:
        entry["void_reason"] = void_reason

    entry["outcomes"] = outcomes

    # Example: draw no bet on a 1-1: {"market_id": ..., "void_reason": "draw", "outcomes": [{"result": "lost",
    # "void_factor": 1.0, ...}, ...]}
    return entry


def settlement_body(fixture: FixtureState, settlement_scope: str, markets: list[Market]) -> dict:
    """A live settlement of the given markets; they are remembered as settled."""
    settled = []

    for market in markets:
        settled.append(settled_market(fixture, market, settlement_scope))
        fixture.settled_market_keys.add(market_key(market))

    # Example: {"settlement_scope": "half_time", "certainty": "live", "markets": [{"market_id": "fx-...-ht_1x2", ...}]}
    return {"settlement_scope": settlement_scope, "certainty": "live", "markets": settled}


def confirmed_copy(live_body: dict) -> dict:
    """The confirmed settlement that follows a live one: the same results, now from the official result."""
    body = copy.deepcopy(live_body)
    body["certainty"] = "confirmed"

    # Example: {"settlement_scope": "full_time", "certainty": "confirmed", "markets": [...]}
    return body


def references_body(fixture: FixtureState, markets: list[Market]) -> dict:
    """The markets of a rollback or a cancel, by their identity."""
    references = []

    for market in markets:
        references.append(market_reference(fixture, market))

    # Example: {"markets": [{"market_id": "fx-...-total-1.5", "market_type": "total", ...}]}
    return {"markets": references}


def bet_cancel_body(fixture: FixtureState, markets: list[Market], void_reason: str, start, end) -> dict:
    """Bets on these markets between start and end are cancelled. start None: the whole match."""
    body = {}

    if start is not None:
        body["start_time"] = time_text(start)
        body["end_time"] = time_text(end)

    body["void_reason"] = void_reason
    body["markets"] = references_body(fixture, markets)["markets"]

    # Example: {"start_time": "...", "end_time": "...", "void_reason": "incorrect_odds", "markets": [...]}
    return body


def bet_cancel_rollback_body(fixture: FixtureState, markets: list[Market], start, end) -> dict:
    """Undo the bet_cancel with these markets and this time window."""
    body = {"start_time": time_text(start), "end_time": time_text(end)}
    body["markets"] = references_body(fixture, markets)["markets"]

    # Example: {"start_time": "...", "end_time": "...", "markets": [{"market_id": "fx-...-1x2", ...}]}
    return body


def fixture_change_body(change_type: str, start_time) -> dict:
    # Example: fixture_change_body("start_time", kick_off) returns {"change_type": "start_time", "start_time": "..."}
    return {"change_type": change_type, "start_time": time_text(start_time)}
