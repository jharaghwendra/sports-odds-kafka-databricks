"""Betting markets: which markets a fixture offers, their prices, and how they settle.

Prices come from a Poisson goal model
--------------------------------------
Each team scores at its own rate. For the minutes still to play, the number of further goals of a team
follows a Poisson distribution. Combining both teams gives the chance of every possible final score,
e.g. "2-1 has a 9% chance". Every market is priced from that one table of scores, so the prices of all
markets agree with each other:

    chance of "over 2.5"  = sum of the chances of every final score with 3 or more goals
    price                 = 1 / (chance x (1 + margin)), with a 5% bookmaker margin

The same rules settle a market: settle_outcome() looks at the real final score and says won, lost or
void. Pricing uses exactly that function, summed over the possible scores, so price and settlement can
never disagree.

Which score counts
------------------
    first_half    ht_1x2, ht_total                   goals of period 1
    regular_time  1x2, double_chance, draw_no_bet,   goals after 90 minutes plus stoppage time;
                  total, both_teams_score            extra time and penalties do not count
    whole_match   to_qualify (knockout matches only) who goes through, after extra time and penalties
"""

from __future__ import annotations

import math
from dataclasses import dataclass

BOOKMAKER_MARGIN = 0.05  # 5% margin: the implied probabilities of a market add up to 105%
MIN_PRICE = 1.01
MAX_PRICE = 500.0
MAX_EXTRA_GOALS = 8  # the score table covers up to 8 more goals per team; more is too unlikely to matter
DECIDED_CHANCE = 0.9999  # an outcome this certain means the market is decided: it is suspended, not priced

OUTCOMES = {
    "1x2": ("home", "draw", "away"),
    "double_chance": ("home_draw", "home_away", "draw_away"),
    "draw_no_bet": ("home", "away"),
    "total": ("over", "under"),
    "both_teams_score": ("yes", "no"),
    "ht_1x2": ("home", "draw", "away"),
    "ht_total": ("over", "under"),
    "to_qualify": ("home", "away"),
}


@dataclass(frozen=True)
class Market:
    """One market a fixture can offer, e.g. Market("total", "2.5", "regular_time")."""

    market_type: str
    line: str | None
    scope: str  # first_half, regular_time or whole_match


ALL_MARKETS = (
    Market("1x2", None, "regular_time"),
    Market("double_chance", None, "regular_time"),
    Market("draw_no_bet", None, "regular_time"),
    Market("total", "1.5", "regular_time"),
    Market("total", "2.5", "regular_time"),
    Market("total", "3.5", "regular_time"),
    Market("both_teams_score", None, "regular_time"),
    Market("ht_1x2", None, "first_half"),
    Market("ht_total", "1.5", "first_half"),
    Market("to_qualify", None, "whole_match"),
)


def market_key(market: Market) -> str:
    """Short name of a market, used in its ID."""
    if market.line is None:
        key = market.market_type
    else:
        key = market.market_type + "-" + market.line

    # Example: market_key(Market("total", "2.5", "regular_time")) returns "total-2.5"
    return key


def market_id(fixture_id: str, market: Market) -> str:
    # Example: market_id("fx-test-0001", Market("1x2", None, "regular_time")) returns "fx-test-0001-1x2"
    return fixture_id + "-" + market_key(market)


def specifiers_of(market: Market) -> dict:
    """Market parameters: the goal line for total markets, nothing for the others."""
    specifiers = {}

    if market.line is not None:
        specifiers["total"] = market.line

    # Example: specifiers_of(Market("total", "2.5", "regular_time")) returns {"total": "2.5"}
    return specifiers


# --- Settlement rules --------------------------------------------------------------------------------


def settle_outcome(market_type: str, line: str | None, outcome: str, home_goals: int, away_goals: int) -> str:
    """Result of one outcome for a final score: won, lost or void. Not used for to_qualify."""
    total_goals = home_goals + away_goals
    won = False

    if market_type == "1x2" or market_type == "ht_1x2":
        if outcome == "home":
            won = home_goals > away_goals
        elif outcome == "draw":
            won = home_goals == away_goals
        else:
            won = away_goals > home_goals

    elif market_type == "double_chance":
        if outcome == "home_draw":
            won = home_goals >= away_goals
        elif outcome == "home_away":
            won = home_goals != away_goals
        else:
            won = away_goals >= home_goals

    elif market_type == "draw_no_bet":
        if home_goals == away_goals:
            # Example: draw_no_bet on a 1-1 draw returns "void" (the stake is given back)
            return "void"
        if outcome == "home":
            won = home_goals > away_goals
        else:
            won = away_goals > home_goals

    elif market_type == "total" or market_type == "ht_total":
        line_value = float(line)
        if outcome == "over":
            won = total_goals > line_value
        else:
            won = total_goals < line_value

    elif market_type == "both_teams_score":
        both_scored = home_goals > 0 and away_goals > 0
        if outcome == "yes":
            won = both_scored
        else:
            won = not both_scored

    if won:
        result = "won"
    else:
        result = "lost"

    # Example: settle_outcome("total", "2.5", "over", 2, 1) returns "won"
    return result


# --- The Poisson score table ---------------------------------------------------------------------------


def poisson_chances(expected_goals: float) -> list[float]:
    """Chance of 0, 1, 2 ... MAX_EXTRA_GOALS further goals for a team that expects `expected_goals`."""
    chances = []
    chance = math.exp(-expected_goals)

    for goals in range(MAX_EXTRA_GOALS + 1):
        if goals > 0:
            chance = chance * expected_goals / goals
        chances.append(chance)

    # Example: poisson_chances(1.0) returns [0.368, 0.368, 0.184, 0.061, ...]
    return chances


def final_score_table(
    home_goals_now: int, away_goals_now: int, home_expected: float, away_expected: float
) -> list[tuple[int, int, float]]:
    """Every possible final score with its chance, starting from the current score."""
    home_chances = poisson_chances(home_expected)
    away_chances = poisson_chances(away_expected)
    table = []

    for home_extra in range(MAX_EXTRA_GOALS + 1):
        for away_extra in range(MAX_EXTRA_GOALS + 1):
            chance = home_chances[home_extra] * away_chances[away_extra]
            table.append((home_goals_now + home_extra, away_goals_now + away_extra, chance))

    # Example: final_score_table(1, 0, 0.5, 0.4) starts with (1, 0, 0.449), (1, 1, 0.180), ...
    return table


def market_chances(market: Market, score_table: list[tuple[int, int, float]]) -> dict[str, float]:
    """Chance of each outcome of a market, from the score table. A void result is left out (draw no bet)."""
    outcomes = OUTCOMES[market.market_type]
    won_chance = {}
    void_chance = {}

    for outcome in outcomes:
        won_chance[outcome] = 0.0
        void_chance[outcome] = 0.0

    table_total = 0.0

    for home_goals, away_goals, chance in score_table:
        table_total = table_total + chance

        for outcome in outcomes:
            result = settle_outcome(market.market_type, market.line, outcome, home_goals, away_goals)
            if result == "won":
                won_chance[outcome] = won_chance[outcome] + chance
            elif result == "void":
                void_chance[outcome] = void_chance[outcome] + chance

    chances = {}

    for outcome in outcomes:
        counted_chance = table_total - void_chance[outcome]
        if counted_chance > 0:
            chances[outcome] = won_chance[outcome] / counted_chance
        else:
            chances[outcome] = 0.0

    # Example: for "1x2" with a 0-0 score and 90 minutes left: {"home": 0.47, "draw": 0.26, "away": 0.27}
    return chances


def to_qualify_chances(score_table: list[tuple[int, int, float]], home_chance_if_level: float) -> dict[str, float]:
    """Chance of each team going through. A level score goes on (extra time or penalties) and is
    counted with home_chance_if_level, e.g. 0.5 for penalties."""
    home_chance = 0.0
    table_total = 0.0

    for home_goals, away_goals, chance in score_table:
        table_total = table_total + chance
        if home_goals > away_goals:
            home_chance = home_chance + chance
        elif home_goals == away_goals:
            home_chance = home_chance + chance * home_chance_if_level

    home_chance = home_chance / table_total
    chances = {"home": home_chance, "away": 1.0 - home_chance}

    # Example: home wins 50%, draws 20%, loses 30%, level chance 0.5 returns {"home": 0.6, "away": 0.4}
    return chances


def price_from_chance(chance: float) -> float:
    """Decimal price with the bookmaker margin, kept between MIN_PRICE and MAX_PRICE."""
    if chance <= 0:
        # Example: an impossible outcome gets the highest price, 500.0
        return MAX_PRICE

    price = 1.0 / (chance * (1.0 + BOOKMAKER_MARGIN))

    if price < MIN_PRICE:
        price = MIN_PRICE
    if price > MAX_PRICE:
        price = MAX_PRICE

    # Example: price_from_chance(0.5) returns 1.9 (a fair 2.0 minus the margin)
    return round(price, 2)


def decided_by_score(market: Market, home_goals: int, away_goals: int) -> bool:
    """True when the score so far already decides the market, whatever happens next: over a goal line
    once there are more goals than the line, or both teams to score once both have scored."""
    if market.market_type == "total" or market.market_type == "ht_total":
        # Example: total 1.5 at 2-0 returns True (over has won); total 2.5 at 2-0 returns False
        return home_goals + away_goals > float(market.line)

    if market.market_type == "both_teams_score":
        return home_goals > 0 and away_goals > 0

    return False


def is_decided(chances: dict[str, float]) -> bool:
    """True when one outcome is (almost) certain, e.g. over 1.5 after two goals."""
    decided = False

    for outcome in chances:
        if chances[outcome] >= DECIDED_CHANCE:
            decided = True

    # Example: is_decided({"over": 1.0, "under": 0.0}) returns True
    return decided
