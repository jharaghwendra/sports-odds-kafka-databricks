"""Unit tests for producer/markets.py: settlement rules, the Poisson score table and prices."""

from __future__ import annotations

import pytest

from producer.markets import (
    ALL_MARKETS,
    MAX_PRICE,
    MIN_PRICE,
    Market,
    final_score_table,
    is_decided,
    market_chances,
    market_id,
    poisson_chances,
    price_from_chance,
    settle_outcome,
    specifiers_of,
    to_qualify_chances,
)

SETTLEMENT_CASES = [
    # market_type, line, outcome, home goals, away goals, expected result
    ("1x2", None, "home", 2, 1, "won"),
    ("1x2", None, "draw", 2, 1, "lost"),
    ("1x2", None, "draw", 1, 1, "won"),
    ("1x2", None, "away", 0, 1, "won"),
    ("double_chance", None, "home_draw", 1, 1, "won"),
    ("double_chance", None, "home_away", 1, 1, "lost"),
    ("double_chance", None, "draw_away", 0, 2, "won"),
    ("draw_no_bet", None, "home", 1, 1, "void"),
    ("draw_no_bet", None, "away", 1, 1, "void"),
    ("draw_no_bet", None, "home", 3, 1, "won"),
    ("total", "2.5", "over", 2, 1, "won"),
    ("total", "2.5", "under", 2, 1, "lost"),
    ("total", "1.5", "under", 1, 0, "won"),
    ("both_teams_score", None, "yes", 1, 1, "won"),
    ("both_teams_score", None, "no", 2, 0, "won"),
    ("ht_1x2", None, "home", 1, 0, "won"),
    ("ht_total", "1.5", "over", 0, 1, "lost"),
]


def case_name(case) -> str:
    """Readable test ID, e.g. 'total-2.5-over-2-1'."""
    parts = [case[0], str(case[1]), case[2], str(case[3]), str(case[4])]
    return "-".join(parts)


@pytest.mark.parametrize("case", SETTLEMENT_CASES, ids=case_name)
def test_settle_outcome(case):
    market_type, line, outcome, home_goals, away_goals, expected = case
    assert settle_outcome(market_type, line, outcome, home_goals, away_goals) == expected


def test_poisson_chances_add_up_to_almost_one():
    total = 0.0
    for chance in poisson_chances(1.4):
        total = total + chance
    assert 0.999 < total <= 1.0


def test_no_expected_goals_means_no_more_goals():
    chances = poisson_chances(0.0)
    assert chances[0] == 1.0
    assert chances[1] == 0.0


def test_score_table_starts_from_the_current_score():
    table = final_score_table(2, 1, 0.0, 0.0)
    first_home, first_away, first_chance = table[0]
    assert (first_home, first_away, first_chance) == (2, 1, 1.0)


def test_three_way_chances_add_up_to_one():
    table = final_score_table(0, 0, 1.4, 1.1)
    chances = market_chances(Market("1x2", None, "regular_time"), table)
    total = chances["home"] + chances["draw"] + chances["away"]
    assert total == pytest.approx(1.0)


def test_double_chance_chances_add_up_to_two():
    """Every score wins exactly two of the three double-chance outcomes."""
    table = final_score_table(0, 0, 1.4, 1.1)
    chances = market_chances(Market("double_chance", None, "regular_time"), table)
    total = chances["home_draw"] + chances["home_away"] + chances["draw_away"]
    assert total == pytest.approx(2.0)


def test_draw_no_bet_leaves_the_draw_out():
    table = final_score_table(0, 0, 1.4, 1.1)
    chances = market_chances(Market("draw_no_bet", None, "regular_time"), table)
    assert chances["home"] + chances["away"] == pytest.approx(1.0)


def test_stronger_team_has_the_lower_price():
    table = final_score_table(0, 0, 2.0, 0.8)
    chances = market_chances(Market("1x2", None, "regular_time"), table)
    assert price_from_chance(chances["home"]) < price_from_chance(chances["away"])


def test_a_passed_line_is_decided():
    table = final_score_table(2, 0, 0.5, 0.5)
    chances = market_chances(Market("total", "1.5", "regular_time"), table)
    assert chances["over"] == pytest.approx(1.0)
    assert is_decided(chances) is True


def test_an_open_market_is_not_decided():
    table = final_score_table(0, 0, 1.4, 1.1)
    chances = market_chances(Market("total", "2.5", "regular_time"), table)
    assert is_decided(chances) is False


def test_to_qualify_counts_a_level_score_with_the_given_chance():
    table = [(1, 0, 0.5), (1, 1, 0.2), (0, 1, 0.3)]
    chances = to_qualify_chances(table, 0.5)
    assert chances["home"] == pytest.approx(0.6)
    assert chances["away"] == pytest.approx(0.4)


def test_price_includes_the_margin():
    assert price_from_chance(0.5) == 1.9


def test_price_is_kept_between_the_limits():
    assert price_from_chance(1.0) == MIN_PRICE
    assert price_from_chance(0.0) == MAX_PRICE
    assert price_from_chance(0.0001) == MAX_PRICE


def test_market_ids_and_specifiers():
    total_market = Market("total", "2.5", "regular_time")
    assert market_id("fx-test-0001", total_market) == "fx-test-0001-total-2.5"
    assert specifiers_of(total_market) == {"total": "2.5"}
    assert specifiers_of(Market("1x2", None, "regular_time")) == {}


def test_every_line_market_has_a_half_goal_line():
    for market in ALL_MARKETS:
        if market.market_type in ("total", "ht_total"):
            assert market.line.endswith(".5")
        else:
            assert market.line is None
