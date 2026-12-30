"""The state of one simulated match, and small helpers that read or change it."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from producer.records import OutgoingRecord

# Stages before kick-off: the whole match is still to play ("delayed" = kick-off is late).
BEFORE_KICK_OFF_STAGES = ("not_started", "delayed")

# Stages in which each kind of market still has minutes to play (used for pricing).
REGULAR_TIME_STAGES = ("not_started", "delayed", "first_half", "half_time", "second_half")
EXTRA_TIME_STAGES = ("awaiting_extra_time", "extra_time_first_half", "extra_time_half_time", "extra_time_second_half")

# Stages in which the match clock runs.
PLAYING_STAGES = ("first_half", "second_half", "extra_time_first_half", "extra_time_second_half")

# Counted statistics, as home/away totals. Every match counts the basic ones; deep-coverage matches also
# count the deep ones (and possession, which is a share, not a count).
BASIC_STATS = ("yellow_cards", "red_cards", "corners", "penalties")
DEEP_STATS = (
    "attacks",
    "dangerous_attacks",
    "shots_on_target",
    "shots_off_target",
    "shots_blocked",
    "goalkeeper_saves",
    "free_kicks",
    "goal_kicks",
    "throw_ins",
    "offsides",
    "injuries",
)

# How a red card changes the goal rates: the team with fewer players scores less, the other team more.
RED_CARD_OWN_FACTOR = 0.7
RED_CARD_OPPONENT_FACTOR = 1.15


def zero_counts() -> dict[str, int]:
    """A fresh home/away counter, used as the starting value of cards, corners and penalties."""
    # Example: zero_counts() returns {"home": 0, "away": 0}
    return {"home": 0, "away": 0}


def even_possession() -> dict[str, int]:
    """Possession before kick-off."""
    # Example: even_possession() returns {"home": 50, "away": 50}
    return {"home": 50, "away": 50}


def zero_stats() -> dict[str, dict[str, int]]:
    """Every counted statistic at 0 for both teams (deep ones too; only deep matches send them)."""
    stats = {}

    for stat_name in BASIC_STATS:
        stats[stat_name] = zero_counts()
    for stat_name in DEEP_STATS:
        stats[stat_name] = zero_counts()

    # Example: {"yellow_cards": {"home": 0, "away": 0}, ..., "injuries": {"home": 0, "away": 0}}
    return stats


@dataclass
class FixtureState:
    """Everything we remember about one match while simulating it."""

    fixture_id: str
    home_team: str
    away_team: str
    competition: str
    knockout: bool
    home_goal_rate: float  # expected goals per 90 minutes
    away_goal_rate: float
    scheduled_start: datetime  # kick-off time
    stoppage_minutes: list[int]  # added minutes announced for period 1, 2, 3 and 4, drawn before the match
    extra_seconds: list[int] = field(default_factory=list)  # seconds played beyond the announced added time

    # Match context and coverage, drawn before the match.
    coverage_level: str = "basic"  # "deep" matches also send attacks, shots, set pieces and possession
    covered_from: str = "venue"  # the scout works at the venue, or from a TV picture
    expected_latency: str = "low"  # how far the feed is expected to run behind the pitch
    coverage_status: str = "confirmed"  # "unconfirmed" until the scout is confirmed (at kick-off at the latest)
    var_available: bool = True  # False: no video referee, so no VAR reviews in this match
    kick_off_delay_seconds: int = 0  # above 0: kick-off is this late, the stage is "delayed" meanwhile
    weather: str = "good"
    pitch_condition: str = "good"
    attendance: int = 0
    kick_off_side: str = "home"

    # Players. Each player is a dict: player_id, name, shirt_number, position, starter.
    squads: dict = field(default_factory=dict)  # side -> all 18 players, starters first
    on_pitch: dict = field(default_factory=dict)  # side -> players on the pitch now
    bench: dict = field(default_factory=dict)  # side -> substitutes not used yet
    booked: dict = field(default_factory=dict)  # side -> player_ids with a yellow card
    hidden_details: dict = field(default_factory=dict)  # incident_id -> details sent later (player, goal type)
    substitution_plan: list[tuple[int, int, str]] = field(default_factory=list)  # (period, second, side)

    # Scenarios, drawn before the match. A period of None means the scenario does not happen.
    abandon_second: int | None = None  # second of the second half at which the match is abandoned
    recovery_period: int | None = None  # a recovery full update is re-sent in this period ...
    recovery_second: int = 0  # ... at this second
    incorrect_odds_period: int | None = None  # one market is priced wrongly in this period ...
    incorrect_odds_second: int = 0  # ... from this second ...
    incorrect_odds_seconds: int = 0  # ... for this many seconds
    disconnect_period: int | None = None  # the scout loses its connection in this period ...
    disconnect_second: int = 0
    disconnect_seconds: int = 0  # ... for this many seconds
    interruption_period: int | None = None  # play is interrupted in this period ...
    interruption_second: int = 0  # ... at this second (or the first calm second after it)
    interruption_seconds: int = 0  # ... for this many seconds
    interruption_reason: str = "other"

    stage: str = "not_started"
    match_minute: int = 0
    stoppage_minute: int = 0
    added_minutes: int | None = None  # added time announced for the current period
    seconds_left_in_period: int = 0
    period_scores: list[dict] = field(default_factory=list)
    stats: dict = field(default_factory=zero_stats)  # stat name -> {"home": n, "away": n}, see BASIC_STATS
    possession: dict = field(default_factory=even_possession)  # percent, home + away = 100
    penalties_started: bool = False
    penalty_score: dict = field(default_factory=zero_counts)
    qualified_side: str | None = None  # knockout only: "home" or "away" once the match is over

    clock_seconds: int = 0  # running match time in seconds (54:12 = 3252), through stoppage time
    incidents: list[dict] = field(default_factory=list)  # every incident not deleted, with corrections applied
    incident_count: int = 0  # incidents created so far; numbers the incident IDs
    var_target_id: str | None = None  # the incident the video referee is reviewing

    markets_open: bool = True  # False after a bet_stop, until the markets reopen
    scout_connected: bool = True  # False while the scout is offline: updates are held back
    held_updates: list[tuple[str, dict, list[str]]] = field(default_factory=list)  # (feed_type, body, tags)

    # The odds side.
    odds_producer: str = "prematch"  # who prices the match: "prematch" until kick-off, then "live"
    price_drift: float = 0.0  # before kick-off, prices drift a little: home expectation x (1 + drift)
    sent_markets: dict = field(default_factory=dict)  # market key -> what was last sent (to send only changes)
    settled_market_keys: set = field(default_factory=set)
    early_settled_keys: set = field(default_factory=set)  # settled before the end because already decided
    cancelled_market_keys: set = field(default_factory=set)  # every bet cancelled; no longer offered
    live_settlements: list[dict] = field(default_factory=list)  # live settlement bodies, confirmed after the match
    last_bet_stop_reason: str | None = None
    reason_pending: str | None = None  # a bet_stop sent without its reason: the reason follows ...
    reason_due_at: datetime | None = None  # ... on an odds_change at this time
    reopened_at: datetime | None = None  # when the markets last reopened after a bet stop
    producer_down: bool = False  # True while the live producer is down: no odds messages
    odds_closed: bool = False  # True once the results are confirmed
    wrong_market_key: str | None = None  # the market priced wrongly right now (incorrect-odds scenario)
    wrong_since: datetime | None = None
    cancel_window: tuple | None = None  # (start, end) of the last incorrect-odds bet_cancel
    late_goal: dict | None = None  # a goal the feed learns about late: when it happened and its match clock

    # The delta being collected for the current second: everything that happens in one second goes out
    # as one match_update (feed_type delta), like the real feed batches its events.
    pending_delta: dict | None = None
    pending_tags: list[str] = field(default_factory=list)
    pending_time: datetime | None = None

    current_time: datetime | None = None  # the time of the moment being simulated
    last_event_time: datetime | None = None
    sequence: int = 0
    records: list[OutgoingRecord] = field(default_factory=list)


def other_side(side: str) -> str:
    if side == "home":
        # Example: other_side("home") returns "away"
        return "away"
    return "home"


def goals_in_periods(fixture: FixtureState, periods: tuple[int, ...]) -> dict[str, int]:
    """Goals of each team in the given periods, e.g. (1, 2) for regular time."""
    goals = {"home": 0, "away": 0}

    for period_score in fixture.period_scores:
        if period_score["period"] in periods:
            goals["home"] = goals["home"] + period_score["home"]
            goals["away"] = goals["away"] + period_score["away"]

    # Example: periods 1 and 2 of a match that is 1-0 at half time and 2-1 now return {"home": 2, "away": 1}
    return goals


def total_score(fixture: FixtureState) -> dict[str, int]:
    """Goals of the whole match (all periods); penalties are not goals."""
    # Example: total_score(fixture) returns {"home": 2, "away": 1}
    return goals_in_periods(fixture, (1, 2, 3, 4))


def regular_time_score(fixture: FixtureState) -> dict[str, int]:
    # Example: regular_time_score(fixture) returns {"home": 1, "away": 1} for a 1-1 after 90 minutes
    return goals_in_periods(fixture, (1, 2))


def first_half_score(fixture: FixtureState) -> dict[str, int]:
    # Example: first_half_score(fixture) returns {"home": 1, "away": 0}
    return goals_in_periods(fixture, (1,))


def add_goal(fixture: FixtureState, side: str, change: int) -> None:
    """Add (change=1) or take back (change=-1) a goal in the current period."""
    current_period_score = fixture.period_scores[-1]
    current_period_score[side] = current_period_score[side] + change


def find_incident(fixture: FixtureState, incident_id: str) -> dict | None:
    """The live incident with this ID, or None if it was deleted."""
    for incident in fixture.incidents:
        if incident["incident_id"] == incident_id:
            # Example: find_incident(fixture, "fixture-0001-inc-0004") returns {"incident_type": "goal", ...}
            return incident
    return None


def last_incident_of(fixture: FixtureState, incident_type: str, side: str) -> dict | None:
    """The most recent live incident of a type for a team, e.g. the goal VAR is checking."""
    found = None

    for incident in fixture.incidents:
        if incident["incident_type"] == incident_type and incident["side"] == side:
            found = incident

    # Example: last_incident_of(fixture, "goal", "home") returns the latest home goal
    return found


def team_goal_rate(fixture: FixtureState, side: str) -> float:
    """Expected goals per 90 minutes for a team right now, after any red cards."""
    if side == "home":
        rate = fixture.home_goal_rate
    else:
        rate = fixture.away_goal_rate

    own_red_cards = fixture.stats["red_cards"][side]
    opponent_red_cards = fixture.stats["red_cards"][other_side(side)]
    rate = rate * (RED_CARD_OWN_FACTOR**own_red_cards) * (RED_CARD_OPPONENT_FACTOR**opponent_red_cards)

    # Example: a home rate of 1.5 with one away red card returns 1.725
    return rate


def minutes_left_in_period(fixture: FixtureState) -> float:
    # Example: 10 minutes and 30 seconds before the end of the period returns 10.5
    return fixture.seconds_left_in_period / 60


def minutes_left_in_first_half(fixture: FixtureState) -> float:
    """Minutes still to play that count for half-time markets."""
    first_half_length = 45 + fixture.stoppage_minutes[0]

    if fixture.stage in BEFORE_KICK_OFF_STAGES:
        minutes = first_half_length
    elif fixture.stage == "first_half":
        minutes = minutes_left_in_period(fixture)
    else:
        minutes = 0.0

    # Example: before kick-off with 2 added minutes returns 47
    return minutes


def minutes_left_in_regular_time(fixture: FixtureState) -> float:
    """Minutes still to play that count for 90-minute markets."""
    second_half_length = 45 + fixture.stoppage_minutes[1]

    if fixture.stage in BEFORE_KICK_OFF_STAGES:
        minutes = 45 + fixture.stoppage_minutes[0] + second_half_length
    elif fixture.stage == "first_half":
        minutes = minutes_left_in_period(fixture) + second_half_length
    elif fixture.stage == "half_time":
        minutes = second_half_length
    elif fixture.stage == "second_half":
        minutes = minutes_left_in_period(fixture)
    else:
        minutes = 0.0

    # Example: at half time with 4 minutes to be added in the second half returns 49
    return minutes


def minutes_left_in_extra_time(fixture: FixtureState) -> float:
    """Minutes of extra time still to play (all of it while regular time is running)."""
    extra_first_length = 15 + fixture.stoppage_minutes[2]
    extra_second_length = 15 + fixture.stoppage_minutes[3]

    if fixture.stage in REGULAR_TIME_STAGES or fixture.stage == "awaiting_extra_time":
        minutes = extra_first_length + extra_second_length
    elif fixture.stage == "extra_time_first_half":
        minutes = minutes_left_in_period(fixture) + extra_second_length
    elif fixture.stage == "extra_time_half_time":
        minutes = extra_second_length
    elif fixture.stage == "extra_time_second_half":
        minutes = minutes_left_in_period(fixture)
    else:
        minutes = 0.0

    # Example: during the extra-time break with 1 added minute to come returns 16
    return minutes
