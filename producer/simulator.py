"""Match simulator: plays football matches second by second and turns them into contract 2.0 messages.

The live-game topic follows the shape of a real live match-data feed (DD-21): one match_update message
type in three variants, each with a header (stage, clock, bet status, coverage) on every message:
    full          the whole match state with every incident so far; sent before the match, on every stage
                  change and on recovery; split into pages when there are many incidents
    delta         what happened in one second: new incidents and the new totals they changed; a delta
                  with nothing but the header is a clock tick, an added-time announcement or a stage change
    delta_update  a correction of an incident sent earlier (the player added later), or its deletion,
                  with the corrected totals
Around them: match_list (the day's matches, once), lineup (both squads) and match_stop (the feed ends).

The live-odds topic follows the shape of a real live odds feed (odds_messages.py): two producers, prematch
before kick-off and live from kick-off; an odds_change carries only the markets that changed, with the
match status; settlements come live and are confirmed after the match; each producer sends alive every
10 seconds.

A match, as the feed sends it
-----------------------------
    before the first match   match_list
    kick-off - 10 min   full (pre_match) + lineup + fixture_change(new) + prematch odds_change every 2 minutes
                        (only the markets whose price drifted)
    kick-off            full (first_half) + kick_off incident; the prematch producer hands every market
                        over, the live producer sends every price; a late kick-off is a full (delayed) and a
                        fixture_change(start_time) first
    every second        random events, at realistic rates per 90 minutes. Each one is an incident with its
                        own ID, match clock (54:12) and entry time, sent in a delta with the totals it changed:
                          goal         bet_stop(goal) -> delta with the score 3 s later -> odds reopen 60 s
                                       later -> delta_update with scorer, goal type and assist 30-90 s later
                                       (VAR sometimes reviews it; an overturned goal is deleted)
                          penalty      bet_stop(penalty) + penalty_awarded -> sometimes a VAR review ->
                                       the kick a minute later: a penalty goal or penalty_missed
                          red card     bet_stop(red_card) -> red card (a second yellow is a yellow_red_card)
                                       -> odds reopen 45 s later; VAR sometimes overturns a straight red
                          yellow card  yellow card -> delta_update with the player (sometimes deleted)
                          corner       corner
                          danger       bet_stop(possible_goal) -> odds reopen 20-40 s later, no goal
                        deep coverage only: attacks, dangerous attacks, ball safe, shots (on and off target,
                        blocked, woodwork), free kicks, goal kicks, throw-ins, offsides and injuries, with a
                        pitch position for shots, free kicks, corners, penalties and goals
    every minute        a header-only delta (the clock); deep coverage: possession at second 30
    at 45:00 / 90:00    a header-only delta with the added minutes announced for the period
    55-85 minutes       substitutions, 3 to 5 per team, in 2 or 3 windows (sometimes one at half time)
    once, sometimes     interruption: bet_stop(match_interrupted) -> stage interrupted with a reason
                        -> 2-6 minutes later back to play, odds reopen
    every 5-15 s        odds_change with the markets that changed, while the markets are open
    bet stops           most in-play bet_stops come without a reason; an odds_change gives it 4-10 s later.
                        A reopen sends every price; odds_change messages in the next 15 s carry
                        betting_status (why bets had stopped)
    a market decided    over 1.5 after the second goal (or both teams to score): settled 20 s after the goal
    45 + added time     full (half_time) -> odds_change (half-time markets deactivated) -> bet_settlement(half_time)
    90 + added time     full (ended) -> odds_change (all deactivated) -> bet_settlement(full_time); a level
                        knockout match goes to extra time and penalties first
    5-15 min later      every settlement again, certainty confirmed -> odds_change (closed) -> match_stop

Scenarios (valid data that the pipeline must handle; listed in the record's synthetic-fault header):
    goal_cancelled          VAR deletes a goal: delta_update with the corrected score
    settlement_rolled_back  ... and a market the goal had decided is rolled back (bet_settlement_rollback)
    card_deleted            a yellow card entered by mistake is deleted
    recovery_update         the feed re-sends a full update in the middle of a half
    scout_disconnected      the scout goes offline for 2-5 minutes: bets stop, the updates of that time are
                            held back and sent on reconnect (sent_after_reconnect), with their original
                            match clock and entry time, followed by a full update
    abandoned               the match stops in the second half; every open market is refunded
    producer_down           the live odds producer sends nothing for 40-90 s (no alive either); it comes back
                            with alive(subscribed false), every price again, then snapshot_complete
    incorrect_odds          1x2 is priced wrongly for 30-90 s; the bets taken meanwhile are cancelled
    cancel_widened          ... and sometimes all bets on it: rollback of the cancel, a new one without a window
    late_goal               the feed learns about a goal 15-30 s late; bets taken meanwhile are cancelled

Every fixture is simulated on its own; the messages of all fixtures are then sorted by event time, as a
live feed would interleave them. producer_sequence goes up by 1 for every message of a fixture, across
both topics, so the pipeline can always tell which message is newer (DD-15).
"""

from __future__ import annotations

import copy
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from random import Random

from producer.fixture import (
    FixtureState,
    add_goal,
    find_incident,
    first_half_score,
    last_incident_of,
    other_side,
    regular_time_score,
    team_goal_rate,
    total_score,
)
from producer.markets import Market, decided_by_score, market_id, market_key
from producer.messages import (
    STATS_OF_INCIDENT,
    add_to_delta,
    correction_body,
    full_update_pages,
    header_body,
    lineup_body,
    match_clock_text,
    match_list_body,
    match_stop_body,
    new_incident,
    remove_incident,
    time_text,
)
from producer.odds_messages import (
    bet_cancel_body,
    bet_cancel_rollback_body,
    bet_stop_body,
    confirmed_copy,
    find_market,
    fixture_change_body,
    markets_in_scopes,
    odds_change_body,
    offered_markets,
    references_body,
    settlement_body,
)
from producer.players import (
    CARD_WEIGHTS,
    booked_players_on_pitch,
    bring_back,
    choose_assist,
    choose_card_player,
    choose_own_goal_player,
    choose_scorer,
    choose_weighted,
    create_squad,
    player_ref,
    send_off,
    shootout_taker,
    start_lineups,
    substitute,
)
from producer.records import OutgoingRecord

SCHEMA_VERSION = "2.0"
LEAGUE_COMPETITION = "Synthetic Premier Division"
CUP_COMPETITION = "Synthetic Cup"
MATCH_LIST_KEY = "match_list"  # Kafka key of the match_list message, which belongs to no single fixture

# Periods: stage while playing, minute the period starts at, and its length in minutes.
PERIODS = {
    1: ("first_half", 0, 45),
    2: ("second_half", 45, 45),
    3: ("extra_time_first_half", 90, 15),
    4: ("extra_time_second_half", 105, 15),
}
STOPPAGE_RANGES = {1: (0, 4), 2: (1, 7), 3: (0, 2), 4: (0, 3)}  # added minutes announced, drawn per period
EXTRA_SECONDS_RANGE = (0, 45)  # the referee plays a little beyond the announced added time
ALL_SCOPES = ("first_half", "regular_time", "whole_match")

PRE_MATCH_MINUTES = 10
PRE_MATCH_ODDS_EVERY_SECONDS = 120
KICK_OFF_DELAY_SECONDS = (300, 900)  # a late kick-off is 5 to 15 minutes late
HALF_TIME_BREAK_MINUTES = 15
EXTRA_TIME_BREAK_MINUTES = 5
EXTRA_TIME_HALF_TIME_MINUTES = 1
PENALTIES_BREAK_MINUTES = 2
ABANDON_WAIT_MINUTES = 10
MATCH_MINUTES_ESTIMATE = 130  # pre-match + both halves + break, used to place a run so it ends "now"

ODDS_INTERVAL_SECONDS = (5, 15)  # an odds_change every 5 to 15 seconds while markets are open
CALM_END_SECONDS = 150  # no new events in the last 150 seconds of a period, so every reaction finishes in it
POSSESSION_SECOND = 30  # deep coverage: possession is sent at second 30 of every minute

# Events per team per 90 minutes. Goal rates differ per fixture (team strength) and are drawn below.
HOME_GOAL_RATE_RANGE = (1.2, 2.0)  # a bit above the 2.7 goals per match we want, because play
AWAY_GOAL_RATE_RANGE = (0.8, 1.6)  # pauses after every event and the end of each period stays calm
YELLOW_CARDS_PER_TEAM = 1.75
RED_CARDS_PER_TEAM = 0.06
PENALTIES_PER_TEAM = 0.13  # for a team with the average goal rate
AVERAGE_GOAL_RATE = 1.4
HOME_CORNERS = 5.5
AWAY_CORNERS = 4.5
POSSIBLE_GOAL_ALARMS_PER_TEAM = 2.0  # dangerous attacks that stop bets without a goal
SECONDS_PER_90_MINUTES = 5400

# Deep coverage only: the high-frequency events, per team per 90 minutes, in the order they are rolled.
DEEP_EVENT_RATES = (
    ("attack", 50.0),
    ("dangerous_attack", 45.0),
    ("ball_safe", 40.0),
    ("shot_on_target", 3.2),
    ("shot_off_target", 5.0),
    ("woodwork", 0.3),
    ("shot_blocked", 3.5),
    ("free_kick", 11.0),
    ("goal_kick", 8.0),
    ("throw_in", 22.0),
    ("offside", 2.0),
    ("injury", 1.0),
)
POSSESSION_SWING = 3  # possession moves up to 3 points around the team's usual share every minute

# Incident types that carry a pitch position (deep coverage only).
POSITIONED_TYPES = (
    "goal",
    "shot_on_target",
    "shot_off_target",
    "woodwork",
    "shot_blocked",
    "free_kick",
    "corner",
    "penalty_awarded",
)
PENALTY_SPOT_X = 89  # the penalty spot, seen from the team attacking towards x = 100

# Goal details, added with the scorer.
OWN_GOAL_CHANCE = 0.04
HEADER_CHANCE = 0.20
FREE_KICK_CHANCE = 0.05
ASSIST_CHANCE = 0.70

# Delays, in seconds after the event, of the messages that follow a goal, a card, a penalty or an alarm.
SCORE_CHANGE_DELAY = 3
REOPEN_AFTER_GOAL = 60
VAR_CHECK_CHANCE = 0.10  # share of goals that VAR checks and lets stand
VAR_REVIEW_DELAY = 30
VAR_CONFIRM_DELAY = 70
REOPEN_AFTER_VAR_CHECK = 75
CANCEL_GOAL_DELAY = 90
REOPEN_AFTER_CANCEL = 100
RED_CARD_CHANGE_DELAY = 2
REOPEN_AFTER_RED_CARD = 45
YELLOW_RED_CHANCE = 0.5  # a red card is a second yellow if a booked player is on the pitch
RED_CARD_VAR_CHANCE = 0.15  # share of straight red cards that VAR reviews ...
RED_CARD_OVERTURN_CHANCE = 0.4  # ... and of those, the share it overturns
RED_CARD_VAR_REVIEW_DELAY = 15
RED_CARD_VAR_DECISION_DELAY = 60
REOPEN_AFTER_RED_CARD_VAR = 70
PENALTY_VAR_CHANCE = 0.25
PENALTY_OVERTURN_CHANCE = 0.35
PENALTY_HANDBALL_SHARE = 0.2
PENALTY_SCORED_IN_PLAY_CHANCE = 0.78
PENALTY_VAR_REVIEW_DELAY = 20
PENALTY_VAR_DECISION_DELAY = 60
PENALTY_KICK_DELAY = 60
PENALTY_KICK_DELAY_AFTER_VAR = 90
REOPEN_AFTER_PENALTY_OVERTURN = 70
REOPEN_AFTER_PENALTY_MISS = 20  # after the kick
PLAYER_UPDATE_DELAY = (30, 90)  # the player of a goal or card is added this long after the incident
CARD_DELETE_DELAY = (60, 120)
REOPEN_AFTER_ALARM = (20, 40)
DISCONNECT_SECONDS = (120, 300)  # how long the scout stays offline
INTERRUPTION_SECONDS = (120, 360)  # how long play stops in an interruption

# The odds side.
PRODUCER_NAMES = ("prematch", "live")
PRODUCER_KEY_PREFIX = "producer-"  # Kafka key of alive and snapshot_complete, e.g. "producer-live"
ALIVE_EVERY_SECONDS = 10  # every producer sends an alive message this often
PRODUCER_DOWN_START_MINUTES = (20, 35)  # the live producer goes down this long after the scheduled kick-off ...
PRODUCER_DOWN_SECONDS = (40, 90)  # ... for this long
SNAPSHOT_COMPLETE_DELAY = 5  # seconds after the producer is back: every recovery odds_change has been sent
RECOVERY_ID = 1
REASON_LATER_CHANCE = 0.7  # share of in-play bet stops sent without a reason; it follows on an odds_change
REASON_LATER_REASONS = ("possible_goal", "goal", "red_card", "penalty", "var_review")
BETSTOP_REASON_DELAY = (4, 10)
BETTING_STATUS_SECONDS = 15  # odds_change messages this soon after a reopen still say why bets had stopped
PRE_MATCH_DRIFT_STEP = 0.01  # pre-match prices move a little every 2 minutes ...
MAX_PRE_MATCH_DRIFT = 0.05  # ... but never far from the model
EARLY_SETTLEMENT_DELAY = 20  # a market decided by a goal is settled this long after the goal
CONFIRM_DELAY_SECONDS = (300, 900)  # the confirmed settlements follow 5 to 15 minutes after the final whistle
LATE_GOAL_DELAY = (15, 30)  # late goal: the feed learns about the goal this long after it happened ...
LATE_BETS_CANCEL_DELAY = 90  # ... and cancels the bets taken in between this long after the bet stop
INCORRECT_ODDS_SECONDS = (30, 90)  # how long a market is priced wrongly
WRONG_MARKET_KEY = "1x2"  # the market that is priced wrongly (never settled before the end)
CANCEL_WIDEN_CHANCE = 0.3  # share of incorrect-odds cancels that are widened to every bet on the market
CANCEL_WIDEN_DELAY = (120, 300)

SECONDS_BETWEEN_PENALTIES = 60
PENALTY_SCORED_CHANCE = 0.75
PENALTY_ROUNDS = 5
MAX_PENALTY_ROUNDS = 30  # safety stop for sudden death

# Substitutions per team: how many, in how many windows, and when.
SUBSTITUTIONS_PER_TEAM = (3, 5)
SUBSTITUTION_WINDOWS = (2, 3)
SUBSTITUTION_SECONDS = (10 * 60, 40 * 60)  # second-half seconds: minute 55 to 85
HALF_TIME_SUBSTITUTION_CHANCE = 0.3
EXTRA_TIME_SUBSTITUTION_CHANCE = 0.5

# Match context and coverage.
WEATHER_OPTIONS = ("good", "medium", "bad", "indoor")
WEATHER_WEIGHTS = (60, 25, 10, 5)
PITCH_OPTIONS = ("good", "medium", "bad")
PITCH_WEIGHTS = (70, 22, 8)
ATTENDANCE_RANGE = (4000, 60000)
INTERRUPTION_REASONS = ("water_break", "injury", "weather", "crowd_trouble", "technical", "other")
INTERRUPTION_WEIGHTS = (30, 35, 10, 10, 10, 5)
TV_COVERAGE_CHANCE = 0.4  # a basic match is covered from a TV picture this often; deep matches from the venue
UNCONFIRMED_COVERAGE_CHANCE = 0.2  # share of matches whose coverage is confirmed only at kick-off
VENUE_LATENCY_OPTIONS = ("low", "moderate")
VENUE_LATENCY_WEIGHTS = (80, 20)
TV_LATENCY_OPTIONS = ("moderate", "high", "very_high")
TV_LATENCY_WEIGHTS = (50, 40, 10)

# Which VAR subject belongs to each incident type that VAR can review.
VAR_SUBJECT_OF = {"goal": "goal", "red_card": "red_card", "penalty_awarded": "penalty"}

TEAM_NAMES = (
    "Northbridge Rovers",
    "Eastfield Athletic",
    "Harbour City",
    "Kingsmoor United",
    "Riverside Town",
    "Westvale Wanderers",
    "Ashford Albion",
    "Stonegate FC",
    "Millbrook Rangers",
    "Oakhurst County",
    "Ironside Borough",
    "Lakeshore Rovers",
    "Redcliff United",
    "Silverton Athletic",
    "Thornbury Town",
    "Whitecross City",
)


@dataclass
class SimulationSettings:
    """Share of fixtures (or goals, or cards) that get each scenario."""

    knockout_rate: float = 0.5  # share of fixtures that are cup matches (extra time and penalties possible)
    deep_coverage_rate: float = 0.5  # share of fixtures with deep coverage (attacks, shots, set pieces, possession)
    var_rate: float = 0.8  # share of fixtures with a video referee
    delay_rate: float = 0.1  # share of fixtures that kick off 5 to 15 minutes late
    interruption_rate: float = 0.15  # share of fixtures with a temporary interruption
    goal_cancel_rate: float = 0.05  # share of goals deleted by VAR (in matches with VAR)
    card_delete_rate: float = 0.03  # share of yellow cards entered by mistake and deleted
    recovery_rate: float = 0.0  # share of fixtures that get a recovery full update
    scout_disconnect_rate: float = 0.0  # share of fixtures whose scout goes offline for a few minutes
    abandon_rate: float = 0.0  # share of fixtures abandoned in the second half
    producer_down_rate: float = 0.0  # chance that the live odds producer goes down once in the run
    incorrect_odds_rate: float = 0.0  # share of fixtures in which one market is priced wrongly for a while
    late_goal_rate: float = 0.0  # share of goals the feed learns about late (bets taken meanwhile are cancelled)


@dataclass
class SimulationContext:
    """What every simulation step needs besides the fixture itself."""

    rng: Random
    settings: SimulationSettings
    livegame_topic: str
    liveodds_topic: str
    producer_down_from: datetime | None = None  # the live producer is down from this moment ...
    producer_back_at: datetime | None = None  # ... until this one (then a recovery follows)


# --- Creating fixtures -------------------------------------------------------------------------------


def fixture_prefix_for(start_time: datetime) -> str:
    """Prefix that makes fixture IDs unique per producer run: built from the run's start time.

    A real provider never reuses a fixture ID. Without a per-run prefix, every run would create
    'fixture-0001' again, and Gold would mix different matches into one current-state row (DD-18).
    """
    # Example: fixture_prefix_for(datetime(2026, 12, 26, 14, 30, 0, tzinfo=timezone.utc)) returns "fx-20261226T143000"
    return "fx-" + start_time.strftime("%Y%m%dT%H%M%S")


def choose_scenario_moment(rng: Random, rate: float, periods: tuple[int, ...]) -> tuple[int | None, int]:
    """Decide whether a scenario happens, and in which period and second (between minute 5 and 30)."""
    if rng.random() >= rate:
        # Example: no scenario returns (None, 0)
        return None, 0

    period = rng.choice(periods)
    second = rng.randint(5 * 60, 30 * 60)
    return period, second


def plan_substitutions(rng: Random, knockout: bool) -> list[tuple[int, int, str]]:
    """When each team makes its substitutions: (period, second, side), drawn before the match."""
    substitution_plan = []

    for side in ("home", "away"):
        window_count = rng.randint(SUBSTITUTION_WINDOWS[0], SUBSTITUTION_WINDOWS[1])
        windows = []

        for _ in range(window_count):
            windows.append((2, rng.randint(SUBSTITUTION_SECONDS[0], SUBSTITUTION_SECONDS[1])))

        if rng.random() < HALF_TIME_SUBSTITUTION_CHANCE:
            windows[0] = (2, 1)  # the first change is made at half time

        substitution_count = rng.randint(SUBSTITUTIONS_PER_TEAM[0], SUBSTITUTIONS_PER_TEAM[1])

        for number in range(substitution_count):
            if number < len(windows):
                window = windows[number]  # every window gets at least one substitution
            else:
                window = rng.choice(windows)
            substitution_plan.append((window[0], window[1], side))

        if knockout and rng.random() < EXTRA_TIME_SUBSTITUTION_CHANCE:
            substitution_plan.append((3, 1, side))  # one more change at the start of extra time

    # Example: [(2, 1, "home"), (2, 1310, "home"), (2, 2045, "home"), (2, 990, "away"), ...]
    return substitution_plan


def starting_possession(fixture: FixtureState) -> int:
    """The home team's usual share of the ball, from the team strengths (35 to 65 percent)."""
    share = round(50 + (fixture.home_goal_rate - fixture.away_goal_rate) * 10)
    share = max(35, min(65, share))

    # Example: home rate 1.8 and away rate 1.2 returns 56
    return share


def draw_coverage(rng: Random, settings: SimulationSettings, fixture: FixtureState) -> None:
    """How the match is covered: level, from where, expected latency, VAR, and whether it is confirmed."""
    if rng.random() < settings.deep_coverage_rate:
        fixture.coverage_level = "deep"

    # Deep coverage needs a scout at the venue; a basic match is sometimes followed on a TV picture.
    if fixture.coverage_level == "basic" and rng.random() < TV_COVERAGE_CHANCE:
        fixture.covered_from = "tv"
        fixture.expected_latency = rng.choices(TV_LATENCY_OPTIONS, weights=TV_LATENCY_WEIGHTS)[0]
    else:
        fixture.covered_from = "venue"
        fixture.expected_latency = rng.choices(VENUE_LATENCY_OPTIONS, weights=VENUE_LATENCY_WEIGHTS)[0]

    if rng.random() < UNCONFIRMED_COVERAGE_CHANCE:
        fixture.coverage_status = "unconfirmed"

    fixture.var_available = rng.random() < settings.var_rate


def create_fixtures(
    fixture_count: int,
    start_time: datetime,
    rng: Random,
    settings: SimulationSettings,
    fixture_prefix: str = "fixture",
) -> list[FixtureState]:
    """Create the matches. All of them are scheduled to kick off PRE_MATCH_MINUTES after start_time."""
    kick_off = start_time + timedelta(minutes=PRE_MATCH_MINUTES)
    fixtures = []

    for number in range(1, fixture_count + 1):
        # Pick two different team names in a repeatable way.
        home_index = (2 * (number - 1)) % len(TEAM_NAMES)
        away_index = (2 * (number - 1) + 1) % len(TEAM_NAMES)

        knockout = rng.random() < settings.knockout_rate
        if knockout:
            competition = CUP_COMPETITION
        else:
            competition = LEAGUE_COMPETITION

        stoppage_minutes = []
        extra_seconds = []

        for period in (1, 2, 3, 4):
            lowest = STOPPAGE_RANGES[period][0]
            highest = STOPPAGE_RANGES[period][1]
            announced = rng.randint(lowest, highest)
            stoppage_minutes.append(announced)

            if announced > 0:
                extra_seconds.append(rng.randint(EXTRA_SECONDS_RANGE[0], EXTRA_SECONDS_RANGE[1]))
            else:
                extra_seconds.append(0)  # no added time announced, so the half ends on time

        fixture = FixtureState(
            # e.g. "fx-20261226T143000-0001" (the CLI's default prefix) or "fixture-0001" (this function's default)
            fixture_id=f"{fixture_prefix}-{number:04d}",
            home_team=TEAM_NAMES[home_index],
            away_team=TEAM_NAMES[away_index],
            competition=competition,
            knockout=knockout,
            home_goal_rate=rng.uniform(HOME_GOAL_RATE_RANGE[0], HOME_GOAL_RATE_RANGE[1]),
            away_goal_rate=rng.uniform(AWAY_GOAL_RATE_RANGE[0], AWAY_GOAL_RATE_RANGE[1]),
            scheduled_start=kick_off,
            stoppage_minutes=stoppage_minutes,
            extra_seconds=extra_seconds,
        )

        draw_coverage(rng, settings, fixture)
        fixture.weather = rng.choices(WEATHER_OPTIONS, weights=WEATHER_WEIGHTS)[0]
        fixture.pitch_condition = rng.choices(PITCH_OPTIONS, weights=PITCH_WEIGHTS)[0]
        fixture.attendance = rng.randint(ATTENDANCE_RANGE[0], ATTENDANCE_RANGE[1])
        fixture.kick_off_side = rng.choice(("home", "away"))

        if rng.random() < settings.delay_rate:
            fixture.kick_off_delay_seconds = rng.randint(KICK_OFF_DELAY_SECONDS[0], KICK_OFF_DELAY_SECONDS[1])

        fixture.squads = {
            "home": create_squad(TEAM_NAMES[home_index], home_index + 1),
            "away": create_squad(TEAM_NAMES[away_index], away_index + 1),
        }
        start_lineups(fixture)
        fixture.substitution_plan = plan_substitutions(rng, knockout)
        fixture.possession = {"home": starting_possession(fixture), "away": 100 - starting_possession(fixture)}

        if rng.random() < settings.abandon_rate:
            # Abandoned between the 55th and the 85th minute.
            fixture.abandon_second = rng.randint(10 * 60, 40 * 60)

        # A match that is abandoned has its other scenarios in the first half, so they finish first.
        if fixture.abandon_second is None:
            scenario_periods = (1, 2)
        else:
            scenario_periods = (1,)

        moment = choose_scenario_moment(rng, settings.recovery_rate, scenario_periods)
        fixture.recovery_period = moment[0]
        fixture.recovery_second = moment[1]

        moment = choose_scenario_moment(rng, settings.incorrect_odds_rate, scenario_periods)
        fixture.incorrect_odds_period = moment[0]
        fixture.incorrect_odds_second = moment[1]
        fixture.incorrect_odds_seconds = rng.randint(INCORRECT_ODDS_SECONDS[0], INCORRECT_ODDS_SECONDS[1])

        moment = choose_scenario_moment(rng, settings.scout_disconnect_rate, scenario_periods)
        fixture.disconnect_period = moment[0]
        fixture.disconnect_second = moment[1]
        fixture.disconnect_seconds = rng.randint(DISCONNECT_SECONDS[0], DISCONNECT_SECONDS[1])

        moment = choose_scenario_moment(rng, settings.interruption_rate, scenario_periods)
        fixture.interruption_period = moment[0]
        fixture.interruption_second = moment[1]
        fixture.interruption_seconds = rng.randint(INTERRUPTION_SECONDS[0], INTERRUPTION_SECONDS[1])
        fixture.interruption_reason = rng.choices(INTERRUPTION_REASONS, weights=INTERRUPTION_WEIGHTS)[0]

        fixtures.append(fixture)

    # Example: 2 fixtures, "fixture-0001" (Northbridge Rovers v Eastfield Athletic) and "fixture-0002"
    return fixtures


# --- Sending messages --------------------------------------------------------------------------------


def new_event_id(rng: Random) -> str:
    """Create a UUID from the seeded random generator, so --seed gives repeatable IDs."""
    # Example: new_event_id(Random(1)) returns "a5b3...-...-4...-..."
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def live_producer_is_down(context: SimulationContext, moment: datetime) -> bool:
    """True while the live odds producer sends nothing: from the outage until 1 second after it is back,
    when its recovery odds go out."""
    if context.producer_down_from is None:
        # Example: a run without an outage returns False
        return False

    recovered_at = context.producer_back_at + timedelta(seconds=1)
    return context.producer_down_from <= moment < recovered_at


def send(
    context: SimulationContext,
    fixture: FixtureState,
    event_type: str,
    message_type: str,
    body: dict,
    at: datetime | None = None,
    producer: str | None = None,
) -> OutgoingRecord | None:
    """Add the envelope to a message body and store the message as an outgoing record of the fixture.

    A delta still being collected goes out first, so messages always leave in the order things happened.
    `at` is the event time (default: now). Messages sent at the same moment are spaced 1 millisecond
    apart, so event time always moves forward. An odds message names its producer (default: the one
    pricing the fixture now); nothing is sent while that is the live producer and it is down.
    """
    flush_delta(context, fixture)

    if at is None:
        event_time = fixture.current_time
    else:
        event_time = at

    if producer is None:
        producer = fixture.odds_producer

    if event_type == "liveodds" and producer == "live" and live_producer_is_down(context, event_time):
        # Example: an odds_change during the outage returns None
        return None

    if fixture.last_event_time is not None and event_time <= fixture.last_event_time:
        event_time = fixture.last_event_time + timedelta(milliseconds=1)

    fixture.last_event_time = event_time
    fixture.sequence = fixture.sequence + 1

    payload = {
        "event_id": new_event_id(context.rng),
        "event_type": event_type,
        "message_type": message_type,
        "schema_version": SCHEMA_VERSION,
        "fixture_id": fixture.fixture_id,
        "provider_event_time": time_text(event_time),
        "producer_sequence": fixture.sequence,
    }

    if event_type == "livegame":
        topic = context.livegame_topic
    else:
        topic = context.liveodds_topic
        payload["producer"] = producer

    for field_name in body:
        payload[field_name] = body[field_name]

    record = OutgoingRecord(topic=topic, key=fixture.fixture_id, payload=payload)
    fixture.records.append(record)

    # Example: a record for topic "sports.livegame.v1", key "fixture-0001", payload {"event_id": ..., ...}
    return record


def send_update(
    context: SimulationContext,
    fixture: FixtureState,
    feed_type: str,
    body: dict,
    tags: list[str] | tuple[str, ...] = (),
    at: datetime | None = None,
) -> OutgoingRecord:
    """Send a match_update (delta or delta_update) with the current header, plus scenario tags."""
    update = {"feed_type": feed_type, "header": header_body(fixture)}

    for field_name in body:
        update[field_name] = body[field_name]

    record = send(context, fixture, "livegame", "match_update", update, at)

    for tag in tags:
        record.faults.append(tag)

    # Example: a match_update record with feed_type "delta" and one new corner incident
    return record


def send_full(
    context: SimulationContext, fixture: FixtureState, update_reason: str, tags: tuple[str, ...] = ()
) -> list[OutgoingRecord]:
    """Send the full match state, in as many pages as it needs. Returns the records of the pages."""
    records = []

    for page in full_update_pages(fixture, update_reason):
        record = send(context, fixture, "livegame", "match_update", page)
        for tag in tags:
            record.faults.append(tag)
        records.append(record)

    # Example: send_full(context, fixture, "stage_change") returns one record for a basic match
    return records


def queue_delta(
    context: SimulationContext,
    fixture: FixtureState,
    incident: dict | None = None,
    stat_names: tuple[str, ...] = (),
    with_score: bool = False,
    with_penalty_score: bool = False,
    tags: tuple[str, ...] = (),
) -> None:
    """Add something that happened now to the delta of this second (started if needed).

    Called with nothing, it makes sure a header-only delta goes out: a clock tick, an added-time
    announcement or a stage change, which the header shows.
    """
    if fixture.pending_delta is not None and fixture.pending_time != fixture.current_time:
        flush_delta(context, fixture)  # a new second: the delta of the earlier second goes out first

    if fixture.pending_delta is None:
        fixture.pending_delta = {}
        fixture.pending_tags = []
        fixture.pending_time = fixture.current_time

    add_to_delta(fixture.pending_delta, fixture, incident, stat_names, with_score, with_penalty_score)

    for tag in tags:
        if tag not in fixture.pending_tags:
            fixture.pending_tags.append(tag)


def flush_delta(context: SimulationContext, fixture: FixtureState) -> None:
    """Send the delta collected for the current second, if there is one.

    While the scout is offline nothing reaches the feed: a delta with incidents is held back and sent on
    reconnect; a delta without incidents (clock, possession) is dropped, the reconnect full update has it.
    """
    if fixture.pending_delta is None:
        return

    body = fixture.pending_delta
    tags = fixture.pending_tags
    collected_at = fixture.pending_time
    fixture.pending_delta = None
    fixture.pending_tags = []
    fixture.pending_time = None

    if not fixture.scout_connected:
        if "incidents" in body:
            fixture.held_updates.append(("delta", body, tags))
        return

    send_update(context, fixture, "delta", body, tags, collected_at)


def send_correction(context: SimulationContext, fixture: FixtureState, body: dict, tags: tuple[str, ...] = ()):
    """Send a delta_update (an incident corrected or deleted); held back while the scout is offline."""
    flush_delta(context, fixture)

    if not fixture.scout_connected:
        fixture.held_updates.append(("delta_update", body, list(tags)))
        return

    send_update(context, fixture, "delta_update", body, tags)


def send_header_update(context: SimulationContext, fixture: FixtureState) -> None:
    """Send a header-only delta at once, e.g. for a stage change during play."""
    queue_delta(context, fixture)
    flush_delta(context, fixture)


def count_incident(fixture: FixtureState, incident: dict, change: int) -> None:
    """Add an incident to the statistics it counts for (change 1), or take it off again (change -1).

    A shot on target counts as a save for the goalkeeper of the other team.
    """
    incident_type = incident["incident_type"]
    side = incident["side"]

    for stat_name in STATS_OF_INCIDENT.get(incident_type, ()):
        if stat_name == "goalkeeper_saves":
            stat_side = other_side(side)
        else:
            stat_side = side
        fixture.stats[stat_name][stat_side] = fixture.stats[stat_name][stat_side] + change


def send_incident(context: SimulationContext, fixture: FixtureState, incident: dict, tags: tuple[str, ...] = ()):
    """Count a new incident and add it, with the totals it changed, to the delta of this second."""
    count_incident(fixture, incident, 1)
    incident_type = incident["incident_type"]
    stat_names = STATS_OF_INCIDENT.get(incident_type, ())
    changes_score = incident_type == "goal"
    changes_penalty_score = incident_type == "shootout_scored"
    queue_delta(context, fixture, incident, stat_names, changes_score, changes_penalty_score, tags)


def add_tags(record: OutgoingRecord | None, tags: tuple[str, ...]) -> None:
    """Add scenario names to a record's synthetic-fault list (nothing if the record was not sent)."""
    if record is None:
        return

    for tag in tags:
        record.faults.append(tag)


def betting_status_now(fixture: FixtureState) -> str | None:
    """Right after a reopen, odds_change messages still say why bets had stopped."""
    if fixture.reopened_at is None or fixture.last_bet_stop_reason is None:
        return None

    seconds_since_reopen = (fixture.current_time - fixture.reopened_at).total_seconds()

    if seconds_since_reopen < BETTING_STATUS_SECONDS:
        # Example: 5 seconds after a goal's bet stop ended returns "goal"
        return fixture.last_bet_stop_reason
    return None


def send_odds(
    context: SimulationContext,
    fixture: FixtureState,
    full: bool = False,
    closing_scopes: tuple[str, ...] = (),
    handing_over: bool = False,
    betstop_reason: str | None = None,
    force: bool = False,
    producer: str | None = None,
    tags: tuple[str, ...] = (),
) -> OutgoingRecord | None:
    """Send an odds_change with the markets that changed (all of them when full).

    Nothing is sent when nothing changed, unless force is set (an odds_change about the match status only)
    or a bet-stop reason is due. Returns the record, or None when nothing was sent.
    """
    body = odds_change_body(fixture, full, closing_scopes, handing_over, betstop_reason, betting_status_now(fixture))
    has_news = full or force or betstop_reason is not None or len(body["markets"]) > 0

    if not has_news:
        # Example: at half time the prices do not move, so a second odds_change returns None
        return None

    record = send(context, fixture, "liveodds", "odds_change", body, producer=producer)
    add_tags(record, tags)
    return record


def send_bet_stop(
    context: SimulationContext, fixture: FixtureState, reason: str, market_status: str | None = None
) -> OutgoingRecord | None:
    """Stop all bets until the markets reopen.

    During play, the reason of a bet stop is often not known at once: the bet_stop then comes without
    it, and an odds_change carries it a few seconds later. While the scout is offline, the trading side
    does not know what happens on the pitch, so match events send no bet stop (the markets are already
    stopped). Returns None in that case.
    """
    if not fixture.scout_connected and reason != "feed_health":
        # Example: a goal while the scout is offline returns None
        return None

    fixture.markets_open = False
    fixture.last_bet_stop_reason = reason
    sent_reason = reason

    if reason in REASON_LATER_REASONS and context.rng.random() < REASON_LATER_CHANCE:
        sent_reason = None
        fixture.reason_pending = reason
        fixture.reason_due_at = fixture.current_time + timedelta(seconds=random_delay(context, BETSTOP_REASON_DELAY))

    return send(context, fixture, "liveodds", "bet_stop", bet_stop_body(sent_reason, market_status))


def send_late_reason(context: SimulationContext, fixture: FixtureState) -> None:
    """The reason of a bet_stop sent without one, on an odds_change while bets are still stopped."""
    if fixture.reason_due_at is None or fixture.current_time < fixture.reason_due_at:
        return

    reason = fixture.reason_pending
    fixture.reason_pending = None
    fixture.reason_due_at = None

    if not fixture.markets_open:
        send_odds(context, fixture, betstop_reason=reason)


def send_settlement_of(
    context: SimulationContext, fixture: FixtureState, settlement_scope: str, markets: list[Market]
) -> OutgoingRecord | None:
    """Settle these markets live, and keep the settlement so it can be confirmed after the match."""
    body = settlement_body(fixture, settlement_scope, markets)
    fixture.live_settlements.append(copy.deepcopy(body))

    # Example: settles over and under of total 1.5 after the second goal, scope "market_decided"
    return send(context, fixture, "liveodds", "bet_settlement", body)


def send_settlement(context: SimulationContext, fixture: FixtureState, settlement_scope: str, scopes: tuple[str, ...]):
    # Example: send_settlement(context, fixture, "half_time", ("first_half",)) settles ht_1x2 and ht_total
    return send_settlement_of(context, fixture, settlement_scope, markets_in_scopes(fixture, scopes))


def reopen_markets(context: SimulationContext, fixture: FixtureState) -> bool:
    """Open the markets again with every price, unless the scout is offline. Returns True if opened."""
    if not fixture.scout_connected:
        # Example: while the scout is offline returns False and the markets stay stopped
        return False

    fixture.markets_open = True
    fixture.reopened_at = fixture.current_time
    send_odds(context, fixture, full=True)
    return True


def hand_over_to_live(context: SimulationContext, fixture: FixtureState) -> None:
    """At kick-off the prematch producer hands every market over; the live producer prices from now on."""
    send_odds(context, fixture, full=True, handing_over=True)
    fixture.odds_producer = "live"
    fixture.price_drift = 0.0
    fixture.sent_markets = {}  # the live producer starts with the full set


def score_for_market(fixture: FixtureState, market: Market) -> dict[str, int] | None:
    """The score that counts for a market right now, or None if a goal now no longer counts for it."""
    if market.scope == "regular_time":
        # Example: total 1.5 in the second half returns the regular-time score, e.g. {"home": 1, "away": 1}
        return regular_time_score(fixture)

    if market.scope == "first_half" and fixture.stage == "first_half":
        return first_half_score(fixture)

    return None


def settle_decided_markets(context: SimulationContext, fixture: FixtureState) -> None:
    """Settle at once every market the score has already decided, e.g. over 1.5 after the second goal."""
    decided = []

    for market in offered_markets(fixture):
        score = score_for_market(fixture, market)
        if score is not None and decided_by_score(market, score["home"], score["away"]):
            decided.append(market)

    if len(decided) == 0:
        return

    for market in decided:
        fixture.early_settled_keys.add(market_key(market))

    send_settlement_of(context, fixture, "market_decided", decided)


def forget_settlement(fixture: FixtureState, market: Market) -> None:
    """Take a rolled-back market out of the settlements kept for confirmation."""
    rolled_back_id = market_id(fixture.fixture_id, market)
    kept_settlements = []

    for body in fixture.live_settlements:
        kept_markets = []

        for settled in body["markets"]:
            if settled["market_id"] != rolled_back_id:
                kept_markets.append(settled)

        body["markets"] = kept_markets
        if len(kept_markets) > 0:
            kept_settlements.append(body)

    fixture.live_settlements = kept_settlements


def roll_back_settlements(context: SimulationContext, fixture: FixtureState, tags: tuple[str, ...]) -> None:
    """A goal was cancelled: markets it had decided are no longer decided, so their settlement is rolled
    back. They are open again and settle later."""
    undecided = []

    for key in sorted(fixture.early_settled_keys):
        market = find_market(fixture, key)
        score = score_for_market(fixture, market)
        if score is not None and not decided_by_score(market, score["home"], score["away"]):
            undecided.append(market)

    if len(undecided) == 0:
        return

    for market in undecided:
        fixture.early_settled_keys.discard(market_key(market))
        fixture.settled_market_keys.discard(market_key(market))
        forget_settlement(fixture, market)

    record = send(context, fixture, "liveodds", "bet_settlement_rollback", references_body(fixture, undecided))
    add_tags(record, tags + ("settlement_rolled_back",))


def confirm_results(context: SimulationContext, fixture: FixtureState) -> None:
    """Minutes after the final whistle the official result confirms every live settlement; then the
    odds side closes the match."""
    move_seconds(fixture, random_delay(context, CONFIRM_DELAY_SECONDS))

    for body in fixture.live_settlements:
        send(context, fixture, "liveodds", "bet_settlement", confirmed_copy(body), producer="prematch")

    fixture.odds_closed = True
    send_odds(context, fixture, force=True, producer="prematch")


def move_clock(fixture: FixtureState, minutes: int) -> None:
    """Let time pass without play, e.g. during a break."""
    fixture.current_time = fixture.current_time + timedelta(minutes=minutes)


def move_seconds(fixture: FixtureState, seconds: int) -> None:
    fixture.current_time = fixture.current_time + timedelta(seconds=seconds)


# --- Pitch positions ---------------------------------------------------------------------------------


def pitch_position(rng: Random, incident_type: str, side: str) -> dict:
    """Where on the pitch an incident happened: x 0-100 from the home goal line to the away goal line,
    y 0-100 from one touchline to the other. The home team attacks towards x = 100."""
    y = rng.randint(20, 80)

    if incident_type == "corner":
        x = 100
        y = rng.choice((0, 100))
    elif incident_type == "penalty_awarded":
        x = PENALTY_SPOT_X
        y = 50
    elif incident_type == "free_kick":
        x = rng.randint(30, 85)
        y = rng.randint(5, 95)
    elif incident_type == "goal":
        x = rng.randint(82, 97)
        y = rng.randint(30, 70)
    else:
        x = rng.randint(68, 96)  # shots

    if side == "away":
        x = 100 - x  # the away team attacks the other way

    # Example: pitch_position(rng, "shot_on_target", "home") returns {"x": 84, "y": 41}
    return {"x": x, "y": y}


def add_position(context: SimulationContext, fixture: FixtureState, incident: dict) -> None:
    """Deep coverage only: add the pitch position to an incident type that has one."""
    if fixture.coverage_level == "deep" and incident["incident_type"] in POSITIONED_TYPES:
        incident["position"] = pitch_position(context.rng, incident["incident_type"], incident["side"])


# --- Playing a period, second by second --------------------------------------------------------------


def period_seconds(fixture: FixtureState, period: int) -> int:
    """How long a period really lasts: its length, the announced added minutes and a few extra seconds."""
    length = PERIODS[period][2]

    # Example: 45 minutes + 3 added minutes + 20 extra seconds returns 2900
    return (length + fixture.stoppage_minutes[period - 1]) * 60 + fixture.extra_seconds[period - 1]


def kick_off_side_of(fixture: FixtureState, period: int) -> str:
    """The team that kicks off a period: the kick-off team in periods 1 and 3, the other team in 2 and 4."""
    if period in (1, 3):
        # Example: kick_off_side_of(fixture, 1) returns "away" when the away team kicked off the match
        return fixture.kick_off_side
    return other_side(fixture.kick_off_side)


def start_period(context: SimulationContext, fixture: FixtureState, period: int) -> None:
    """Kick off a period: new stage, a fresh period score, open markets, a full update and the kick-off,
    then every price (at the first kick-off, after the prematch producer has handed over)."""
    stage = PERIODS[period][0]
    start_minute = PERIODS[period][1]

    fixture.stage = stage
    fixture.coverage_status = "confirmed"  # the scout is there by kick-off
    fixture.match_minute = start_minute
    fixture.stoppage_minute = 0
    fixture.added_minutes = None
    fixture.clock_seconds = start_minute * 60
    fixture.seconds_left_in_period = period_seconds(fixture, period)
    fixture.period_scores.append({"period": period, "home": 0, "away": 0})
    fixture.markets_open = True
    send_full(context, fixture, "stage_change")

    send_incident(context, fixture, new_incident(fixture, "kick_off", kick_off_side_of(fixture, period)))
    flush_delta(context, fixture)

    if fixture.odds_producer == "prematch":
        hand_over_to_live(context, fixture)
    send_odds(context, fixture, full=True)


def update_clock(fixture: FixtureState, start_minute: int, length: int, second: int) -> None:
    """Set the match clock for a second of the period. Added time counts as stoppage minutes.

    Example for the first half: 45:00 shows 45, 46:00 shows 45+1 (match_minute 45, stoppage_minute 1).
    """
    elapsed_minutes = second // 60

    if elapsed_minutes <= length:
        fixture.match_minute = start_minute + elapsed_minutes
        fixture.stoppage_minute = 0
    else:
        fixture.match_minute = start_minute + length
        fixture.stoppage_minute = elapsed_minutes - length


def event_chances(fixture: FixtureState) -> list[tuple[str, str, float]]:
    """Chance of each random event in one second of play."""
    chances = []

    for side in ("home", "away"):
        goal_chance = team_goal_rate(fixture, side) / SECONDS_PER_90_MINUTES
        chances.append(("goal", side, goal_chance))
        chances.append(("yellow_card", side, YELLOW_CARDS_PER_TEAM / SECONDS_PER_90_MINUTES))
        chances.append(("red_card", side, RED_CARDS_PER_TEAM / SECONDS_PER_90_MINUTES))
        # A team that attacks more wins more penalties: scaled by its goal rate against the average.
        penalty_rate = PENALTIES_PER_TEAM * team_goal_rate(fixture, side) / AVERAGE_GOAL_RATE
        chances.append(("penalty", side, penalty_rate / SECONDS_PER_90_MINUTES))
        chances.append(("possible_goal", side, POSSIBLE_GOAL_ALARMS_PER_TEAM / SECONDS_PER_90_MINUTES))

        if side == "home":
            corners = HOME_CORNERS
        else:
            corners = AWAY_CORNERS
        chances.append(("corner", side, corners / SECONDS_PER_90_MINUTES))

    # Example: [("goal", "home", 0.00028), ("yellow_card", "home", 0.00032), ...]
    return chances


def plan(pending: dict, second: int, action: str, detail: str) -> None:
    """Remember an action to carry out at a later second of the period.

    detail is the side ("home" / "away") or, for actions on an existing incident, its incident_id.
    """
    if second not in pending:
        pending[second] = []
    pending[second].append((action, detail))


def random_delay(context: SimulationContext, delay_range: tuple[int, int]) -> int:
    # Example: random_delay(context, (30, 90)) returns 47
    return context.rng.randint(delay_range[0], delay_range[1])


def send_dangerous_attack(context: SimulationContext, fixture: FixtureState, side: str) -> None:
    """Deep coverage only: the dangerous attack that leads to a goal or a goal alarm is an incident too."""
    if fixture.coverage_level == "deep":
        send_incident(context, fixture, new_incident(fixture, "dangerous_attack", side))


def start_red_card(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, side: str) -> int:
    """Bets stop for a red card; the card follows 2 seconds later. Returns how many seconds play stops."""
    send_bet_stop(context, fixture, "red_card")
    has_booked_player = len(booked_players_on_pitch(fixture, side)) > 0

    if has_booked_player and context.rng.random() < YELLOW_RED_CHANCE:
        plan(pending, second + RED_CARD_CHANGE_DELAY, "yellow_red_card", side)
        plan(pending, second + REOPEN_AFTER_RED_CARD, "reopen", side)
        # Example: a second yellow is never reviewed by VAR, so play stops for 45 seconds
        return REOPEN_AFTER_RED_CARD

    plan(pending, second + RED_CARD_CHANGE_DELAY, "red_card", side)

    if fixture.var_available and context.rng.random() < RED_CARD_VAR_CHANCE:
        plan(pending, second + RED_CARD_VAR_REVIEW_DELAY, "var_review", "red_card-" + side)
        if context.rng.random() < RED_CARD_OVERTURN_CHANCE:
            plan(pending, second + RED_CARD_VAR_DECISION_DELAY, "overturn_red_card", side)
        else:
            plan(pending, second + RED_CARD_VAR_DECISION_DELAY, "var_confirmed", side)
        plan(pending, second + REOPEN_AFTER_RED_CARD_VAR, "reopen", side)
        return REOPEN_AFTER_RED_CARD_VAR

    plan(pending, second + REOPEN_AFTER_RED_CARD, "reopen", side)
    return REOPEN_AFTER_RED_CARD


def start_penalty(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, side: str) -> int:
    """A penalty is awarded: bets stop, maybe VAR reviews it, then it is taken. Returns seconds play stops."""
    send_bet_stop(context, fixture, "penalty")
    incident = new_incident(fixture, "penalty_awarded", side)

    if context.rng.random() < PENALTY_HANDBALL_SHARE:
        incident["penalty_reason"] = "handball"
    else:
        incident["penalty_reason"] = "foul"
    add_position(context, fixture, incident)
    send_incident(context, fixture, incident)

    kick_delay = PENALTY_KICK_DELAY

    if fixture.var_available and context.rng.random() < PENALTY_VAR_CHANCE:
        plan(pending, second + PENALTY_VAR_REVIEW_DELAY, "var_review", "penalty_awarded-" + side)

        if context.rng.random() < PENALTY_OVERTURN_CHANCE:
            plan(pending, second + PENALTY_VAR_DECISION_DELAY, "overturn_penalty", side)
            plan(pending, second + REOPEN_AFTER_PENALTY_OVERTURN, "reopen", side)
            # Example: VAR takes the penalty back, so play stops for 70 seconds and nobody kicks
            return REOPEN_AFTER_PENALTY_OVERTURN

        plan(pending, second + PENALTY_VAR_DECISION_DELAY, "var_confirmed", side)
        kick_delay = PENALTY_KICK_DELAY_AFTER_VAR

    if context.rng.random() < PENALTY_SCORED_IN_PLAY_CHANCE:
        plan(pending, second + kick_delay, "penalty_goal", side)
        reopen_delay = kick_delay + REOPEN_AFTER_GOAL
    else:
        plan(pending, second + kick_delay, "penalty_missed", side)
        reopen_delay = kick_delay + REOPEN_AFTER_PENALTY_MISS

    plan(pending, second + reopen_delay, "reopen", side)
    return reopen_delay


def start_late_goal(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, side: str) -> int:
    """The feed learns about a goal 15-30 seconds late: bets are still taken meanwhile, so they are
    cancelled afterwards. Returns how many seconds play stops."""
    delay = random_delay(context, LATE_GOAL_DELAY)
    fixture.late_goal = {"happened_at": fixture.current_time, "clock_seconds": fixture.clock_seconds}
    plan(pending, second + delay, "late_goal_stop", side)
    plan(pending, second + delay + SCORE_CHANGE_DELAY, "late_goal", side)
    plan(pending, second + delay + REOPEN_AFTER_GOAL, "reopen", side)
    plan(pending, second + delay + LATE_BETS_CANCEL_DELAY, "cancel_late_bets", side)

    # Example: a goal learned 20 seconds late stops new events for 110 seconds
    return delay + LATE_BETS_CANCEL_DELAY


def can_be_late(context: SimulationContext, fixture: FixtureState) -> bool:
    """A goal can only be entered late while the scout and the live producer are both working."""
    working = fixture.scout_connected and not fixture.producer_down

    # Example: with --late-goal-rate 1 and everything working returns True
    return working and context.rng.random() < context.settings.late_goal_rate


def start_goal(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, side: str) -> int:
    """Bets stop at once, the score follows a few seconds later; VAR sometimes reviews the goal."""
    if can_be_late(context, fixture):
        return start_late_goal(context, fixture, pending, second, side)

    send_bet_stop(context, fixture, "goal")
    send_dangerous_attack(context, fixture, side)

    if fixture.var_available and context.rng.random() < context.settings.goal_cancel_rate:
        plan(pending, second + SCORE_CHANGE_DELAY, "goal_to_cancel", side)
        plan(pending, second + VAR_REVIEW_DELAY, "var_review", "goal-" + side)
        plan(pending, second + CANCEL_GOAL_DELAY, "cancel_goal", side)
        plan(pending, second + REOPEN_AFTER_CANCEL, "reopen", side)
        return REOPEN_AFTER_CANCEL

    plan(pending, second + SCORE_CHANGE_DELAY, "goal", side)

    if fixture.var_available and context.rng.random() < VAR_CHECK_CHANCE:
        plan(pending, second + VAR_REVIEW_DELAY, "var_review", "goal-" + side)
        plan(pending, second + VAR_CONFIRM_DELAY, "var_confirmed", side)
        plan(pending, second + REOPEN_AFTER_VAR_CHECK, "reopen", side)
        return REOPEN_AFTER_VAR_CHECK

    plan(pending, second + REOPEN_AFTER_GOAL, "reopen", side)
    # Example: a goal without VAR stops play for 60 seconds
    return REOPEN_AFTER_GOAL


def start_random_event(
    context: SimulationContext, fixture: FixtureState, pending: dict, second: int, event_name: str, side: str
) -> int:
    """Send the first message of an event and plan the ones that follow. Returns how many seconds play stops."""
    if event_name == "corner":
        incident = new_incident(fixture, "corner", side)
        add_position(context, fixture, incident)
        send_incident(context, fixture, incident)
        # Example: a corner does not stop play, so this returns 0
        return 0

    if event_name == "yellow_card":
        player = choose_card_player(context.rng, fixture, side)
        if player is None:
            return 0  # everybody on the pitch is already booked

        fixture.booked[side].append(player["player_id"])
        incident = new_incident(fixture, "yellow_card", side)
        fixture.hidden_details[incident["incident_id"]] = {"player": player}
        send_incident(context, fixture, incident)

        if context.rng.random() < context.settings.card_delete_rate:
            plan(pending, second + random_delay(context, CARD_DELETE_DELAY), "delete_card", incident["incident_id"])
        else:
            plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])
        return 0

    if event_name == "possible_goal":
        stop_seconds = random_delay(context, REOPEN_AFTER_ALARM)
        send_bet_stop(context, fixture, "possible_goal")
        send_dangerous_attack(context, fixture, side)
        plan(pending, second + stop_seconds, "reopen", side)
        return stop_seconds

    if event_name == "red_card":
        return start_red_card(context, fixture, pending, second, side)

    if event_name == "penalty":
        return start_penalty(context, fixture, pending, second, side)

    return start_goal(context, fixture, pending, second, side)


def goal_details(context: SimulationContext, fixture: FixtureState, side: str) -> dict:
    """Who scored, how, and who assisted: chosen now, sent later as a correction."""
    rng = context.rng

    if rng.random() < OWN_GOAL_CHANCE:
        # Example: {"player": <an away defender>, "goal_type": "own_goal"} for a goal that counts for home
        return {"player": choose_own_goal_player(rng, fixture, side), "goal_type": "own_goal"}

    scorer = choose_scorer(rng, fixture, side)
    roll = rng.random()

    if roll < HEADER_CHANCE:
        goal_type = "header"
    elif roll < HEADER_CHANCE + FREE_KICK_CHANCE:
        goal_type = "free_kick"
    else:
        goal_type = "shot"

    details = {"player": scorer, "goal_type": goal_type}

    if goal_type != "free_kick" and rng.random() < ASSIST_CHANCE:
        assist = choose_assist(rng, fixture, side, scorer)
        if assist is not None:
            details["assist"] = assist

    return details


def add_player(context: SimulationContext, fixture: FixtureState, incident_id: str) -> None:
    """Correct an incident with its player (and for a goal its type and assist), a little after it happened."""
    incident = find_incident(fixture, incident_id)

    if incident is None or incident_id not in fixture.hidden_details:
        return  # the incident was deleted in the meantime

    details = fixture.hidden_details[incident_id]
    incident["player"] = player_ref(details["player"])

    if "goal_type" in details:
        incident["goal_type"] = details["goal_type"]
    if "assist" in details:
        incident["assist"] = player_ref(details["assist"])

    send_correction(context, fixture, correction_body(fixture, corrected=incident))


def score_goal(context: SimulationContext, fixture: FixtureState, side: str) -> dict:
    """Add a goal to the score and create its incident (send it with send_incident)."""
    add_goal(fixture, side, 1)
    incident = new_incident(fixture, "goal", side)
    add_position(context, fixture, incident)

    # Example: {"incident_id": "fixture-0001-inc-0007", "incident_type": "goal", "side": "home", ...}
    return incident


def delete_incident(context: SimulationContext, fixture: FixtureState, incident: dict, tags: tuple[str, ...] = ()):
    """Take an incident back: off the statistics (and the score), out of the live list, then a correction."""
    if incident["incident_type"] == "goal":
        add_goal(fixture, incident["side"], -1)

    count_incident(fixture, incident, -1)
    remove_incident(fixture, incident)
    send_correction(context, fixture, correction_body(fixture, deleted=incident), tags)


def start_var_review(context: SimulationContext, fixture: FixtureState, detail: str) -> None:
    """The video referee looks at the latest incident of a type, e.g. detail "goal-home"."""
    reviewed_type, side = detail.split("-")
    reviewed = last_incident_of(fixture, reviewed_type, side)

    if reviewed is None:
        return

    fixture.var_target_id = reviewed["incident_id"]
    send_bet_stop(context, fixture, "var_review")
    incident = new_incident(fixture, "var_review", side)
    incident["var_subject"] = VAR_SUBJECT_OF[reviewed_type]
    incident["reviewed_incident_id"] = reviewed["incident_id"]
    send_incident(context, fixture, incident)


def send_var_decision(context: SimulationContext, fixture: FixtureState, outcome: str) -> dict | None:
    """The video referee's decision on the incident under review. Returns the reviewed incident."""
    reviewed = find_incident(fixture, fixture.var_target_id)

    if reviewed is None:
        # Example: nothing under review returns None
        return None

    incident = new_incident(fixture, "var_decision", reviewed["side"])
    incident["var_subject"] = VAR_SUBJECT_OF[reviewed["incident_type"]]
    incident["var_outcome"] = outcome
    incident["reviewed_incident_id"] = reviewed["incident_id"]
    send_incident(context, fixture, incident)
    return reviewed


def carry_out_var_and_penalty(
    context: SimulationContext, fixture: FixtureState, pending: dict, second: int, action: str, detail: str
) -> None:
    """The actions of VAR reviews, red cards and penalties (see carry_out)."""
    if action == "var_review":
        start_var_review(context, fixture, detail)

    elif action == "var_confirmed":
        send_var_decision(context, fixture, "confirmed")

    elif action == "cancel_goal":
        goal = send_var_decision(context, fixture, "overturned")
        if goal is not None:
            delete_incident(context, fixture, goal, ("goal_cancelled",))
            roll_back_settlements(context, fixture, ("goal_cancelled",))

    elif action == "overturn_red_card":
        red_card = send_var_decision(context, fixture, "overturned")
        if red_card is not None:
            bring_back(fixture, red_card["side"], fixture.hidden_details[red_card["incident_id"]]["player"])
            delete_incident(context, fixture, red_card)

    elif action == "overturn_penalty":
        penalty = send_var_decision(context, fixture, "overturned")
        if penalty is not None:
            delete_incident(context, fixture, penalty)

    elif action == "red_card" or action == "yellow_red_card":
        booked = booked_players_on_pitch(fixture, detail)
        if action == "yellow_red_card" and booked:
            player = context.rng.choice(booked)
        else:
            action = "red_card"
            player = choose_weighted(context.rng, fixture.on_pitch[detail], CARD_WEIGHTS)

        send_off(fixture, detail, player)
        incident = new_incident(fixture, action, detail)
        fixture.hidden_details[incident["incident_id"]] = {"player": player}

        if action == "yellow_red_card":
            incident["player"] = player_ref(player)  # the referee shows the second yellow to a known player
        else:
            plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])
        send_incident(context, fixture, incident)

    elif action == "penalty_goal":
        incident = score_goal(context, fixture, detail)
        incident["player"] = player_ref(choose_scorer(context.rng, fixture, detail))
        incident["goal_type"] = "penalty"
        if "position" in incident:
            incident["position"] = pitch_position(context.rng, "penalty_awarded", detail)  # from the spot
        send_incident(context, fixture, incident)
        plan(pending, second + EARLY_SETTLEMENT_DELAY, "settle_decided", detail)

    elif action == "penalty_missed":
        incident = new_incident(fixture, "penalty_missed", detail)
        incident["player"] = player_ref(choose_scorer(context.rng, fixture, detail))
        send_incident(context, fixture, incident)


def carry_out(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, action: str, detail: str):
    """Carry out one planned action. Returns True when the markets were reopened."""
    if action == "goal" or action == "goal_to_cancel" or action == "late_goal":
        incident = score_goal(context, fixture, detail)
        fixture.hidden_details[incident["incident_id"]] = goal_details(context, fixture, detail)
        tags = ()

        if action == "late_goal":
            incident["match_clock"] = match_clock_text(fixture.late_goal["clock_seconds"])  # when it happened
            tags = ("late_goal",)

        send_incident(context, fixture, incident, tags)
        plan(pending, second + EARLY_SETTLEMENT_DELAY, "settle_decided", detail)
        if action != "goal_to_cancel":
            plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])

    elif action == "settle_decided":
        settle_decided_markets(context, fixture)

    elif action == "late_goal_stop":
        record = send_bet_stop(context, fixture, "goal")
        add_tags(record, ("late_goal",))
        fixture.late_goal["stopped_at"] = fixture.current_time
        send_dangerous_attack(context, fixture, detail)

    elif action == "cancel_late_bets":
        cancel_late_bets(context, fixture)

    elif action == "correct_prices":
        correct_prices(context, fixture, pending, second)

    elif action == "widen_cancel":
        widen_cancel(context, fixture)

    elif action == "add_player":
        add_player(context, fixture, detail)

    elif action == "delete_card":
        incident = find_incident(fixture, detail)
        fixture.booked[incident["side"]].remove(fixture.hidden_details[detail]["player"]["player_id"])
        delete_incident(context, fixture, incident, ("card_deleted",))

    elif action == "substitution":
        players = substitute(context.rng, fixture, detail)
        if players is not None:
            incident = new_incident(fixture, "substitution", detail)
            incident["player_out"] = player_ref(players[0])
            incident["player_in"] = player_ref(players[1])
            send_incident(context, fixture, incident)

    elif action == "reopen":
        return reopen_markets(context, fixture)

    else:
        carry_out_var_and_penalty(context, fixture, pending, second, action, detail)

    return False


def roll_random_event(context: SimulationContext, fixture: FixtureState, pending: dict, second: int) -> int:
    """Maybe start one random event in this second. Returns how many seconds play stops (0 = none)."""
    roll = context.rng.random()
    running_total = 0.0

    for event_name, side, chance in event_chances(fixture):
        running_total = running_total + chance
        if roll < running_total:
            # Example: a goal returns 60 (no new events until the markets reopen)
            return start_random_event(context, fixture, pending, second, event_name, side)

    return 0


def roll_deep_events(context: SimulationContext, fixture: FixtureState) -> None:
    """Deep coverage: the high-frequency events of open play (attacks, shots, set pieces, ...)."""
    for side in ("home", "away"):
        for event_name, rate_per_90 in DEEP_EVENT_RATES:
            if context.rng.random() < rate_per_90 / SECONDS_PER_90_MINUTES:
                incident = new_incident(fixture, event_name, side)
                add_position(context, fixture, incident)
                send_incident(context, fixture, incident)


def move_possession(context: SimulationContext, fixture: FixtureState) -> None:
    """Deep coverage: possession moves a little around the home team's usual share, then it is sent."""
    home_share = starting_possession(fixture) + context.rng.randint(-POSSESSION_SWING, POSSESSION_SWING)
    fixture.possession = {"home": home_share, "away": 100 - home_share}
    queue_delta(context, fixture, None, ("possession",))


def next_odds_delay(context: SimulationContext) -> int:
    # Example: next_odds_delay(context) returns 9
    return context.rng.randint(ODDS_INTERVAL_SECONDS[0], ODDS_INTERVAL_SECONDS[1])


def cancel_late_bets(context: SimulationContext, fixture: FixtureState) -> None:
    """Bets taken between a goal and its late bet stop are cancelled on every market still offered."""
    late_goal = fixture.late_goal
    markets = offered_markets(fixture)

    if late_goal is None or "stopped_at" not in late_goal or len(markets) == 0:
        return

    start = late_goal["happened_at"]
    end = late_goal["stopped_at"]
    body = bet_cancel_body(fixture, markets, "goal_entered_late", start, end)
    add_tags(send(context, fixture, "liveodds", "bet_cancel", body), ("late_goal",))
    fixture.late_goal = None


def start_wrong_prices(context: SimulationContext, fixture: FixtureState, pending: dict, second: int) -> None:
    """Incorrect odds: one market is priced wrongly (home and away swapped) for 30-90 seconds."""
    if WRONG_MARKET_KEY not in market_keys_of(offered_markets(fixture)):
        return

    fixture.wrong_market_key = WRONG_MARKET_KEY
    fixture.wrong_since = fixture.current_time
    send_odds(context, fixture, tags=("incorrect_odds",))
    plan(pending, second + fixture.incorrect_odds_seconds, "correct_prices", "")


def correct_prices(context: SimulationContext, fixture: FixtureState, pending: dict, second: int) -> None:
    """The mistake is found: correct prices, and the bets taken at the wrong prices are cancelled.
    Sometimes the cancel is widened later to every bet on the market."""
    fixture.wrong_market_key = None
    send_odds(context, fixture, tags=("incorrect_odds",))

    market = find_market(fixture, WRONG_MARKET_KEY)
    start = fixture.wrong_since
    end = fixture.current_time
    fixture.cancel_window = (start, end)
    body = bet_cancel_body(fixture, [market], "incorrect_odds", start, end)
    add_tags(send(context, fixture, "liveodds", "bet_cancel", body), ("incorrect_odds",))

    if context.rng.random() < CANCEL_WIDEN_CHANCE:
        plan(pending, second + random_delay(context, CANCEL_WIDEN_DELAY), "widen_cancel", "")


def widen_cancel(context: SimulationContext, fixture: FixtureState) -> None:
    """The cancel is widened: the time-window cancel is rolled back and every bet on the market is
    cancelled. The market is not offered again."""
    market = find_market(fixture, WRONG_MARKET_KEY)
    start = fixture.cancel_window[0]
    end = fixture.cancel_window[1]
    tags = ("cancel_widened",)

    rollback = bet_cancel_rollback_body(fixture, [market], start, end)
    add_tags(send(context, fixture, "liveodds", "bet_cancel_rollback", rollback), tags)
    whole_match_cancel = bet_cancel_body(fixture, [market], "incorrect_odds", None, None)
    add_tags(send(context, fixture, "liveodds", "bet_cancel", whole_match_cancel), tags)
    fixture.cancelled_market_keys.add(WRONG_MARKET_KEY)
    send_odds(context, fixture, tags=tags)


def market_keys_of(markets: list[Market]) -> list[str]:
    keys = []

    for market in markets:
        keys.append(market_key(market))

    # Example: market_keys_of([Market("1x2", None, "regular_time")]) returns ["1x2"]
    return keys


def follow_producer(context: SimulationContext, fixture: FixtureState) -> None:
    """Track the live producer's outage for this fixture; when it is back, send the recovery odds (the
    full set). Markets may reopen once the snapshot_complete has arrived."""
    if live_producer_is_down(context, fixture.current_time):
        fixture.producer_down = True
    elif fixture.producer_down:
        fixture.producer_down = False
        send_odds(context, fixture, full=True, tags=("producer_down",))


def overlaps_producer_outage(context: SimulationContext, start: datetime, seconds: int) -> bool:
    """True if a stretch of time from `start` touches the live producer's outage."""
    if context.producer_down_from is None:
        return False

    end = start + timedelta(seconds=seconds)
    recovered_at = context.producer_back_at + timedelta(seconds=SNAPSHOT_COMPLETE_DELAY)

    # Example: an interruption from 20:00 to 24:00 with the outage at 22:00 returns True
    return start <= recovered_at and end >= context.producer_down_from


def disconnect_scout(context: SimulationContext, fixture: FixtureState) -> None:
    """The scout loses the connection: bets stop at once, and the header says the scout is offline.
    From now on, updates are held back."""
    flush_delta(context, fixture)
    fixture.scout_connected = False
    send_bet_stop(context, fixture, "feed_health")
    send_update(context, fixture, "delta", {}, ("scout_disconnected",))


def reconnect_scout(context: SimulationContext, fixture: FixtureState) -> bool:
    """The scout is back: the held updates go out now (with their original match clock and entry time),
    then a full update, then the markets reopen. Returns True when the markets were reopened."""
    flush_delta(context, fixture)  # what was collected this second while still offline is held or dropped
    fixture.scout_connected = True
    send_update(context, fixture, "delta", {})

    for feed_type, body, tags in fixture.held_updates:
        all_tags = list(tags)
        all_tags.append("sent_after_reconnect")
        send_update(context, fixture, feed_type, body, all_tags)

    fixture.held_updates = []
    send_full(context, fixture, "recovery")

    # Example: returns True, unless a feed-health problem is still going on
    return reopen_markets(context, fixture)


def interrupt_play(context: SimulationContext, fixture: FixtureState, period: int) -> bool:
    """Play stops for a few minutes (the match clock stops too), then goes on. Returns True if reopened."""
    send_bet_stop(context, fixture, "match_interrupted")
    fixture.stage = "interrupted"
    send_header_update(context, fixture)

    fixture.current_time = fixture.current_time + timedelta(seconds=fixture.interruption_seconds)
    fixture.stage = PERIODS[period][0]
    send_header_update(context, fixture)

    # Example: after a 4-minute water break the markets reopen, so this returns True
    return reopen_markets(context, fixture)


def can_interrupt(
    context: SimulationContext, fixture: FixtureState, second: int, play_stopped_until: int, last_event_second: int
) -> bool:
    """An interruption waits until nothing else is going on: open markets, a connected scout, open play,
    and no outage of the live producer during the interruption."""
    if not fixture.markets_open or not fixture.scout_connected:
        return False

    if overlaps_producer_outage(context, fixture.current_time, fixture.interruption_seconds):
        return False

    # Example: in the middle of a goal's 60-second pause returns False
    return second >= play_stopped_until and second <= last_event_second


def play_period(context: SimulationContext, fixture: FixtureState, period: int) -> bool:
    """Play one period second by second. Returns True if the match was abandoned in it."""
    start_minute = PERIODS[period][1]
    length = PERIODS[period][2]
    total_seconds = period_seconds(fixture, period)
    last_event_second = total_seconds - CALM_END_SECONDS
    announced = fixture.stoppage_minutes[period - 1]
    is_deep = fixture.coverage_level == "deep"

    reconnect_second = None
    if period == fixture.disconnect_period:
        reconnect_second = fixture.disconnect_second + fixture.disconnect_seconds

    interruption_pending = period == fixture.interruption_period
    period_start = fixture.current_time
    paused_seconds = 0  # real time that passed while play was interrupted
    pending = {}
    play_stopped_until = 0
    next_odds_second = next_odds_delay(context)

    for planned_period, planned_second, side in fixture.substitution_plan:
        if planned_period == period:
            plan(pending, planned_second, "substitution", side)

    for second in range(1, total_seconds):
        fixture.current_time = period_start + timedelta(seconds=second + paused_seconds)
        fixture.seconds_left_in_period = total_seconds - second
        fixture.clock_seconds = start_minute * 60 + second
        reopened = False
        follow_producer(context, fixture)
        send_late_reason(context, fixture)

        if second % 60 == 0:
            update_clock(fixture, start_minute, length, second)
            queue_delta(context, fixture)  # the clock tick: the header carries the new minute

        if second == length * 60 and announced > 0:
            fixture.added_minutes = announced
            queue_delta(context, fixture)  # the header now carries the added minutes

        if is_deep and second % 60 == POSSESSION_SECOND:
            move_possession(context, fixture)

        if period == fixture.disconnect_period and second == fixture.disconnect_second:
            disconnect_scout(context, fixture)

        if second == reconnect_second:
            reopened = reconnect_scout(context, fixture)

        if period == fixture.incorrect_odds_period and second == fixture.incorrect_odds_second:
            start_wrong_prices(context, fixture, pending, second)

        planned_actions = pending.pop(second, [])

        for action, detail in planned_actions:
            if carry_out(context, fixture, pending, second, action, detail):
                reopened = True

        if period == 2 and second == fixture.abandon_second:
            abandon_match(context, fixture)
            # Example: an abandoned match returns True, and the caller stops simulating it
            return True

        is_recovery_moment = period == fixture.recovery_period and second == fixture.recovery_second
        if is_recovery_moment and fixture.scout_connected:
            send_full(context, fixture, "recovery", ("recovery_update",))

        if interruption_pending and second >= fixture.interruption_second:
            if can_interrupt(context, fixture, second, play_stopped_until, last_event_second):
                interruption_pending = False
                if interrupt_play(context, fixture, period):
                    reopened = True
                paused_seconds = paused_seconds + fixture.interruption_seconds

        if second >= play_stopped_until and second <= last_event_second:
            stop_seconds = roll_random_event(context, fixture, pending, second)
            if stop_seconds > 0:
                play_stopped_until = second + stop_seconds

        if is_deep and second >= play_stopped_until and fixture.scout_connected:
            roll_deep_events(context, fixture)

        flush_delta(context, fixture)  # everything of this second goes out as one delta

        if reopened:
            next_odds_second = second + next_odds_delay(context)

        if fixture.markets_open and second >= next_odds_second:
            send_odds(context, fixture)
            next_odds_second = second + next_odds_delay(context)

    # The final whistle of the period.
    fixture.current_time = period_start + timedelta(seconds=total_seconds + paused_seconds)
    fixture.seconds_left_in_period = 0
    fixture.clock_seconds = start_minute * 60 + total_seconds
    update_clock(fixture, start_minute, length, total_seconds)
    return False


# --- Special endings ---------------------------------------------------------------------------------


def stop_feed(context: SimulationContext, fixture: FixtureState, stop_reason: str) -> None:
    """The last message of a match: the feed stops covering it."""
    send(context, fixture, "livegame", "match_stop", match_stop_body(stop_reason))


def abandon_match(context: SimulationContext, fixture: FixtureState) -> None:
    """The match is interrupted by the weather, then abandoned: every open market is void."""
    send_bet_stop(context, fixture, "match_interrupted")
    fixture.stage = "interrupted"
    fixture.interruption_reason = "weather"
    send_header_update(context, fixture)

    move_clock(fixture, ABANDON_WAIT_MINUTES)
    fixture.stage = "abandoned"
    send_full(context, fixture, "stage_change", ("abandoned",))
    send_bet_stop(context, fixture, "match_interrupted", "deactivated")
    send_odds(context, fixture, closing_scopes=ALL_SCOPES)
    send_settlement(context, fixture, "abandoned", ALL_SCOPES)
    confirm_results(context, fixture)
    stop_feed(context, fixture, "abandoned")


def shootout_winner(penalty_score: dict, kicks: dict) -> str | None:
    """The winner of a penalty shootout, or None while it is still open.

    Each team takes 5 kicks; a team has won when the other can no longer catch up. After 5 kicks each,
    it is sudden death: one more kick each, until one team scores and the other misses.
    """
    home_kicks_left = max(PENALTY_ROUNDS - kicks["home"], kicks["away"] - kicks["home"], 0)
    away_kicks_left = max(PENALTY_ROUNDS - kicks["away"], kicks["home"] - kicks["away"], 0)

    if penalty_score["home"] > penalty_score["away"] + away_kicks_left:
        # Example: 4-2 after 4 kicks each returns "home" (away can score 1 more at most)
        return "home"
    if penalty_score["away"] > penalty_score["home"] + home_kicks_left:
        return "away"
    return None


def play_penalties(context: SimulationContext, fixture: FixtureState) -> str:
    """Play a penalty shootout, one kick per minute; every kick is an incident. Returns the winning side."""
    fixture.stage = "penalties"
    fixture.penalties_started = True
    send_full(context, fixture, "stage_change")

    kicks = {"home": 0, "away": 0}

    for round_number in range(1, MAX_PENALTY_ROUNDS + 1):
        for side in ("home", "away"):
            fixture.current_time = fixture.current_time + timedelta(seconds=SECONDS_BETWEEN_PENALTIES)
            kicks[side] = kicks[side] + 1
            scored = context.rng.random() < PENALTY_SCORED_CHANCE

            if round_number == MAX_PENALTY_ROUNDS:
                # Safety stop: in the very last round, home scores and away misses.
                scored = side == "home"

            if scored:
                fixture.penalty_score[side] = fixture.penalty_score[side] + 1
                incident = new_incident(fixture, "shootout_scored", side)
            else:
                incident = new_incident(fixture, "shootout_missed", side)

            incident["player"] = player_ref(shootout_taker(fixture, side, kicks[side]))
            send_incident(context, fixture, incident)
            flush_delta(context, fixture)

            winner = shootout_winner(fixture.penalty_score, kicks)
            if winner is not None:
                # Example: "home" when the home team won the shootout 4-3
                return winner

    return "home"


def leading_side(fixture: FixtureState) -> str | None:
    score = total_score(fixture)

    if score["home"] > score["away"]:
        # Example: at 2-1 returns "home"; at 1-1 returns None
        return "home"
    if score["away"] > score["home"]:
        return "away"
    return None


def finish_match(context: SimulationContext, fixture: FixtureState, stage: str, settlement_scope: str, scopes) -> None:
    """The final full update, the last prices with the markets deactivated, their live settlement, the
    confirmed settlements minutes later, and the feed stops."""
    fixture.stage = stage
    fixture.added_minutes = None
    send_full(context, fixture, "stage_change")
    send_odds(context, fixture, closing_scopes=scopes)
    send_settlement(context, fixture, settlement_scope, scopes)
    confirm_results(context, fixture)
    stop_feed(context, fixture, "ended")


def start_break(context: SimulationContext, fixture: FixtureState, stage: str) -> None:
    """A break between periods: the added time of the last period no longer applies."""
    fixture.stage = stage
    fixture.added_minutes = None
    send_full(context, fixture, "stage_change")


def play_extra_time_and_penalties(context: SimulationContext, fixture: FixtureState) -> None:
    """A knockout match that is level after 90 minutes: extra time, then penalties if still level."""
    start_break(context, fixture, "awaiting_extra_time")
    send_odds(context, fixture, closing_scopes=("regular_time",))
    send_settlement(context, fixture, "full_time", ("regular_time",))
    move_clock(fixture, EXTRA_TIME_BREAK_MINUTES)

    start_period(context, fixture, 3)
    play_period(context, fixture, 3)
    start_break(context, fixture, "extra_time_half_time")
    move_clock(fixture, EXTRA_TIME_HALF_TIME_MINUTES)

    start_period(context, fixture, 4)
    play_period(context, fixture, 4)

    winner = leading_side(fixture)
    if winner is not None:
        fixture.qualified_side = winner
        finish_match(context, fixture, "ended_after_extra_time", "after_extra_time", ("whole_match",))
        return

    start_break(context, fixture, "awaiting_penalties")
    send_bet_stop(context, fixture, "penalty_shootout")
    move_clock(fixture, PENALTIES_BREAK_MINUTES)

    fixture.qualified_side = play_penalties(context, fixture)
    finish_match(context, fixture, "ended_after_penalties", "after_penalties", ("whole_match",))


# --- A whole match -----------------------------------------------------------------------------------


def drift_prices(context: SimulationContext, fixture: FixtureState) -> None:
    """Pre-match prices move a little as money comes in: the drift takes a small random step."""
    drift = fixture.price_drift + context.rng.uniform(-PRE_MATCH_DRIFT_STEP, PRE_MATCH_DRIFT_STEP)
    fixture.price_drift = max(-MAX_PRE_MATCH_DRIFT, min(MAX_PRE_MATCH_DRIFT, drift))


def send_pre_match_odds(
    context: SimulationContext, fixture: FixtureState, start: datetime, end: datetime, first_is_full: bool
) -> None:
    """Pre-match prices from the prematch producer every 2 minutes, from `start` until just before `end`.
    Only the markets whose price moved are sent; the very first odds_change has them all."""
    offset_seconds = 0

    while start + timedelta(seconds=offset_seconds) < end:
        fixture.current_time = start + timedelta(seconds=offset_seconds)
        is_first = first_is_full and offset_seconds == 0

        if not is_first:
            drift_prices(context, fixture)

        send_odds(context, fixture, full=is_first)
        offset_seconds = offset_seconds + PRE_MATCH_ODDS_EVERY_SECONDS


def send_fixture_change(context: SimulationContext, fixture: FixtureState, change_type: str, start_time) -> None:
    body = fixture_change_body(change_type, start_time)
    send(context, fixture, "liveodds", "fixture_change", body, producer="prematch")


def simulate_fixture(context: SimulationContext, fixture: FixtureState) -> list[OutgoingRecord]:
    """Play one match from the pre-match full update to the match_stop. Returns its records in order."""
    pre_match_start = fixture.scheduled_start - timedelta(minutes=PRE_MATCH_MINUTES)
    fixture.current_time = pre_match_start
    send_full(context, fixture, "pre_match")
    send(context, fixture, "livegame", "lineup", lineup_body(fixture))
    send_fixture_change(context, fixture, "new", fixture.scheduled_start)
    send_pre_match_odds(context, fixture, pre_match_start, fixture.scheduled_start, True)

    if fixture.kick_off_delay_seconds > 0:
        # Kick-off is late: the stage and the fixture's start time say so, and pre-match prices go on.
        fixture.current_time = fixture.scheduled_start
        fixture.stage = "delayed"
        send_full(context, fixture, "stage_change")
        actual_kick_off = fixture.scheduled_start + timedelta(seconds=fixture.kick_off_delay_seconds)
        send_fixture_change(context, fixture, "start_time", actual_kick_off)
        send_pre_match_odds(context, fixture, fixture.scheduled_start + timedelta(seconds=1), actual_kick_off, False)
        fixture.current_time = actual_kick_off
    else:
        fixture.current_time = fixture.scheduled_start

    start_period(context, fixture, 1)
    play_period(context, fixture, 1)

    start_break(context, fixture, "half_time")
    send_odds(context, fixture, closing_scopes=("first_half",))
    send_settlement(context, fixture, "half_time", ("first_half",))
    move_clock(fixture, HALF_TIME_BREAK_MINUTES - 1)
    send_odds(context, fixture)
    move_clock(fixture, 1)

    start_period(context, fixture, 2)
    abandoned = play_period(context, fixture, 2)

    if abandoned:
        return fixture.records

    if fixture.knockout and leading_side(fixture) is None:
        play_extra_time_and_penalties(context, fixture)
        return fixture.records

    if fixture.knockout:
        fixture.qualified_side = leading_side(fixture)

    finish_match(context, fixture, "ended", "full_time", ("regular_time", "whole_match"))

    # Example: about 1,000 records, from the pre_match full update to the match_stop
    return fixture.records


def match_list_record(context: SimulationContext, fixtures: list[FixtureState], start_time: datetime) -> OutgoingRecord:
    """The day's matches, sent one second before the first pre-match update. It belongs to no single
    fixture: it has no fixture_id, its Kafka key is "match_list" and its producer_sequence is 1."""
    payload = {
        "event_id": new_event_id(context.rng),
        "event_type": "livegame",
        "message_type": "match_list",
        "schema_version": SCHEMA_VERSION,
        "provider_event_time": time_text(start_time - timedelta(seconds=1)),
        "producer_sequence": 1,
    }
    list_body = match_list_body(fixtures)

    for field_name in list_body:
        payload[field_name] = list_body[field_name]

    # Example: a record with key "match_list" and payload {"message_type": "match_list", "fixtures": [...]}
    return OutgoingRecord(topic=context.livegame_topic, key=MATCH_LIST_KEY, payload=payload)


def draw_producer_outage(context: SimulationContext, start_time: datetime) -> None:
    """Maybe the live producer goes down once, 20-35 minutes after the scheduled kick-off, for 40-90 s.
    Every match is then in its first half (a late kick-off is at most 15 minutes late)."""
    if context.rng.random() >= context.settings.producer_down_rate:
        return

    kick_off = start_time + timedelta(minutes=PRE_MATCH_MINUTES)
    minutes_after = context.rng.randint(PRODUCER_DOWN_START_MINUTES[0], PRODUCER_DOWN_START_MINUTES[1])
    seconds_down = random_delay(context, PRODUCER_DOWN_SECONDS)
    context.producer_down_from = kick_off + timedelta(minutes=minutes_after)
    context.producer_back_at = context.producer_down_from + timedelta(seconds=seconds_down)


def producer_record(
    context: SimulationContext, producer: str, message_type: str, body: dict, moment: datetime, sequence: int
) -> OutgoingRecord:
    """A message about a producer, not a fixture: no fixture_id, Kafka key "producer-<name>"."""
    payload = {
        "event_id": new_event_id(context.rng),
        "event_type": "liveodds",
        "message_type": message_type,
        "schema_version": SCHEMA_VERSION,
        "provider_event_time": time_text(moment),
        "producer_sequence": sequence,
        "producer": producer,
    }

    for field_name in body:
        payload[field_name] = body[field_name]

    # Example: an alive record with key "producer-live" and payload {"message_type": "alive", "subscribed": True}
    return OutgoingRecord(topic=context.liveodds_topic, key=PRODUCER_KEY_PREFIX + producer, payload=payload)


def producer_messages(
    context: SimulationContext, producer: str, start_time: datetime, end_time: datetime
) -> list[tuple[datetime, str, dict]]:
    """What one producer sends about itself, in time order: alive every 10 seconds. During the live
    producer's outage nothing; when it is back an alive with subscribed false, and once its recovery odds
    are out a snapshot_complete."""
    messages = []
    moment = start_time - timedelta(seconds=ALIVE_EVERY_SECONDS)
    is_down_producer = producer == "live" and context.producer_down_from is not None

    while moment <= end_time:
        in_outage = is_down_producer and context.producer_down_from <= moment <= context.producer_back_at
        if not in_outage:
            messages.append((moment, "alive", {"subscribed": True}))
        moment = moment + timedelta(seconds=ALIVE_EVERY_SECONDS)

    if is_down_producer:
        complete_at = context.producer_back_at + timedelta(seconds=SNAPSHOT_COMPLETE_DELAY)
        messages.append((context.producer_back_at, "alive", {"subscribed": False}))
        messages.append((complete_at, "snapshot_complete", {"recovery_id": RECOVERY_ID}))
        messages.sort(key=message_moment)

    # Example: [(15:00:00, "alive", {"subscribed": True}), (15:00:10, "alive", {"subscribed": True}), ...]
    return messages


def message_moment(message: tuple[datetime, str, dict]) -> datetime:
    return message[0]


def producer_records(context: SimulationContext, start_time: datetime, end_time: datetime) -> list[OutgoingRecord]:
    """The alive and snapshot_complete records of both producers, numbered per producer."""
    records = []

    for producer in PRODUCER_NAMES:
        sequence = 0

        for moment, message_type, body in producer_messages(context, producer, start_time, end_time):
            sequence = sequence + 1
            record = producer_record(context, producer, message_type, body, moment, sequence)
            is_outage_message = message_type == "snapshot_complete" or body.get("subscribed") is False
            if is_outage_message:
                record.faults.append("producer_down")
            records.append(record)

    # Example: a 2-hour run gives about 1,500 records (720 per producer, every 10 seconds)
    return records


def record_sort_key(record: OutgoingRecord) -> tuple[str, str, int]:
    """Sort by event time; messages of the same millisecond by Kafka key, then by sequence."""
    payload = record.payload
    # Example: ("2026-01-01T15:10:03.000Z", "fixture-0001", 17)
    return (payload["provider_event_time"], record.key, payload["producer_sequence"])


def simulate_matches(
    fixture_count: int,
    start_time: datetime,
    rng: Random,
    livegame_topic: str,
    liveodds_topic: str,
    fixture_prefix: str = "fixture",
    settings: SimulationSettings | None = None,
) -> list[OutgoingRecord]:
    """Simulate all matches and return every message in the order a live feed would send it.

    start_time is the time of the first pre-match update; kick-off is 10 minutes later. The match_list
    comes one second before. Every other message has the fixture_id as Kafka key, so all messages of one
    match go to the same partition in order.
    """
    if settings is None:
        settings = SimulationSettings()

    context = SimulationContext(
        rng=rng, settings=settings, livegame_topic=livegame_topic, liveodds_topic=liveodds_topic
    )
    fixtures = create_fixtures(fixture_count, start_time, rng, settings, fixture_prefix)
    draw_producer_outage(context, start_time)
    all_records = [match_list_record(context, fixtures, start_time)]
    end_time = start_time

    for fixture in fixtures:
        fixture_records = simulate_fixture(context, fixture)
        for record in fixture_records:
            all_records.append(record)
        if fixture.last_event_time > end_time:
            end_time = fixture.last_event_time

    for record in producer_records(context, start_time, end_time):
        all_records.append(record)

    all_records.sort(key=record_sort_key)

    # Example: 4 fixtures give about 4,500 records, interleaved by event time
    return all_records
