"""Match simulator: plays football matches second by second and turns them into contract 2.0 messages.

A match, as the feed sends it
-----------------------------
    kick-off - 10 min   match_snapshot (pre_match) + lineup (both squads) + odds_change every 2 minutes
    kick-off            match_snapshot (first_half), now with attendance and the kick-off team
    every second        random events, at realistic rates per 90 minutes. Each one is an incident with its
                        own ID, match clock (54:12) and entry time, sent with the totals it changed:
                          goal         bet_stop(goal) -> score change 3 s later -> odds reopen 60 s later
                                       -> incident_update with scorer, goal type and assist 30-90 s later
                                       (sometimes VAR reviews it: var_review, then var_decision; an
                                       overturned goal is deleted)
                          penalty      bet_stop(penalty) + penalty_awarded -> sometimes a VAR review ->
                                       the kick a minute later: a penalty goal or penalty_missed
                          red card     bet_stop(red_card) -> red_cards change (a second yellow is a
                                       yellow_red_card) -> odds reopen 45 s later; VAR sometimes reviews
                                       a straight red and overturns it
                          yellow card  yellow_cards change -> incident_update with the player
                                       (sometimes entered by mistake and deleted a minute later)
                          corner       corners change
                          danger       bet_stop(possible_goal) -> odds reopen 20-40 s later, no goal
    every minute        match_clock change (45:00 is minute 45; 46:00 is 45+1)
                        deep-coverage matches: team_stats change (shots, dangerous attacks, possession)
    at 45:00 / 90:00    added_time change: the added minutes announced for the period
    55-85 minutes       substitutions, 3 to 5 per team, in 2 or 3 windows (sometimes one at half time)
    once, sometimes     interruption: bet_stop(match_interrupted) -> stage interrupted with a reason
                        (water break, injury, ...) -> 2-6 minutes later back to play, odds reopen
    every 5-15 s        odds_change while the markets are open
    45 + added time     match_snapshot (half_time) -> odds_change (half-time markets closed)
                        -> bet_settlement(half_time); 15-minute break
    90 + added time     league match, or a knockout match with a winner:
                          match_snapshot (ended) -> odds_change (all closed) -> bet_settlement(full_time)
                        knockout match that is level:
                          match_snapshot (awaiting_extra_time) -> bet_settlement(full_time) for the
                          90-minute markets -> 2 x 15 minutes of extra time, only to_qualify is offered
                          -> still level: penalty shootout (every kick, scored or missed, with its
                          taker) -> bet_settlement(after_penalties)

Every snapshot carries the full match state, including every incident so far that was not deleted, so a
consumer can always repair its state from the latest snapshot.

Scenarios (valid data that the pipeline must handle; listed in the record's synthetic-fault header):
    goal_cancelled        VAR deletes a goal: incident_deleted with the corrected score
    card_deleted          a yellow card entered by mistake is deleted
    recovery_snapshot     the feed re-sends a full snapshot in the middle of a half
    feed_health           bets stop for a feed problem, not for the match; a recovery snapshot follows
    scout_disconnected    the scout goes offline for 2-5 minutes: bets stop, the changes of that time are
                          held back and sent on reconnect (sent_after_reconnect), with their original
                          match clock and entry time, followed by a full snapshot
    abandoned             the match stops in the second half; every open market is void

Every fixture is simulated on its own; the messages of all fixtures are then sorted by event time, as a
live feed would interleave them. producer_sequence goes up by 1 for every message of a fixture, across
both topics, so the pipeline can always tell which message is newer (DD-15).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from random import Random

from producer.fixture import FixtureState, add_goal, find_incident, last_incident_of, team_goal_rate, total_score
from producer.messages import (
    added_time_body,
    bet_stop_body,
    clock_change_body,
    incident_change_body,
    incident_deleted_body,
    incident_update_body,
    lineup_body,
    new_incident,
    odds_change_body,
    remove_incident,
    scout_connection_body,
    settlement_body,
    snapshot_body,
    stage_change_body,
    team_stats_body,
    time_text,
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
HALF_TIME_BREAK_MINUTES = 15
EXTRA_TIME_BREAK_MINUTES = 5
EXTRA_TIME_HALF_TIME_MINUTES = 1
PENALTIES_BREAK_MINUTES = 2
ABANDON_WAIT_MINUTES = 10
MATCH_MINUTES_ESTIMATE = 130  # pre-match + both halves + break, used to place a run so it ends "now"

ODDS_INTERVAL_SECONDS = (5, 15)  # an odds_change every 5 to 15 seconds while markets are open
CALM_END_SECONDS = 150  # no new events in the last 150 seconds of a period, so every reaction finishes in it
TEAM_STATS_SECOND = 30  # deep coverage: a team_stats change at second 30 of every minute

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

# Deep coverage only: counted, not sent as incidents. Goals also count as shots on target.
SHOTS_ON_TARGET_PER_TEAM = 3.2
SHOTS_OFF_TARGET_PER_TEAM = 5.5
DANGEROUS_ATTACKS_PER_TEAM = 45.0
POSSESSION_SWING = 3  # possession moves up to 3 points around the team's usual share every minute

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
FEED_HEALTH_SECONDS = (30, 60)  # how long a feed-health problem lasts
DISCONNECT_SECONDS = (120, 300)  # how long the scout stays offline
INTERRUPTION_SECONDS = (120, 360)  # how long play stops in an interruption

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

# Match context.
WEATHER_OPTIONS = ("good", "medium", "bad", "indoor")
WEATHER_WEIGHTS = (60, 25, 10, 5)
PITCH_OPTIONS = ("good", "medium", "bad")
PITCH_WEIGHTS = (70, 22, 8)
ATTENDANCE_RANGE = (4000, 60000)
INTERRUPTION_REASONS = ("water_break", "injury", "weather", "crowd_trouble", "technical", "other")
INTERRUPTION_WEIGHTS = (30, 35, 10, 10, 10, 5)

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
    deep_coverage_rate: float = 0.5  # share of fixtures with deep coverage (shots, attacks, possession)
    interruption_rate: float = 0.15  # share of fixtures with a temporary interruption
    goal_cancel_rate: float = 0.05  # share of goals deleted by VAR
    card_delete_rate: float = 0.03  # share of yellow cards entered by mistake and deleted
    recovery_rate: float = 0.0  # share of fixtures that get a recovery snapshot
    feed_health_rate: float = 0.0  # share of fixtures that get a feed-health bet stop
    scout_disconnect_rate: float = 0.0  # share of fixtures whose scout goes offline for a few minutes
    abandon_rate: float = 0.0  # share of fixtures abandoned in the second half


@dataclass
class SimulationContext:
    """What every simulation step needs besides the fixture itself."""

    rng: Random
    settings: SimulationSettings
    livegame_topic: str
    liveodds_topic: str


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


def create_fixtures(
    fixture_count: int,
    start_time: datetime,
    rng: Random,
    settings: SimulationSettings,
    fixture_prefix: str = "fixture",
) -> list[FixtureState]:
    """Create the matches. All of them kick off PRE_MATCH_MINUTES after start_time."""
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

        if rng.random() < settings.deep_coverage_rate:
            fixture.coverage_level = "deep"
        fixture.weather = rng.choices(WEATHER_OPTIONS, weights=WEATHER_WEIGHTS)[0]
        fixture.pitch_condition = rng.choices(PITCH_OPTIONS, weights=PITCH_WEIGHTS)[0]
        fixture.attendance = rng.randint(ATTENDANCE_RANGE[0], ATTENDANCE_RANGE[1])
        fixture.kick_off_side = rng.choice(("home", "away"))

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

        moment = choose_scenario_moment(rng, settings.feed_health_rate, scenario_periods)
        fixture.feed_health_period = moment[0]
        fixture.feed_health_second = moment[1]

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


def send(context: SimulationContext, fixture: FixtureState, event_type: str, message_type: str, body: dict):
    """Add the envelope to a message body and store the message as an outgoing record of the fixture.

    Messages sent at the same moment are spaced 1 millisecond apart, so event time always moves forward.
    """
    event_time = fixture.current_time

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

    for field_name in body:
        payload[field_name] = body[field_name]

    if event_type == "livegame":
        topic = context.livegame_topic
    else:
        topic = context.liveodds_topic

    record = OutgoingRecord(topic=topic, key=fixture.fixture_id, payload=payload)
    fixture.records.append(record)

    # Example: a record for topic "sports.livegame.v1", key "fixture-0001", payload {"event_id": ..., ...}
    return record


def send_snapshot(context: SimulationContext, fixture: FixtureState, snapshot_reason: str) -> OutgoingRecord:
    # Example: send_snapshot(context, fixture, "stage_change") stores and returns a match_snapshot record
    return send(context, fixture, "livegame", "match_snapshot", snapshot_body(fixture, snapshot_reason))


def send_change(context: SimulationContext, fixture: FixtureState, body: dict, tags: tuple[str, ...] = ()) -> None:
    """Send a match change, with optional scenario tags for the synthetic-fault header.

    While the scout is offline, nothing reaches the feed: clock and team-stats changes are dropped (the
    reconnect snapshot has them), every other change is held back and sent on reconnect.
    """
    if not fixture.scout_connected and body["change_type"] != "scout_connection":
        if body["change_type"] not in ("match_clock", "team_stats"):
            fixture.held_changes.append((body, tags))
        return

    record = send(context, fixture, "livegame", "match_change", body)

    for tag in tags:
        record.faults.append(tag)


def send_incident(context: SimulationContext, fixture: FixtureState, incident: dict, tags: tuple[str, ...] = ()):
    """Send the change a new incident causes (its totals, or incident_added)."""
    send_change(context, fixture, incident_change_body(fixture, incident), tags)


def send_odds(context: SimulationContext, fixture: FixtureState, closing_scopes: tuple[str, ...] = ()):
    # Example: send_odds(context, fixture, ("first_half",)) sends prices with the half-time markets closed
    return send(context, fixture, "liveodds", "odds_change", odds_change_body(fixture, closing_scopes))


def send_bet_stop(context: SimulationContext, fixture: FixtureState, reason: str) -> OutgoingRecord | None:
    """Stop all bets until the markets reopen.

    While the scout is offline, the trading side does not know what happens on the pitch, so match events
    send no bet stop (the markets are already stopped). Returns None in that case.
    """
    if not fixture.scout_connected and reason != "feed_health":
        # Example: a goal while the scout is offline returns None
        return None

    fixture.markets_open = False
    return send(context, fixture, "liveodds", "bet_stop", bet_stop_body(reason))


def send_settlement(context: SimulationContext, fixture: FixtureState, settlement_scope: str, scopes: tuple[str, ...]):
    body = settlement_body(fixture, settlement_scope, scopes)

    # Example: send_settlement(context, fixture, "half_time", ("first_half",)) settles ht_1x2 and ht_total
    return send(context, fixture, "liveodds", "bet_settlement", body)


def reopen_markets(context: SimulationContext, fixture: FixtureState) -> bool:
    """Open the markets again with fresh prices, unless the feed cannot be trusted. Returns True if opened."""
    if not fixture.scout_connected or fixture.feed_problem:
        # Example: during a feed-health problem returns False and the markets stay stopped
        return False

    fixture.markets_open = True
    send_odds(context, fixture)
    return True


def move_clock(fixture: FixtureState, minutes: int) -> None:
    """Let time pass without play, e.g. during a break."""
    fixture.current_time = fixture.current_time + timedelta(minutes=minutes)


# --- Playing a period, second by second --------------------------------------------------------------


def period_seconds(fixture: FixtureState, period: int) -> int:
    """How long a period really lasts: its length, the announced added minutes and a few extra seconds."""
    length = PERIODS[period][2]

    # Example: 45 minutes + 3 added minutes + 20 extra seconds returns 2900
    return (length + fixture.stoppage_minutes[period - 1]) * 60 + fixture.extra_seconds[period - 1]


def start_period(context: SimulationContext, fixture: FixtureState, period: int) -> None:
    """Kick off a period: new stage, a fresh period score, open markets and a snapshot."""
    stage = PERIODS[period][0]
    start_minute = PERIODS[period][1]

    fixture.stage = stage
    fixture.match_minute = start_minute
    fixture.stoppage_minute = 0
    fixture.added_minutes = None
    fixture.clock_seconds = start_minute * 60
    fixture.seconds_left_in_period = period_seconds(fixture, period)
    fixture.period_scores.append({"period": period, "home": 0, "away": 0})
    fixture.markets_open = True
    send_snapshot(context, fixture, "stage_change")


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

    if context.rng.random() < RED_CARD_VAR_CHANCE:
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
    send_incident(context, fixture, incident)

    kick_delay = PENALTY_KICK_DELAY

    if context.rng.random() < PENALTY_VAR_CHANCE:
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


def start_goal(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, side: str) -> int:
    """Bets stop at once, the score follows a few seconds later; VAR sometimes reviews the goal."""
    send_bet_stop(context, fixture, "goal")
    fixture.dangerous_attacks[side] = fixture.dangerous_attacks[side] + 1

    if context.rng.random() < context.settings.goal_cancel_rate:
        plan(pending, second + SCORE_CHANGE_DELAY, "goal_to_cancel", side)
        plan(pending, second + VAR_REVIEW_DELAY, "var_review", "goal-" + side)
        plan(pending, second + CANCEL_GOAL_DELAY, "cancel_goal", side)
        plan(pending, second + REOPEN_AFTER_CANCEL, "reopen", side)
        return REOPEN_AFTER_CANCEL

    plan(pending, second + SCORE_CHANGE_DELAY, "goal", side)

    if context.rng.random() < VAR_CHECK_CHANCE:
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
        fixture.corners[side] = fixture.corners[side] + 1
        send_incident(context, fixture, new_incident(fixture, "corner", side))
        # Example: a corner does not stop play, so this returns 0
        return 0

    if event_name == "yellow_card":
        player = choose_card_player(context.rng, fixture, side)
        if player is None:
            return 0  # everybody on the pitch is already booked

        fixture.yellow_cards[side] = fixture.yellow_cards[side] + 1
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
        fixture.dangerous_attacks[side] = fixture.dangerous_attacks[side] + 1
        stop_seconds = random_delay(context, REOPEN_AFTER_ALARM)
        send_bet_stop(context, fixture, "possible_goal")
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

    send_change(context, fixture, incident_update_body(incident))


def score_goal(fixture: FixtureState, side: str) -> dict:
    """Add a goal to the score and create its incident."""
    add_goal(fixture, side, 1)
    fixture.shots_on_target[side] = fixture.shots_on_target[side] + 1

    # Example: {"incident_id": "fixture-0001-inc-0007", "incident_type": "goal", "side": "home", ...}
    return new_incident(fixture, "goal", side)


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
            add_goal(fixture, goal["side"], -1)
            fixture.shots_on_target[goal["side"]] = fixture.shots_on_target[goal["side"]] - 1
            remove_incident(fixture, goal)
            send_change(context, fixture, incident_deleted_body(fixture, goal), ("goal_cancelled",))

    elif action == "overturn_red_card":
        red_card = send_var_decision(context, fixture, "overturned")
        if red_card is not None:
            fixture.red_cards[red_card["side"]] = fixture.red_cards[red_card["side"]] - 1
            bring_back(fixture, red_card["side"], fixture.hidden_details[red_card["incident_id"]]["player"])
            remove_incident(fixture, red_card)
            send_change(context, fixture, incident_deleted_body(fixture, red_card))

    elif action == "overturn_penalty":
        penalty = send_var_decision(context, fixture, "overturned")
        if penalty is not None:
            remove_incident(fixture, penalty)
            send_change(context, fixture, incident_deleted_body(fixture, penalty))

    elif action == "red_card" or action == "yellow_red_card":
        booked = booked_players_on_pitch(fixture, detail)
        if action == "yellow_red_card" and booked:
            player = context.rng.choice(booked)
        else:
            action = "red_card"
            player = choose_weighted(context.rng, fixture.on_pitch[detail], CARD_WEIGHTS)

        fixture.red_cards[detail] = fixture.red_cards[detail] + 1
        send_off(fixture, detail, player)
        incident = new_incident(fixture, action, detail)
        fixture.hidden_details[incident["incident_id"]] = {"player": player}

        if action == "yellow_red_card":
            incident["player"] = player_ref(player)  # the referee shows the second yellow to a known player
        else:
            plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])
        send_incident(context, fixture, incident)

    elif action == "penalty_goal":
        incident = score_goal(fixture, detail)
        incident["player"] = player_ref(choose_scorer(context.rng, fixture, detail))
        incident["goal_type"] = "penalty"
        send_incident(context, fixture, incident)

    elif action == "penalty_missed":
        fixture.shots_off_target[detail] = fixture.shots_off_target[detail] + 1
        incident = new_incident(fixture, "penalty_missed", detail)
        incident["player"] = player_ref(choose_scorer(context.rng, fixture, detail))
        send_incident(context, fixture, incident)


def carry_out(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, action: str, detail: str):
    """Carry out one planned action. Returns True when the markets were reopened."""
    if action == "goal" or action == "goal_to_cancel":
        incident = score_goal(fixture, detail)
        fixture.hidden_details[incident["incident_id"]] = goal_details(context, fixture, detail)
        send_incident(context, fixture, incident)
        if action == "goal":
            plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])

    elif action == "add_player":
        add_player(context, fixture, detail)

    elif action == "delete_card":
        incident = find_incident(fixture, detail)
        side = incident["side"]
        fixture.yellow_cards[side] = fixture.yellow_cards[side] - 1
        fixture.booked[side].remove(fixture.hidden_details[detail]["player"]["player_id"])
        remove_incident(fixture, incident)
        send_change(context, fixture, incident_deleted_body(fixture, incident), ("card_deleted",))

    elif action == "substitution":
        players = substitute(context.rng, fixture, detail)
        if players is not None:
            incident = new_incident(fixture, "substitution", detail)
            incident["player_out"] = player_ref(players[0])
            incident["player_in"] = player_ref(players[1])
            send_incident(context, fixture, incident)

    elif action == "feed_restored":
        fixture.feed_problem = False
        if fixture.scout_connected:
            send_snapshot(context, fixture, "recovery")
        # Example: the feed is healthy again, so the markets reopen with fresh prices
        return reopen_markets(context, fixture)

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


def roll_deep_stats(context: SimulationContext, fixture: FixtureState) -> None:
    """Deep coverage: count shots and dangerous attacks (no messages; team_stats sends the totals)."""
    for side in ("home", "away"):
        if context.rng.random() < SHOTS_ON_TARGET_PER_TEAM / SECONDS_PER_90_MINUTES:
            fixture.shots_on_target[side] = fixture.shots_on_target[side] + 1
        if context.rng.random() < SHOTS_OFF_TARGET_PER_TEAM / SECONDS_PER_90_MINUTES:
            fixture.shots_off_target[side] = fixture.shots_off_target[side] + 1
        if context.rng.random() < DANGEROUS_ATTACKS_PER_TEAM / SECONDS_PER_90_MINUTES:
            fixture.dangerous_attacks[side] = fixture.dangerous_attacks[side] + 1


def send_team_stats(context: SimulationContext, fixture: FixtureState) -> None:
    """Deep coverage: possession moves a little, then the current totals are sent."""
    home_share = starting_possession(fixture) + context.rng.randint(-POSSESSION_SWING, POSSESSION_SWING)
    fixture.possession = {"home": home_share, "away": 100 - home_share}
    send_change(context, fixture, team_stats_body(fixture))


def next_odds_delay(context: SimulationContext) -> int:
    # Example: next_odds_delay(context) returns 9
    return context.rng.randint(ODDS_INTERVAL_SECONDS[0], ODDS_INTERVAL_SECONDS[1])


def start_feed_problem(context: SimulationContext, fixture: FixtureState, pending: dict, second: int) -> None:
    """Bets stop because the feed cannot be trusted, not because of the match."""
    fixture.feed_problem = True
    record = send_bet_stop(context, fixture, "feed_health")
    record.faults.append("feed_health")
    plan(pending, second + random_delay(context, FEED_HEALTH_SECONDS), "feed_restored", "")


def disconnect_scout(context: SimulationContext, fixture: FixtureState) -> None:
    """The scout loses the connection: the feed says so, bets stop, and changes are held from now on."""
    record = send(context, fixture, "livegame", "match_change", scout_connection_body(False))
    record.faults.append("scout_disconnected")
    send_bet_stop(context, fixture, "feed_health")
    fixture.scout_connected = False


def reconnect_scout(context: SimulationContext, fixture: FixtureState) -> bool:
    """The scout is back: the held changes go out now (with their original match clock and entry time),
    then a full snapshot, then the markets reopen. Returns True when the markets were reopened."""
    fixture.scout_connected = True
    send_change(context, fixture, scout_connection_body(True))

    for body, tags in fixture.held_changes:
        all_tags = list(tags)
        all_tags.append("sent_after_reconnect")
        send_change(context, fixture, body, tuple(all_tags))

    fixture.held_changes = []
    send_snapshot(context, fixture, "recovery")

    # Example: returns True, unless a feed-health problem is still going on
    return reopen_markets(context, fixture)


def interrupt_play(context: SimulationContext, fixture: FixtureState, period: int) -> bool:
    """Play stops for a few minutes (the match clock stops too), then goes on. Returns True if reopened."""
    send_bet_stop(context, fixture, "match_interrupted")
    fixture.stage = "interrupted"
    send_change(context, fixture, stage_change_body("interrupted", fixture.interruption_reason))

    fixture.current_time = fixture.current_time + timedelta(seconds=fixture.interruption_seconds)
    fixture.stage = PERIODS[period][0]
    send_change(context, fixture, stage_change_body(fixture.stage))

    # Example: after a 4-minute water break the markets reopen, so this returns True
    return reopen_markets(context, fixture)


def can_interrupt(fixture: FixtureState, second: int, play_stopped_until: int, last_event_second: int) -> bool:
    """An interruption waits until nothing else is going on: open markets, a connected scout, open play."""
    if not fixture.markets_open or not fixture.scout_connected or fixture.feed_problem:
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

        if second % 60 == 0:
            update_clock(fixture, start_minute, length, second)
            send_change(context, fixture, clock_change_body(fixture))

        if second == length * 60 and announced > 0:
            fixture.added_minutes = announced
            send_change(context, fixture, added_time_body(announced))

        if is_deep and second % 60 == TEAM_STATS_SECOND:
            send_team_stats(context, fixture)

        if period == fixture.disconnect_period and second == fixture.disconnect_second:
            disconnect_scout(context, fixture)

        if second == reconnect_second:
            reopened = reconnect_scout(context, fixture)

        if period == fixture.feed_health_period and second == fixture.feed_health_second:
            start_feed_problem(context, fixture, pending, second)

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
            record = send_snapshot(context, fixture, "recovery")
            record.faults.append("recovery_snapshot")

        if interruption_pending and second >= fixture.interruption_second:
            if can_interrupt(fixture, second, play_stopped_until, last_event_second):
                interruption_pending = False
                if interrupt_play(context, fixture, period):
                    reopened = True
                paused_seconds = paused_seconds + fixture.interruption_seconds

        if second >= play_stopped_until and second <= last_event_second:
            stop_seconds = roll_random_event(context, fixture, pending, second)
            if stop_seconds > 0:
                play_stopped_until = second + stop_seconds

        if is_deep and second >= play_stopped_until:
            roll_deep_stats(context, fixture)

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


def abandon_match(context: SimulationContext, fixture: FixtureState) -> None:
    """The match is interrupted by the weather, then abandoned: every open market is void."""
    send_bet_stop(context, fixture, "match_interrupted")
    fixture.stage = "interrupted"
    fixture.interruption_reason = "weather"
    send_change(context, fixture, stage_change_body("interrupted", "weather"))

    move_clock(fixture, ABANDON_WAIT_MINUTES)
    fixture.stage = "abandoned"
    record = send_snapshot(context, fixture, "stage_change")
    record.faults.append("abandoned")
    send_odds(context, fixture, ALL_SCOPES)
    send_settlement(context, fixture, "abandoned", ALL_SCOPES)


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
    send_snapshot(context, fixture, "stage_change")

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
    """The final snapshot, the last prices with the markets closed, and their settlement."""
    fixture.stage = stage
    fixture.added_minutes = None
    send_snapshot(context, fixture, "stage_change")
    send_odds(context, fixture, scopes)
    send_settlement(context, fixture, settlement_scope, scopes)


def start_break(context: SimulationContext, fixture: FixtureState, stage: str) -> None:
    """A break between periods: the added time of the last period no longer applies."""
    fixture.stage = stage
    fixture.added_minutes = None
    send_snapshot(context, fixture, "stage_change")


def play_extra_time_and_penalties(context: SimulationContext, fixture: FixtureState) -> None:
    """A knockout match that is level after 90 minutes: extra time, then penalties if still level."""
    start_break(context, fixture, "awaiting_extra_time")
    send_odds(context, fixture, ("regular_time",))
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


def simulate_fixture(context: SimulationContext, fixture: FixtureState) -> list[OutgoingRecord]:
    """Play one match from the pre-match snapshot to the last settlement. Returns its records in order."""
    pre_match_start = fixture.scheduled_start - timedelta(minutes=PRE_MATCH_MINUTES)
    fixture.current_time = pre_match_start
    send_snapshot(context, fixture, "pre_match")
    send(context, fixture, "livegame", "lineup", lineup_body(fixture))

    for offset_seconds in range(0, PRE_MATCH_MINUTES * 60, PRE_MATCH_ODDS_EVERY_SECONDS):
        fixture.current_time = pre_match_start + timedelta(seconds=offset_seconds)
        send_odds(context, fixture)

    fixture.current_time = fixture.scheduled_start
    start_period(context, fixture, 1)
    play_period(context, fixture, 1)

    start_break(context, fixture, "half_time")
    send_odds(context, fixture, ("first_half",))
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

    # Example: about 850 records, from the pre_match snapshot to the full_time bet_settlement
    return fixture.records


def record_sort_key(record: OutgoingRecord) -> tuple[str, str, int]:
    """Sort by event time; messages of the same millisecond by fixture, then by sequence."""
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

    start_time is the time of the first message (the pre-match snapshot); kick-off is 10 minutes later.
    The Kafka key is always the fixture_id, so all messages of one match go to the same partition in order.
    """
    if settings is None:
        settings = SimulationSettings()

    context = SimulationContext(
        rng=rng, settings=settings, livegame_topic=livegame_topic, liveodds_topic=liveodds_topic
    )
    fixtures = create_fixtures(fixture_count, start_time, rng, settings, fixture_prefix)
    all_records = []

    for fixture in fixtures:
        fixture_records = simulate_fixture(context, fixture)
        for record in fixture_records:
            all_records.append(record)

    all_records.sort(key=record_sort_key)

    # Example: 4 fixtures give about 3,500 records, interleaved by event time
    return all_records
