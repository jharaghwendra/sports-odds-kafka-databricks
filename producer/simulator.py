"""Match simulator: plays football matches second by second and turns them into contract 2.0 messages.

A match, as the feed sends it
-----------------------------
    kick-off - 10 min   match_snapshot (pre_match) + odds_change every 2 minutes
    kick-off            match_snapshot (first_half)
    every second        random events, at realistic rates per 90 minutes. Each one is an incident with its
                        own ID, match clock (54:12) and entry time, sent with the totals it changed:
                          goal         bet_stop(goal) -> score change 3 s later -> odds reopen 60 s later
                                       -> incident_update with the scorer 30-90 s later
                                       (sometimes a VAR check, sometimes VAR deletes the goal)
                          red card     bet_stop(red_card) -> red_cards change -> odds reopen 45 s later
                          yellow card  yellow_cards change -> incident_update with the player
                                       (sometimes entered by mistake and deleted a minute later)
                          corner       corners change
                          danger       bet_stop(possible_goal) -> odds reopen 20-40 s later, no goal
    every minute        match_clock change (45:00 is minute 45; 46:00 is 45+1)
    every 5-15 s        odds_change while the markets are open
    45 + stoppage       match_snapshot (half_time) -> odds_change (half-time markets closed)
                        -> bet_settlement(half_time); 15-minute break
    90 + stoppage       league match, or a knockout match with a winner:
                          match_snapshot (ended) -> odds_change (all closed) -> bet_settlement(full_time)
                        knockout match that is level:
                          match_snapshot (awaiting_extra_time) -> bet_settlement(full_time) for the
                          90-minute markets -> 2 x 15 minutes of extra time, only to_qualify is offered
                          -> still level: penalty shootout -> bet_settlement(after_penalties)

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
    bet_stop_body,
    clock_change_body,
    incident_change_body,
    incident_deleted_body,
    incident_update_body,
    new_incident,
    odds_change_body,
    remove_incident,
    scout_connection_body,
    settlement_body,
    snapshot_body,
    stage_change_body,
    time_text,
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
STOPPAGE_RANGES = {1: (0, 4), 2: (1, 7), 3: (0, 2), 4: (0, 3)}  # added minutes, drawn per period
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

# Events per team per 90 minutes. Goal rates differ per fixture (team strength) and are drawn below.
HOME_GOAL_RATE_RANGE = (1.2, 2.0)  # a bit above the 2.7 goals per match we want, because play
AWAY_GOAL_RATE_RANGE = (0.8, 1.6)  # pauses after every event and the end of each period stays calm
YELLOW_CARDS_PER_TEAM = 1.75
RED_CARDS_PER_TEAM = 0.06
HOME_CORNERS = 5.5
AWAY_CORNERS = 4.5
POSSIBLE_GOAL_ALARMS_PER_TEAM = 2.0  # dangerous attacks that stop bets without a goal
SECONDS_PER_90_MINUTES = 5400

# Delays, in seconds after the event, of the messages that follow a goal, a card or an alarm.
SCORE_CHANGE_DELAY = 3
REOPEN_AFTER_GOAL = 60
VAR_CHECK_CHANCE = 0.10  # share of goals that VAR checks and lets stand
VAR_REVIEW_DELAY = 30
REOPEN_AFTER_VAR_CHECK = 75
CANCEL_GOAL_DELAY = 90
REOPEN_AFTER_CANCEL = 100
RED_CARD_CHANGE_DELAY = 2
REOPEN_AFTER_RED_CARD = 45
PLAYER_UPDATE_DELAY = (30, 90)  # the player of a goal or card is added this long after the incident
CARD_DELETE_DELAY = (60, 120)
REOPEN_AFTER_ALARM = (20, 40)
FEED_HEALTH_SECONDS = (30, 60)  # how long a feed-health problem lasts
DISCONNECT_SECONDS = (120, 300)  # how long the scout stays offline

SECONDS_BETWEEN_PENALTIES = 60
PENALTY_SCORED_CHANCE = 0.75
PENALTY_ROUNDS = 5
MAX_PENALTY_ROUNDS = 30  # safety stop for sudden death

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
# Synthetic player names: random first name + last name.
FIRST_NAMES = ("Leo", "Sam", "Ben", "Dan", "Tom", "Max", "Ivo", "Joel", "Luca", "Noah", "Eli", "Omar", "Finn", "Raf")
LAST_NAMES = ("Marsh", "Keller", "Okafor", "Ruiz", "Varga", "Petrak", "Brandt", "Novak", "Hale", "Moreau", "Silva")
SQUAD_SIZE = 11


@dataclass
class SimulationSettings:
    """Share of fixtures (or goals, or cards) that get each scenario."""

    knockout_rate: float = 0.5  # share of fixtures that are cup matches (extra time and penalties possible)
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


def create_squad(rng: Random) -> list[tuple[str, int]]:
    """Eleven synthetic players with different shirt numbers; the first one is the keeper (number 1)."""
    shirt_numbers = rng.sample(range(2, 31), SQUAD_SIZE - 1)
    shirt_numbers.sort()
    shirt_numbers.insert(0, 1)
    squad = []

    for shirt_number in shirt_numbers:
        name = rng.choice(FIRST_NAMES) + " " + rng.choice(LAST_NAMES)
        squad.append((name, shirt_number))

    # Example: [("Tom Hale", 1), ("Leo Marsh", 4), ...]
    return squad


def choose_scenario_moment(rng: Random, rate: float, periods: tuple[int, ...]) -> tuple[int | None, int]:
    """Decide whether a scenario happens, and in which period and second (between minute 5 and 30)."""
    if rng.random() >= rate:
        # Example: no scenario returns (None, 0)
        return None, 0

    period = rng.choice(periods)
    second = rng.randint(5 * 60, 30 * 60)
    return period, second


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

        for period in (1, 2, 3, 4):
            lowest = STOPPAGE_RANGES[period][0]
            highest = STOPPAGE_RANGES[period][1]
            stoppage_minutes.append(rng.randint(lowest, highest))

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
        )
        fixture.squads = {"home": create_squad(rng), "away": create_squad(rng)}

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

    While the scout is offline, nothing reaches the feed: clock changes are dropped (the reconnect snapshot
    has the clock), every other change is held back and sent on reconnect.
    """
    if not fixture.scout_connected and body["change_type"] != "scout_connection":
        if body["change_type"] != "match_clock":
            fixture.held_changes.append((body, tags))
        return

    record = send(context, fixture, "livegame", "match_change", body)

    for tag in tags:
        record.faults.append(tag)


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


def start_period(context: SimulationContext, fixture: FixtureState, period: int) -> None:
    """Kick off a period: new stage, a fresh period score, open markets and a snapshot."""
    stage = PERIODS[period][0]
    start_minute = PERIODS[period][1]
    length = PERIODS[period][2]

    fixture.stage = stage
    fixture.match_minute = start_minute
    fixture.stoppage_minute = 0
    fixture.clock_seconds = start_minute * 60
    fixture.seconds_left_in_period = (length + fixture.stoppage_minutes[period - 1]) * 60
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


def start_random_event(
    context: SimulationContext, fixture: FixtureState, pending: dict, second: int, event_name: str, side: str
) -> int:
    """Send the first message of an event and plan the ones that follow. Returns how many seconds play stops."""
    if event_name == "corner":
        fixture.corners[side] = fixture.corners[side] + 1
        incident = new_incident(fixture, "corner", side)
        send_change(context, fixture, incident_change_body(fixture, incident))
        # Example: a corner does not stop play, so this returns 0
        return 0

    if event_name == "yellow_card":
        fixture.yellow_cards[side] = fixture.yellow_cards[side] + 1
        incident = new_incident(fixture, "yellow_card", side)
        send_change(context, fixture, incident_change_body(fixture, incident))

        if context.rng.random() < context.settings.card_delete_rate:
            plan(pending, second + random_delay(context, CARD_DELETE_DELAY), "delete_card", incident["incident_id"])
        else:
            plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])
        return 0

    if event_name == "possible_goal":
        stop_seconds = random_delay(context, REOPEN_AFTER_ALARM)
        send_bet_stop(context, fixture, "possible_goal")
        plan(pending, second + stop_seconds, "reopen", side)
        return stop_seconds

    if event_name == "red_card":
        send_bet_stop(context, fixture, "red_card")
        plan(pending, second + RED_CARD_CHANGE_DELAY, "red_card", side)
        plan(pending, second + REOPEN_AFTER_RED_CARD, "reopen", side)
        return REOPEN_AFTER_RED_CARD

    # A goal: stop the bets at once, the score follows a few seconds later.
    send_bet_stop(context, fixture, "goal")

    if context.rng.random() < context.settings.goal_cancel_rate:
        plan(pending, second + SCORE_CHANGE_DELAY, "goal_to_cancel", side)
        plan(pending, second + VAR_REVIEW_DELAY, "var_review", side)
        plan(pending, second + CANCEL_GOAL_DELAY, "cancel_goal", side)
        plan(pending, second + REOPEN_AFTER_CANCEL, "reopen", side)
        return REOPEN_AFTER_CANCEL

    plan(pending, second + SCORE_CHANGE_DELAY, "goal", side)

    if context.rng.random() < VAR_CHECK_CHANCE:
        plan(pending, second + VAR_REVIEW_DELAY, "var_review", side)
        plan(pending, second + REOPEN_AFTER_VAR_CHECK, "reopen", side)
        return REOPEN_AFTER_VAR_CHECK

    plan(pending, second + REOPEN_AFTER_GOAL, "reopen", side)
    return REOPEN_AFTER_GOAL


def add_player(context: SimulationContext, fixture: FixtureState, incident_id: str) -> None:
    """Correct an incident with its player, as a source does a little after the incident."""
    incident = find_incident(fixture, incident_id)

    if incident is None:
        return

    squad = fixture.squads[incident["side"]]
    outfield_players = squad[1:]
    player = context.rng.choice(outfield_players)
    incident["player"] = {"name": player[0], "shirt_number": player[1]}
    send_change(context, fixture, incident_update_body(incident))


def carry_out(context: SimulationContext, fixture: FixtureState, pending: dict, second: int, action: str, detail: str):
    """Carry out one planned action. Returns True when the markets were reopened."""
    if action == "goal" or action == "goal_to_cancel":
        add_goal(fixture, detail, 1)
        incident = new_incident(fixture, "goal", detail)
        send_change(context, fixture, incident_change_body(fixture, incident))
        if action == "goal":
            plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])

    elif action == "var_review":
        send_bet_stop(context, fixture, "var_review")

    elif action == "cancel_goal":
        incident = last_incident_of(fixture, "goal", detail)
        add_goal(fixture, detail, -1)
        remove_incident(fixture, incident)
        send_change(context, fixture, incident_deleted_body(fixture, incident), ("goal_cancelled",))

    elif action == "red_card":
        fixture.red_cards[detail] = fixture.red_cards[detail] + 1
        incident = new_incident(fixture, "red_card", detail)
        send_change(context, fixture, incident_change_body(fixture, incident))
        plan(pending, second + random_delay(context, PLAYER_UPDATE_DELAY), "add_player", incident["incident_id"])

    elif action == "add_player":
        add_player(context, fixture, detail)

    elif action == "delete_card":
        incident = find_incident(fixture, detail)
        side = incident["side"]
        fixture.yellow_cards[side] = fixture.yellow_cards[side] - 1
        remove_incident(fixture, incident)
        send_change(context, fixture, incident_deleted_body(fixture, incident), ("card_deleted",))

    elif action == "feed_restored":
        fixture.feed_problem = False
        if fixture.scout_connected:
            send_snapshot(context, fixture, "recovery")
        # Example: the feed is healthy again, so the markets reopen with fresh prices
        return reopen_markets(context, fixture)

    elif action == "reopen":
        return reopen_markets(context, fixture)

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


def play_period(context: SimulationContext, fixture: FixtureState, period: int) -> bool:
    """Play one period second by second. Returns True if the match was abandoned in it."""
    start_minute = PERIODS[period][1]
    length = PERIODS[period][2]
    stoppage = fixture.stoppage_minutes[period - 1]
    total_seconds = (length + stoppage) * 60
    last_event_second = total_seconds - CALM_END_SECONDS

    reconnect_second = None
    if period == fixture.disconnect_period:
        reconnect_second = fixture.disconnect_second + fixture.disconnect_seconds

    period_start = fixture.current_time
    pending = {}
    play_stopped_until = 0
    next_odds_second = next_odds_delay(context)

    for second in range(1, total_seconds):
        fixture.current_time = period_start + timedelta(seconds=second)
        fixture.seconds_left_in_period = total_seconds - second
        fixture.clock_seconds = start_minute * 60 + second
        reopened = False

        if second % 60 == 0:
            update_clock(fixture, start_minute, length, second)
            send_change(context, fixture, clock_change_body(fixture))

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

        if reopened:
            next_odds_second = second + next_odds_delay(context)

        if period == 2 and second == fixture.abandon_second:
            abandon_match(context, fixture)
            # Example: an abandoned match returns True, and the caller stops simulating it
            return True

        is_recovery_moment = period == fixture.recovery_period and second == fixture.recovery_second
        if is_recovery_moment and fixture.scout_connected:
            record = send_snapshot(context, fixture, "recovery")
            record.faults.append("recovery_snapshot")

        if second >= play_stopped_until and second <= last_event_second:
            stop_seconds = roll_random_event(context, fixture, pending, second)
            if stop_seconds > 0:
                play_stopped_until = second + stop_seconds

        if fixture.markets_open and second >= next_odds_second:
            send_odds(context, fixture)
            next_odds_second = second + next_odds_delay(context)

    # The final whistle of the period.
    fixture.current_time = period_start + timedelta(seconds=total_seconds)
    fixture.seconds_left_in_period = 0
    fixture.clock_seconds = start_minute * 60 + total_seconds
    fixture.match_minute = start_minute + length
    fixture.stoppage_minute = stoppage
    return False


# --- Special endings ---------------------------------------------------------------------------------


def abandon_match(context: SimulationContext, fixture: FixtureState) -> None:
    """The match is interrupted, then abandoned: every open market is void."""
    send_bet_stop(context, fixture, "match_interrupted")
    fixture.stage = "interrupted"
    send_change(context, fixture, stage_change_body("interrupted"))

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
    """Play a penalty shootout, one kick per minute. Returns the winning side."""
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
                incident = new_incident(fixture, "penalty_scored", side)
                send_change(context, fixture, incident_change_body(fixture, incident))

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
    send_snapshot(context, fixture, "stage_change")
    send_odds(context, fixture, scopes)
    send_settlement(context, fixture, settlement_scope, scopes)


def play_extra_time_and_penalties(context: SimulationContext, fixture: FixtureState) -> None:
    """A knockout match that is level after 90 minutes: extra time, then penalties if still level."""
    fixture.stage = "awaiting_extra_time"
    send_snapshot(context, fixture, "stage_change")
    send_odds(context, fixture, ("regular_time",))
    send_settlement(context, fixture, "full_time", ("regular_time",))
    move_clock(fixture, EXTRA_TIME_BREAK_MINUTES)

    start_period(context, fixture, 3)
    play_period(context, fixture, 3)
    fixture.stage = "extra_time_half_time"
    send_snapshot(context, fixture, "stage_change")
    move_clock(fixture, EXTRA_TIME_HALF_TIME_MINUTES)

    start_period(context, fixture, 4)
    play_period(context, fixture, 4)

    winner = leading_side(fixture)
    if winner is not None:
        fixture.qualified_side = winner
        finish_match(context, fixture, "ended_after_extra_time", "after_extra_time", ("whole_match",))
        return

    fixture.stage = "awaiting_penalties"
    send_snapshot(context, fixture, "stage_change")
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

    for offset_seconds in range(0, PRE_MATCH_MINUTES * 60, PRE_MATCH_ODDS_EVERY_SECONDS):
        fixture.current_time = pre_match_start + timedelta(seconds=offset_seconds)
        send_odds(context, fixture)

    fixture.current_time = fixture.scheduled_start
    start_period(context, fixture, 1)
    play_period(context, fixture, 1)

    fixture.stage = "half_time"
    send_snapshot(context, fixture, "stage_change")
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

    # Example: about 800 records, from the pre_match snapshot to the full_time bet_settlement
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

    # Example: 4 fixtures give about 3,200 records, interleaved by event time
    return all_records
