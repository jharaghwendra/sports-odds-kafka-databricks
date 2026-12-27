"""Match simulator: turns simulated football matches into live-game and live-odds events.

How a match is simulated
------------------------
Each fixture moves through these steps (one step = 5 minutes of match time):

    step 0      pre_match    status=scheduled   clock 0
    step 1      kick-off     status=live        clock 0     period=first_half
    steps 2-10  first half   clock 300 ... 2700  (at 2700 -> period=half_time)
    step 11     second half starts               period=second_half
    steps 12-20 second half  clock 3000 ... 5400 (at 5400 -> status=finished)

So 21 steps play one full match. On every step, each fixture emits:
    * 1 live-game event  (score, clock, status, period)
    * 3 live-odds events (home / draw / away prices for the match-result market)

Rules that keep the data realistic:
    * Goals happen at random during play; a lead changes the odds, and a lead
      matters more the later it is in the match.
    * Prices include a bookmaker margin (the three implied probabilities add up
      to more than 100%).
    * When a goal is scored, the odds for that step are suspended.
    * When the match finishes, the odds are closed with reason "match_finished".
    * producer_sequence goes up by 1 for every event of a fixture (both event
      types), so the pipeline can always tell which event is newer.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from random import Random

from producer.records import OutgoingRecord

SCHEMA_VERSION = "1.0"
SPORT = "football"
COMPETITION = "Synthetic Premier Division"

STEP_SECONDS = 300  # one simulation step = 5 minutes of match clock
HALF_TIME_CLOCK = 2700  # 45 minutes
FULL_TIME_CLOCK = 5400  # 90 minutes
STEPS_PER_MATCH = 21  # pre-match + kick-off + 9 first-half + half-time + 9 second-half
EVENTS_PER_FIXTURE_STEP = 4  # 1 live-game + 3 live-odds

HOME_GOAL_CHANCE = 0.09  # chance of a home goal in one 5-minute step
AWAY_GOAL_CHANCE = 0.07  # chance of an away goal in one 5-minute step

MARKET_TYPE = "match_result"
SELECTIONS = ("home", "draw", "away")
BOOKMAKER_MARGIN = 0.05  # 5% margin: implied probabilities add up to 105%
MIN_PRICE = 1.01
MAX_PRICE = 500.0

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
class FixtureState:
    """Everything we need to remember about one match while simulating it."""

    fixture_id: str
    home_team: str
    away_team: str
    home_strength: float
    draw_strength: float
    away_strength: float
    event_time: datetime
    status: str = "scheduled"
    period: str = "pre_match"
    clock_seconds: int = 0
    home_score: int = 0
    away_score: int = 0
    sequence: int = 0
    goal_this_step: bool = False
    full_time_sent: bool = False


def fixture_prefix_for(start_time: datetime) -> str:
    """Prefix that makes fixture IDs unique per producer run: built from the run's start time.

    A real provider never reuses a fixture ID. Without a per-run prefix, every run would create
    'fixture-0001' again, and Gold would mix different matches into one current-state row (DD-18).
    """
    # Example: fixture_prefix_for(datetime(2026, 12, 26, 14, 30, 0, tzinfo=timezone.utc)) returns "fx-20261226T143000"
    return "fx-" + start_time.strftime("%Y%m%dT%H%M%S")


def create_fixtures(
    fixture_count: int,
    start_time: datetime,
    rng: Random,
    fixture_prefix: str = "fixture",
) -> list[FixtureState]:
    """Create the matches to simulate, each with two teams and random team strengths."""
    fixtures = []
    for number in range(1, fixture_count + 1):
        # Pick two different team names in a repeatable way.
        home_index = (2 * (number - 1)) % len(TEAM_NAMES)
        away_index = (2 * (number - 1) + 1) % len(TEAM_NAMES)

        fixture = FixtureState(
            # e.g. "fx-20261226T143000-0001" (the CLI's default prefix) or "fixture-0001" (this function's default)
            fixture_id=f"{fixture_prefix}-{number:04d}",
            home_team=TEAM_NAMES[home_index],
            away_team=TEAM_NAMES[away_index],
            home_strength=rng.uniform(0.35, 0.55),
            draw_strength=0.27,
            away_strength=rng.uniform(0.20, 0.40),
            event_time=start_time,
        )
        fixtures.append(fixture)
    return fixtures


def advance_fixture(fixture: FixtureState, rng: Random) -> None:
    """Move one match forward by one step (5 minutes), including random goals."""
    fixture.goal_this_step = False

    if fixture.status == "scheduled":
        # Kick-off: the clock starts at 0.
        fixture.status = "live"
        fixture.period = "first_half"

    elif fixture.period == "first_half":
        fixture.clock_seconds = fixture.clock_seconds + STEP_SECONDS
        score_random_goals(fixture, rng)
        if fixture.clock_seconds >= HALF_TIME_CLOCK:
            fixture.clock_seconds = HALF_TIME_CLOCK
            fixture.period = "half_time"

    elif fixture.period == "half_time":
        fixture.period = "second_half"

    elif fixture.period == "second_half":
        fixture.clock_seconds = fixture.clock_seconds + STEP_SECONDS
        score_random_goals(fixture, rng)
        if fixture.clock_seconds >= FULL_TIME_CLOCK:
            fixture.clock_seconds = FULL_TIME_CLOCK
            fixture.status = "finished"
            fixture.period = "full_time"

    # Every step moves the event time forward by 5 minutes.
    fixture.event_time = fixture.event_time + timedelta(seconds=STEP_SECONDS)


def score_random_goals(fixture: FixtureState, rng: Random) -> None:
    """Randomly add a home and/or away goal for this step."""
    if rng.random() < HOME_GOAL_CHANCE:
        fixture.home_score = fixture.home_score + 1
        fixture.goal_this_step = True
    if rng.random() < AWAY_GOAL_CHANCE:
        fixture.away_score = fixture.away_score + 1
        fixture.goal_this_step = True


def next_sequence(fixture: FixtureState) -> int:
    """Return the next producer_sequence number for this fixture."""
    fixture.sequence = fixture.sequence + 1
    return fixture.sequence


def next_event_time_text(fixture: FixtureState) -> str:
    """Return the event time as ISO-8601 UTC text, then move it on by 1 millisecond.

    The extra millisecond keeps every event of a fixture strictly in time order.
    """
    text = fixture.event_time.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    fixture.event_time = fixture.event_time + timedelta(milliseconds=1)
    return text


def new_event_id(rng: Random) -> str:
    """Create a UUID from the seeded random generator, so --seed gives repeatable IDs."""
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def build_livegame_payload(fixture: FixtureState, rng: Random) -> dict:
    """Build one live-game event that matches schemas/livegame-event.schema.json."""
    payload = {
        "event_id": new_event_id(rng),
        "event_type": "livegame",
        "schema_version": SCHEMA_VERSION,
        "fixture_id": fixture.fixture_id,
        "provider_event_time": next_event_time_text(fixture),
        "producer_sequence": next_sequence(fixture),
        "sport": SPORT,
        "competition": COMPETITION,
        "home_team": fixture.home_team,
        "away_team": fixture.away_team,
        "status": fixture.status,
        "period": fixture.period,
        "clock_seconds": fixture.clock_seconds,
        "score": {"home": fixture.home_score, "away": fixture.away_score},
    }
    return payload


def calculate_prices(fixture: FixtureState, rng: Random) -> dict:
    """Work out decimal odds for home / draw / away from the score and the match time.

    1. Start from each team's strength.
    2. A lead makes the leading team more likely to win, and matters more later on.
    3. Add a small random movement so prices change between steps.
    4. Turn the weights into probabilities, add the bookmaker margin, and convert
       to decimal prices (price = 1 / probability).
    """
    elapsed_fraction = fixture.clock_seconds / FULL_TIME_CLOCK
    time_factor = 1.0 + 2.0 * elapsed_fraction
    goal_difference = fixture.home_score - fixture.away_score

    lead_effect = 2.0 ** (goal_difference * time_factor)
    home_weight = fixture.home_strength * lead_effect
    away_weight = fixture.away_strength / lead_effect
    if goal_difference == 0:
        # Level score: a draw becomes more likely as time runs out.
        draw_weight = fixture.draw_strength * time_factor
    else:
        draw_weight = fixture.draw_strength / (1.0 + abs(goal_difference) * time_factor)

    home_weight = home_weight * rng.uniform(0.97, 1.03)
    draw_weight = draw_weight * rng.uniform(0.97, 1.03)
    away_weight = away_weight * rng.uniform(0.97, 1.03)

    total_weight = home_weight + draw_weight + away_weight
    weights = {"home": home_weight, "draw": draw_weight, "away": away_weight}

    prices = {}
    for selection in SELECTIONS:
        probability = weights[selection] / total_weight
        price = 1.0 / (probability * (1.0 + BOOKMAKER_MARGIN))
        if price < MIN_PRICE:
            price = MIN_PRICE
        if price > MAX_PRICE:
            price = MAX_PRICE
        prices[selection] = round(price, 2)
    return prices


def build_liveodds_payloads(fixture: FixtureState, rng: Random) -> list[dict]:
    """Build three live-odds events (home, draw, away) that match schemas/liveodds-event.schema.json."""
    if fixture.status == "finished":
        is_active = False
        suspension_reason = "match_finished"
    elif fixture.goal_this_step:
        is_active = False
        suspension_reason = "goal_scored"
    else:
        is_active = True
        suspension_reason = None

    prices = calculate_prices(fixture, rng)
    market_id = f"{fixture.fixture_id}-match-result"

    payloads = []
    for selection in SELECTIONS:
        payload = {
            "event_id": new_event_id(rng),
            "event_type": "liveodds",
            "schema_version": SCHEMA_VERSION,
            "fixture_id": fixture.fixture_id,
            "market_id": market_id,
            "market_type": MARKET_TYPE,
            "selection_id": f"{fixture.fixture_id}-{selection}",
            "selection_name": selection,
            "decimal_price": prices[selection],
            "is_active": is_active,
            "suspension_reason": suspension_reason,
            "provider_event_time": next_event_time_text(fixture),
            "producer_sequence": next_sequence(fixture),
        }
        payloads.append(payload)
    return payloads


def simulate_matches(
    fixture_count: int,
    steps: int,
    start_time: datetime,
    rng: Random,
    livegame_topic: str,
    liveodds_topic: str,
    fixture_prefix: str = "fixture",
) -> list[OutgoingRecord]:
    """Simulate all matches and return every event in the order it would be produced.

    Every fixture gets BOTH event types on every step. The Kafka key is always
    the fixture_id, so all events of one match go to the same partition in order.
    """
    fixtures = create_fixtures(fixture_count, start_time, rng, fixture_prefix)
    records = []

    for step in range(steps):
        for fixture in fixtures:
            if fixture.full_time_sent:
                # Full time was already announced: this match sends nothing more.
                continue

            if step > 0:
                advance_fixture(fixture, rng)

            livegame_payload = build_livegame_payload(fixture, rng)
            records.append(OutgoingRecord(topic=livegame_topic, key=fixture.fixture_id, payload=livegame_payload))

            odds_payloads = build_liveodds_payloads(fixture, rng)
            for odds_payload in odds_payloads:
                records.append(OutgoingRecord(topic=liveodds_topic, key=fixture.fixture_id, payload=odds_payload))

            if fixture.status == "finished":
                fixture.full_time_sent = True

    return records
