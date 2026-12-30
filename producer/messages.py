"""Build the message bodies of contract 2.0 (DD-21) from the state of a fixture.

Live-game topic: match_list, lineup, match_update (feed_type full, delta or delta_update) and match_stop.
The live-odds bodies are built in odds_messages.py.

The envelope fields (event_id, event_type, message_type, schema_version, fixture_id, provider_event_time,
producer_sequence) are added by the simulator when a message is sent. Every value is copied, so a message
that was already built never changes when the match goes on.
"""

from __future__ import annotations

import copy

from producer.fixture import (
    BASIC_STATS,
    BEFORE_KICK_OFF_STAGES,
    DEEP_STATS,
    PLAYING_STAGES,
    FixtureState,
    total_score,
)

SPORT = "football"
COUNTRY = "Synthland"
FULL_PAGE_SIZE = 200  # a full update with more incidents than this is sent in several pages
ENDED_STAGES = ("ended", "ended_after_extra_time", "ended_after_penalties", "abandoned")


# --- live-game: the header that every match_update carries -------------------------------------------


def match_clock_text(clock_seconds: int) -> str:
    """Running match time as minutes:seconds."""
    minutes = clock_seconds // 60
    seconds = clock_seconds % 60

    # Example: match_clock_text(3252) returns "54:12"
    return f"{minutes}:{seconds:02d}"


def bet_status_of(fixture: FixtureState) -> str:
    """Whether live bets are possible now: not_started before kick-off, open, or stopped."""
    if fixture.stage in BEFORE_KICK_OFF_STAGES:
        # Example: before kick-off returns "not_started" (pre-match prices are offered, live betting is not)
        return "not_started"

    if fixture.stage in ENDED_STAGES or not fixture.markets_open or fixture.producer_down:
        return "stopped"

    return "open"


def match_clock_value(fixture: FixtureState) -> dict:
    """The match clock: minutes:seconds, the minute as shown (45+2 is minute 45, stoppage 2), and whether
    it runs (it stops in breaks, interruptions and the shootout)."""
    clock = {
        "match_time": match_clock_text(fixture.clock_seconds),
        "match_minute": fixture.match_minute,
        "stoppage_minute": fixture.stoppage_minute,
        "running": fixture.stage in PLAYING_STAGES,
    }

    if fixture.added_minutes is not None:
        clock["added_minutes"] = fixture.added_minutes

    # Example: {"match_time": "46:12", "match_minute": 45, "stoppage_minute": 1, "running": True, "added_minutes": 3}
    return clock


def header_body(fixture: FixtureState) -> dict:
    """The match header: stage, clock, bet status and coverage, as they are right now."""
    header = {"stage": fixture.stage}

    if fixture.stage == "interrupted":
        header["interruption_reason"] = fixture.interruption_reason

    header["match_clock"] = match_clock_value(fixture)
    header["bet_status"] = bet_status_of(fixture)
    header["scout_connected"] = fixture.scout_connected
    header["coverage_level"] = fixture.coverage_level
    header["coverage_status"] = fixture.coverage_status
    header["covered_from"] = fixture.covered_from
    header["expected_latency"] = fixture.expected_latency
    header["var_available"] = fixture.var_available

    # Example: {"stage": "second_half", "match_clock": {...}, "bet_status": "open", "scout_connected": True, ...}
    return header


# --- live-game: full updates -------------------------------------------------------------------------


def team_abbreviation(team_name: str) -> str:
    """Three capital letters from the first word of a team name."""
    # Example: team_abbreviation("Northbridge Rovers") returns "NOR"
    return team_name[:3].upper()


def match_info_body(fixture: FixtureState) -> dict:
    """What does not change during the match: teams, competition, venue conditions."""
    info = {
        "sport": SPORT,
        "country": COUNTRY,
        "competition": fixture.competition,
        "knockout": fixture.knockout,
        "home_team": fixture.home_team,
        "home_abbreviation": team_abbreviation(fixture.home_team),
        "away_team": fixture.away_team,
        "away_abbreviation": team_abbreviation(fixture.away_team),
        "scheduled_start": time_text(fixture.scheduled_start),
        "weather": fixture.weather,
        "pitch_condition": fixture.pitch_condition,
    }

    if fixture.stage not in BEFORE_KICK_OFF_STAGES:
        info["attendance"] = fixture.attendance
        info["kick_off_side"] = fixture.kick_off_side

    # Example: {"sport": "football", "home_team": "Northbridge Rovers", "home_abbreviation": "NOR", ...}
    return info


def stats_value(fixture: FixtureState) -> dict:
    """Every statistic the match covers: the basic counts, plus the deep counts and possession if deep."""
    stats = {}

    for stat_name in BASIC_STATS:
        stats[stat_name] = dict(fixture.stats[stat_name])

    if fixture.coverage_level == "deep":
        for stat_name in DEEP_STATS:
            stats[stat_name] = dict(fixture.stats[stat_name])
        stats["possession"] = dict(fixture.possession)

    # Example: {"yellow_cards": {"home": 1, "away": 2}, "red_cards": {...}, "corners": {...}, "penalties": {...}}
    return stats


def full_update_pages(fixture: FixtureState, update_reason: str) -> list[dict]:
    """The full match state: before the match, on every stage change, and on recovery.

    Every incident so far is included. A long match has many incidents, so they are split into pages of
    FULL_PAGE_SIZE; every page repeats the rest of the state, and page_count says how many to expect.
    """
    pages_of_incidents = []
    current_page = []

    for incident in fixture.incidents:
        current_page.append(copy.deepcopy(incident))
        if len(current_page) == FULL_PAGE_SIZE:
            pages_of_incidents.append(current_page)
            current_page = []

    if len(current_page) > 0 or len(pages_of_incidents) == 0:
        pages_of_incidents.append(current_page)

    page_count = len(pages_of_incidents)
    bodies = []

    for page_number in range(1, page_count + 1):
        body = {
            "feed_type": "full",
            "update_reason": update_reason,
            "page": page_number,
            "page_count": page_count,
            "header": header_body(fixture),
            "match_info": match_info_body(fixture),
            "score": total_score(fixture),
            "period_scores": copy.deepcopy(fixture.period_scores),
        }

        if fixture.penalties_started:
            body["penalty_score"] = dict(fixture.penalty_score)

        body["stats"] = stats_value(fixture)
        body["incidents"] = pages_of_incidents[page_number - 1]
        bodies.append(body)

    # Example: one page for a basic match: [{"feed_type": "full", "page": 1, "page_count": 1, ...}]
    return bodies


# --- live-game: deltas and corrections ---------------------------------------------------------------


# Which statistics each counted incident type changes (a goal also changes the score).
STATS_OF_INCIDENT = {
    "goal": ("shots_on_target",),
    "yellow_card": ("yellow_cards",),
    "red_card": ("red_cards",),
    "yellow_red_card": ("red_cards",),
    "corner": ("corners",),
    "penalty_awarded": ("penalties",),
    "penalty_missed": ("shots_off_target",),
    "attack": ("attacks",),
    "dangerous_attack": ("dangerous_attacks",),
    "shot_on_target": ("shots_on_target", "goalkeeper_saves"),
    "shot_off_target": ("shots_off_target",),
    "woodwork": ("shots_off_target",),
    "shot_blocked": ("shots_blocked",),
    "free_kick": ("free_kicks",),
    "goal_kick": ("goal_kicks",),
    "throw_in": ("throw_ins",),
    "offside": ("offsides",),
    "injury": ("injuries",),
}


def new_incident(fixture: FixtureState, incident_type: str, side: str) -> dict:
    """Create an incident at the current moment and add it to the fixture's live incidents."""
    fixture.incident_count = fixture.incident_count + 1
    incident = {
        "incident_id": f"{fixture.fixture_id}-inc-{fixture.incident_count:04d}",
        "incident_type": incident_type,
        "side": side,
        "match_clock": match_clock_text(fixture.clock_seconds),
        "recorded_at": time_text(fixture.current_time),
    }
    fixture.incidents.append(incident)

    # Example: {"incident_id": "fixture-0001-inc-0007", "incident_type": "goal", "match_clock": "54:12", ...}
    return incident


def remove_incident(fixture: FixtureState, incident: dict) -> None:
    """Take an incident out of the live list (it was deleted)."""
    remaining = []

    for live_incident in fixture.incidents:
        if live_incident["incident_id"] != incident["incident_id"]:
            remaining.append(live_incident)

    fixture.incidents = remaining


def add_to_delta(
    delta: dict,
    fixture: FixtureState,
    incident: dict | None = None,
    stat_names: tuple[str, ...] = (),
    with_score: bool = False,
    with_penalty_score: bool = False,
) -> None:
    """Add what changed to a delta (or a correction) being built: a new incident, the current totals of
    the changed statistics, the score. A deep statistic is left out of a basic-coverage match."""
    if incident is not None:
        if "incidents" not in delta:
            delta["incidents"] = []
        delta["incidents"].append(copy.deepcopy(incident))

    if with_score:
        delta["score"] = total_score(fixture)
        delta["period_scores"] = copy.deepcopy(fixture.period_scores)

    if with_penalty_score:
        delta["penalty_score"] = dict(fixture.penalty_score)

    for stat_name in stat_names:
        is_deep_stat = stat_name in DEEP_STATS or stat_name == "possession"
        if is_deep_stat and fixture.coverage_level != "deep":
            continue

        if "stats" not in delta:
            delta["stats"] = {}

        if stat_name == "possession":
            delta["stats"]["possession"] = dict(fixture.possession)
        else:
            delta["stats"][stat_name] = dict(fixture.stats[stat_name])


def correction_body(fixture: FixtureState, corrected: dict | None = None, deleted: dict | None = None) -> dict:
    """A delta_update: an incident sent earlier, corrected (a detail added later) or deleted.

    A deleted counted incident also carries the corrected totals: the score for a goal, the statistic for
    a card, a corner or a penalty.
    """
    body = {}

    if corrected is not None:
        body["incidents"] = [copy.deepcopy(corrected)]

    if deleted is not None:
        body["deleted_incidents"] = [copy.deepcopy(deleted)]
        stat_names = STATS_OF_INCIDENT.get(deleted["incident_type"], ())
        add_to_delta(body, fixture, None, stat_names, deleted["incident_type"] == "goal")

    # Example: {"deleted_incidents": [{"incident_type": "goal", ...}], "score": {...}, "period_scores": [...]}
    return body


# --- live-game: the other message types --------------------------------------------------------------


def lineup_body(fixture: FixtureState) -> dict:
    """Both teams' players: the starting eleven and the substitutes."""
    # Example: {"home_players": [{"player_id": "pl-01-01", "position": "goalkeeper", "starter": True, ...}, ...], ...}
    return {
        "home_players": copy.deepcopy(fixture.squads["home"]),
        "away_players": copy.deepcopy(fixture.squads["away"]),
    }


def match_list_body(fixtures: list[FixtureState]) -> dict:
    """The matches the feed covers today, sent once before the first match."""
    entries = []

    for fixture in fixtures:
        entries.append(
            {
                "fixture_id": fixture.fixture_id,
                "sport": SPORT,
                "competition": fixture.competition,
                "home_team": fixture.home_team,
                "away_team": fixture.away_team,
                "scheduled_start": time_text(fixture.scheduled_start),
                "coverage_level": fixture.coverage_level,
            }
        )

    # Example: {"fixtures": [{"fixture_id": "fixture-0001", "home_team": "Northbridge Rovers", ...}, ...]}
    return {"fixtures": entries}


def match_stop_body(stop_reason: str) -> dict:
    # Example: match_stop_body("ended") returns {"stop_reason": "ended"}
    return {"stop_reason": stop_reason}


def time_text(moment) -> str:
    """ISO-8601 UTC text with milliseconds."""
    # Example: time_text(datetime(2026, 1, 1, 15, 0, tzinfo=timezone.utc)) returns "2026-01-01T15:00:00.000Z"
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")
