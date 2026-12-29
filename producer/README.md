# Producer: command-line reference

Simulates football matches second by second and produces **live-game** and **live-odds** messages that follow
contract 2.0 ([`../schemas/livegame-event.v2.schema.json`](../schemas/livegame-event.v2.schema.json),
[`../schemas/liveodds-event.v2.schema.json`](../schemas/liveodds-event.v2.schema.json); see DD-21 and DD-25 in
[`../docs/design-decisions.md`](../docs/design-decisions.md)). The producer can print them, send them to the cloud
Kafka cluster (Aiven), or send them to a local Kafka broker, all at once or paced like a live feed.

```powershell
python -m producer [options]
python -m producer --help
```

Prerequisites: virtual environment active, project installed with `python -m pip install -e ".[dev]"`, and
`.env` filled in (only needed for the cloud cluster; see [`../.env.example`](../.env.example)).

## Run modes

| Mode | Command | Needs |
|---|---|---|
| Dry run: print messages, send nothing | `python -m producer --dry-run` | Nothing |
| Cloud cluster, Aiven (default) | `python -m producer` | `.env` with bootstrap, username, password and CA file path |
| Local Kafka | `python -m producer --local` | `docker compose -f infra/docker-compose.kafka.yml up -d` |
| Live feed (any of the above, paced) | `python -m producer --speed 10` | as above |

## A match, as the producer sends it

| When | Live-game topic | Live-odds topic |
|---|---|---|
| Kick-off − 10 min | `match_snapshot` (`pre_match`: weather, pitch, coverage level), then `lineup` (18 players per team) | `odds_change` every 2 minutes |
| Kick-off | `match_snapshot` (`first_half`), now with attendance and kick-off team | |
| Every minute | `match_change` `match_clock` (45+2 = minute 45, stoppage 2); deep coverage also `team_stats` (shots, dangerous attacks, possession) | |
| Every 5–15 s | | `odds_change`: all markets, Poisson prices, 5% margin |
| Dangerous attack (~4 a match) | | `bet_stop` (`possible_goal`); markets reopen 20–40 s later, no goal |
| Goal | `match_change` `score` + the goal **incident**, 3 s after the bet stop | `bet_stop` (`goal`); markets reopen 60 s later |
| 30–90 s after a goal or card | `match_change` `incident_update`: the same incident with its player (and a goal's type and assist) | |
| VAR (10% of goals, 15% of straight reds, 25% of penalties) | `incident_added` `var_review`, then `var_decision` (`confirmed` / `overturned`); an overturned incident is then deleted with `incident_deleted` | `bet_stop` (`var_review`) |
| Penalty (~0.27 a match) | `incident_added` `penalty_awarded` (foul / handball); a minute later a goal (`goal_type` `penalty`) or `penalty_missed` | `bet_stop` (`penalty`) |
| Red card | `match_change` `red_cards` + incident (`red_card`, or `yellow_red_card` for a second yellow) | `bet_stop` (`red_card`); markets reopen 45 s later |
| Yellow card, corner | `match_change` `yellow_cards` / `corners` + incident | |
| Minutes 55–85 | `incident_added` `substitution` (player out, player in), 3–5 per team | |
| Interruption (15% of matches) | `stage` `interrupted` with a reason, 2–6 minutes later back to the period's stage; the clock waits | `bet_stop` (`match_interrupted`); markets reopen after |
| 45:00 / 90:00 | `match_change` `added_time` (the minutes announced) | |
| 45 + added time | `match_snapshot` (`half_time`) | `odds_change` (half-time markets closed), `bet_settlement` (`half_time`) |
| 46th minute | `match_snapshot` (`second_half`) | |
| 90 + added time | `match_snapshot` (`ended`) | `odds_change` (all closed), `bet_settlement` (`full_time`) |

**Knockout matches** (`knockout: true`, competition "Synthetic Cup") that are level after 90 minutes settle the
90-minute markets as a draw, then play 2 × 15 minutes of extra time in which only `to_qualify` is offered. If
still level: `bet_stop` (`penalty_shootout`), a shootout in which every kick is an incident with its taker
(`shootout_scored` with a `penalty_score` change, or `shootout_missed`; 5 kicks each, then sudden death), and
`bet_settlement` (`after_penalties`). A match decided in extra time settles
`after_extra_time`.

Every **incident** (goals, cards, corners, penalties, shootout kicks, substitutions, VAR reviews and decisions)
has a stable `incident_id`, the match clock it happened at (`54:12`) and the time it was entered (`recorded_at`).
Players are referred to by `player_id`, which joins the lineup. Every **snapshot** lists all incidents so far
that were not deleted, so a consumer can always repair its state from the latest snapshot.

**Squads** are fixed per team (18 synthetic players, built from the team name), so the same team has the same
`player_id`s in every run. **Coverage:** half of the matches are `deep` and also send shots, dangerous attacks
and possession; a `basic` match leaves those stats out (absent, not 0).

Typical volume: 700–1,000 messages per match, so the default 4 matches give about **3,300 messages** (≈8 MB).

## Options at a glance

| Option | Type | Default | Purpose |
|---|---|---|---|
| `--fixtures` | integer ≥ 1 | `4` | Number of matches, all kicking off together |
| `--speed` | number ≥ 0 | `0` | Pacing: `0` all at once, `1` real time, `10` ten times faster |
| `--seed` | integer | random | Makes the matches, prices, event IDs and faults repeatable |
| `--start-time` | ISO-8601 UTC | see below | Event time of the first message (the pre-match snapshot) |
| `--fixture-prefix` | text | `fx-<start time>` | Start of every fixture ID; unique per run by default (DD-18) |
| `--knockout-rate` | rate 0–1 | `0.5` | Share of cup matches (extra time and penalties possible) |
| `--deep-coverage-rate` | rate 0–1 | `0.5` | Share of matches with deep coverage (shots, dangerous attacks, possession) |
| `--interruption-rate` | rate 0–1 | `0.15` | Share of matches with a temporary interruption (water break, injury, ...) |
| `--goal-cancel-rate` | rate 0–1 | `0.05` | Share of goals deleted by VAR |
| `--card-delete-rate` | rate 0–1 | `0.03` | Share of yellow cards entered by mistake and deleted |
| `--recovery-rate` | rate 0–1 | `0` | Share of matches that get a recovery snapshot |
| `--feed-health-rate` | rate 0–1 | `0` | Share of matches with a feed-health bet stop |
| `--scout-disconnect-rate` | rate 0–1 | `0` | Share of matches whose scout goes offline for 2–5 minutes |
| `--abandon-rate` | rate 0–1 | `0` | Share of matches abandoned in the second half |
| `--duplicates` | rate 0–1 | `0` | Share of records sent twice |
| `--out-of-order` | rate 0–1 | `0` | Share of records swapped with a nearby record |
| `--invalid-rate` | rate 0–1 | `0` | Share of records broken so they fail the contract |
| `--late-rate` | rate 0–1 | `0` | Share of records held back and sent late |
| `--livegame-topic` | text | `sports.livegame.v1` | Topic for live-game messages |
| `--liveodds-topic` | text | `sports.liveodds.v1` | Topic for live-odds messages |
| `--local` | flag | off | Use local Kafka (`localhost:9092`, no credentials) |
| `--dry-run` | flag | off | Print messages as JSON lines instead of sending them |
| `--timeout` | seconds | `30` | How long to wait for Kafka metadata and delivery |

---

## Options in detail

### `--fixtures`: how many matches

Each fixture is one match (`fx-20260101T150000-0001`, `fx-20260101T150000-0002`, …) with two synthetic teams and
its own team strengths. All matches kick off at the same time, so their messages are interleaved by event time,
as in a real live feed.

```powershell
python -m producer --dry-run --seed 42 --fixtures 1      # one match, about 700-900 messages
python -m producer --dry-run --seed 42 --fixtures 10     # ten matches
```

### `--speed`: live-feed pacing

`provider_event_time` is always the match time. `--speed` only decides **when** each message is sent: a message
is due (its event time − the first event time) ÷ speed seconds after the run starts.

| `--speed` | A 2-hour match takes | Use for |
|---|---|---|
| `0` (default) | a few seconds | tests, backfills, a quick load |
| `1` | about 2 hours | a real-time demo |
| `10` | about 12 minutes | watching the dashboard update |
| `60` | about 2 minutes | a quick look at the pacing |

```powershell
python -m producer --speed 10                          # paced publish to the cloud cluster
python -m producer --dry-run --speed 60 --fixtures 1   # watch messages scroll by, no Kafka needed
```

Late and reordered records are sent as soon as their turn comes. Ctrl+C stops a paced publish; the records
already sent still get their delivery receipts. With a speed above 1, event times run ahead of the wall clock;
the lakehouse measures lateness and latency on Kafka time, so that is fine (DD-12).

### `--seed`: repeatable runs

Fixes the random generator, so the matches, prices, event IDs, scenarios and injected faults are the same on
every run.

```powershell
python -m producer --dry-run --seed 42      # same matches every time
python -m producer --dry-run                # different every run
```

### `--start-time`: fixed timestamps

Sets `provider_event_time` of the first message, the pre-match snapshot; kick-off is 10 minutes later. Without
it, a paced run (`--speed` above 0) starts now, and an instant run starts about 130 minutes ago, so its matches
end about now. Use it together with `--seed` for **byte-for-byte identical** output.

```powershell
python -m producer --dry-run --seed 42 --start-time 2026-01-01T15:00:00Z   # kick-off 15:10:00Z
```

### `--fixture-prefix`: fixture IDs

Every fixture ID is `<prefix>-0001`, `<prefix>-0002`, … The default prefix is built from the start time,
`fx-<yyyymmddThhmmss>`, so every run has its own fixtures (DD-18). Market and outcome IDs start with the fixture
ID, e.g. `fx-demo-0001-total-2.5-over`.

```powershell
python -m producer --dry-run --seed 42 --fixture-prefix fx-demo            # fx-demo-0001, ...
```

### Scenario options

Scenarios are **valid** data that the pipeline must handle correctly. Their records carry the scenario name in
the `synthetic-fault` header, so a test can check what the pipeline did with them.

| Scenario | Option | What happens | Header value |
|---|---|---|---|
| Knockout match | `--knockout-rate` | A level match goes to extra time and penalties; `to_qualify` is offered | (none) |
| Deep coverage | `--deep-coverage-rate` | `team_stats` every minute and the deep stats in every snapshot | (none) |
| Interruption | `--interruption-rate` | `bet_stop(match_interrupted)`, stage `interrupted` with a reason, play goes on 2–6 minutes later | (none) |
| Goal cancelled | `--goal-cancel-rate` | `bet_stop(var_review)` and a `var_review`, then a `var_decision` (`overturned`) and `incident_deleted` for the goal, with the corrected score | `goal_cancelled` |
| Card deleted | `--card-delete-rate` | A yellow card entered by mistake: `incident_deleted` 1–2 minutes later | `card_deleted` |
| Recovery | `--recovery-rate` | A full `match_snapshot` (`recovery`) is re-sent in the middle of a half | `recovery_snapshot` |
| Feed health | `--feed-health-rate` | `bet_stop(feed_health)` for 30–60 s (not about the match), then a recovery snapshot and new prices | `feed_health` |
| Scout offline | `--scout-disconnect-rate` | `scout_connection` false and `bet_stop(feed_health)`; for 2–5 minutes nothing is sent; on reconnect the held changes arrive late (old `recorded_at` and `match_clock`), then a recovery snapshot and new prices | `scout_disconnected`, `sent_after_reconnect` |
| Abandoned | `--abandon-rate` | `bet_stop(match_interrupted)`, stage `interrupted` (reason `weather`), then `abandoned`: every open market is void | `abandoned` |

```powershell
python -m producer --dry-run --seed 42 --knockout-rate 1 --recovery-rate 0.5 --feed-health-rate 0.5 `
    --scout-disconnect-rate 0.5 --abandon-rate 0.25
```

### `--duplicates`: exact re-sends

Sends some records twice with the **same `event_id`**, straight after the original. The pipeline must deduplicate
them.

### `--out-of-order`: swapped records

Swaps some records with a record up to 4 positions away. The pipeline must not let an older message overwrite a
newer one (it orders by `producer_sequence`, DD-15).

### `--invalid-rate`: contract violations

Breaks some records so they fail the contract. The pipeline must quarantine them with a reason:

| Fault | Applies to | What is wrong |
|---|---|---|
| `missing_fixture_id` | every message | Business key removed |
| `wrong_schema_version` | every message | `schema_version` = `0.9` |
| `invalid_json` | every message | Message text cut in half, so it can't be parsed |
| `negative_clock` | `match_snapshot`, `match_change` | `match_minute` = -1 (a change becomes a `match_clock` change) |
| `unknown_stage` | `match_snapshot`, `match_change` | `stage` = `unknown` (a change becomes a `stage` change) |
| `unknown_position` | `lineup` | First home player's `position` = `sweeper` |
| `non_positive_price` | `odds_change` | First price = 0.0 |
| `unknown_bet_stop_reason` | `bet_stop` | `reason` = `unknown` |
| `unknown_settlement_result` | `bet_settlement` | First `result` = `unknown` |

### `--late-rate`: late arrivals

Holds some records back by about 15 minutes of event time, beyond the pipeline's 10-minute lateness threshold.
The pipeline must keep them, count them as late, and never let them overwrite a newer state.

### `--livegame-topic` / `--liveodds-topic`: target topics

Override the topic names. The defaults come from `KAFKA_LIVEGAME_TOPIC` / `KAFKA_LIVEODDS_TOPIC` in `.env`,
then fall back to `sports.livegame.v1` / `sports.liveodds.v1`.

```powershell
# Smoke test without touching the real topics
python -m producer --seed 42 --fixtures 1 --livegame-topic connectivity.test --liveodds-topic connectivity.test
```

### `--local`: local Docker Kafka

Sends to `localhost:9092` over PLAINTEXT, with no credentials. Override the address with
`KAFKA_LOCAL_BOOTSTRAP_SERVERS`.

```powershell
docker compose -f infra/docker-compose.kafka.yml up -d
python -m producer --local --seed 42
# browse messages at http://localhost:8080
```

### `--dry-run`: print instead of send

Prints one JSON line per record to stdout. The run summary goes to stderr, so stdout stays clean JSON lines.

```powershell
python -m producer --dry-run --seed 42 --fixtures 1
python -m producer --dry-run --seed 42 | Out-File -Encoding utf8 events.jsonl     # save to a file
```

Output line format:

```json
{"topic":"sports.livegame.v1","key":"fx-20261226T143000-0001","value":{ "...message payload..." },"faults":[]}
```

`value` is plain text for `invalid_json` records. `faults` lists any injected faults and scenarios.

> In Windows PowerShell 5.1, use `Out-File -Encoding utf8` rather than `>`. Plain `>` writes UTF-16, which
> most JSON tools can't read. PowerShell 5.1 also shows the stderr summary in red; that isn't an error.

### `--timeout`: waiting for Kafka

The number of seconds to wait for cluster metadata (the login check) and for every delivery receipt at the end.

---

## Environment variables

Read from `.env` (git-ignored). Command-line options take precedence.

| Variable | Used for | Required |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | Cloud cluster bootstrap server (`<host>:<SASL port>`) | Yes, for the cloud cluster |
| `KAFKA_USERNAME` | SASL username (Aiven: `avnadmin`) | Yes, for the cloud cluster |
| `KAFKA_PASSWORD` | SASL password | Yes, for the cloud cluster |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-256` (default), `SCRAM-SHA-512` or `PLAIN` | No |
| `KAFKA_SSL_CA_LOCATION` | Path to the cluster's CA certificate (`ca.pem`); needed for Aiven, which uses its own CA | For Aiven |
| `KAFKA_LIVEGAME_TOPIC` | Default for `--livegame-topic` | No |
| `KAFKA_LIVEODDS_TOPIC` | Default for `--liveodds-topic` | No |
| `KAFKA_LOCAL_BOOTSTRAP_SERVERS` | Broker address for `--local` (default `localhost:9092`) | No |

## Kafka message format

| Part | Content |
|---|---|
| Key | `fixture_id`, so all messages of a match go to the same partition, in order |
| Value | JSON payload per the contract 2.0 schemas; `message_type` names the message within the topic |
| Header `synthetic-fault` | Comma-separated injected faults and scenarios, e.g. `invalid_json,duplicate`. Only on such records. |

## Code layout

| File | Purpose |
|---|---|
| [`simulator.py`](simulator.py) | The match timeline, second by second, and the message envelope |
| [`fixture.py`](fixture.py) | The state of one match, and helpers such as the score per period and the minutes left |
| [`players.py`](players.py) | The squads, the players on the pitch, who scores or is booked, substitutions |
| [`messages.py`](messages.py) | Builds the body of each message type from the match state |
| [`markets.py`](markets.py) | The markets, the Poisson pricing and the settlement rules |
| [`faults.py`](faults.py) | Invalid records, duplicates, late and reordered records |
| [`cli.py`](cli.py) | Options, pacing, dry-run printing and publishing |
| [`kafka_publisher.py`](kafka_publisher.py) | The Kafka connection and delivery receipts |

## Run summary and exit codes

Every run prints a summary to stderr:

```text
Records: 2808 (livegame: 466 -> sports.livegame.v1, liveodds: 2342 -> sports.liveodds.v1)
Scenarios: {'goal_cancelled': 0, 'recovery_snapshot': 0, 'abandoned': 1}
Faults:  invalid=24 {'wrong_schema_version': 3, 'negative_clock': 1, ...}, duplicates=51, late=32, reordered=0
Pacing:  --speed 10, about 13 minutes
[OK] Connected to the Kafka cluster; topics found. Publishing 2808 records...
[OK] Delivered 2808 of 2808 records.
```

| Exit code | Meaning |
|---|---|
| `0` | Success: every record has a delivery receipt (or the dry run completed) |
| `1` | Some records were not delivered; the first errors are printed |
| `2` | Configuration problem: invalid option, missing `.env` setting, Kafka unreachable, or topic missing |

## Common recipes

```powershell
# Inspect a single match quickly
python -m producer --dry-run --seed 42 --fixtures 1

# Fully reproducible test data set
python -m producer --dry-run --seed 42 --start-time 2026-01-01T15:00:00Z | Out-File -Encoding utf8 events.jsonl

# Clean load of four full matches into the cloud cluster, at once
python -m producer --seed 42

# Live feed for a dashboard demo, ten times faster than real time
python -m producer --speed 10

# Pipeline stress test: every scenario and fault at once
python -m producer --seed 42 --fixtures 8 --recovery-rate 0.5 --abandon-rate 0.2 --goal-cancel-rate 0.2 `
    --card-delete-rate 0.2 --feed-health-rate 0.5 --scout-disconnect-rate 0.5 `
    --duplicates 0.05 --out-of-order 0.1 --invalid-rate 0.03 --late-rate 0.02
```
