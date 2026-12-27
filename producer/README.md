# Producer: command-line reference

Simulates football matches and produces **live-game** and **live-odds** events that follow the contracts in
[`../schemas/`](../schemas/). The producer can print them, send them to the cloud Kafka cluster (Aiven), or send them to a local Kafka broker.

```powershell
python -m producer [options]
python -m producer --help
```

Prerequisites: virtual environment active, project installed with `python -m pip install -e ".[dev]"`, and
`.env` filled in (only needed for the cloud cluster; see [`../.env.example`](../.env.example)).

## Run modes

| Mode | Command | Needs |
|---|---|---|
| Dry run: print events, send nothing | `python -m producer --dry-run` | Nothing |
| Cloud cluster, Aiven (default) | `python -m producer` | `.env` with bootstrap, username, password and CA file path |
| Local Kafka | `python -m producer --local` | `docker compose -f infra/docker-compose.kafka.yml up -d` |

## Options at a glance

| Option | Type | Default | Purpose |
|---|---|---|---|
| `--fixtures` | integer ≥ 1 | `4` | Number of matches simulated in parallel |
| `--steps` | integer ≥ 1 | `21` | Simulation steps of 5 match-minutes; 21 = one full match |
| `--seed` | integer | random | Makes goals, prices, event IDs and faults repeatable |
| `--start-time` | ISO-8601 UTC | matches end "now" | Event time of the first step |
| `--fixture-prefix` | text | `fx-<start time>` | Start of every fixture ID; unique per run by default (DD-18) |
| `--duplicates` | rate 0–1 | `0` | Share of records sent twice |
| `--out-of-order` | rate 0–1 | `0` | Share of records swapped with a nearby record |
| `--invalid-rate` | rate 0–1 | `0` | Share of records broken so they fail the contract |
| `--late-rate` | rate 0–1 | `0` | Share of records held back and sent late |
| `--interval-ms` | integer ≥ 0 | `0` | Pause between messages, to mimic a live feed |
| `--livegame-topic` | text | `sports.livegame.v1` | Topic for live-game events |
| `--liveodds-topic` | text | `sports.liveodds.v1` | Topic for live-odds events |
| `--local` | flag | off | Use local Kafka (`localhost:9092`, no credentials) |
| `--dry-run` | flag | off | Print events as JSON lines instead of sending them |
| `--timeout` | seconds | `30` | How long to wait for Kafka metadata and delivery |

**Records per run** = `fixtures × steps × 4` (1 live-game + 3 live-odds per fixture per step), plus any duplicates.
For example, the default 4 fixtures × 21 steps × 4 = **336 records**.

---

## Options in detail

### `--fixtures`: how many matches

Each fixture is one match (`fx-20260101T150000-0001`, `fx-20260101T150000-0002`, …) with two synthetic teams.
All fixtures are simulated step by step at the same time, so their events are interleaved, as in a real live feed.

```powershell
python -m producer --dry-run --seed 42 --fixtures 2       # 2 matches -> 168 records
python -m producer --dry-run --seed 42 --fixtures 10      # 10 matches -> 840 records
```

### `--steps`: how much of each match

One step = 5 minutes of match time. The match moves through these steps:

| Step | Status | Period | Clock |
|---|---|---|---|
| 0 | `scheduled` | `pre_match` | 0 |
| 1 | `live` | `first_half` (kick-off) | 0 |
| 2–9 | `live` | `first_half` | 300 … 2400 |
| 10 | `live` | `half_time` | 2700 |
| 11 | `live` | `second_half` | 2700 |
| 12–19 | `live` | `second_half` | 3000 … 5100 |
| 20 | `finished` | `full_time` | 5400 |

```powershell
python -m producer --dry-run --seed 42 --fixtures 1 --steps 5    # first 20 minutes only -> 20 records
python -m producer --dry-run --seed 42 --steps 21                # full matches (default)
```

Fewer than 21 steps leaves matches unfinished, which is useful for testing "live" current state. Once a match
reaches full-time, extra steps produce nothing more for it.

### `--seed`: repeatable runs

Fixes the random generator, so goals, prices, event IDs and injected faults are the same on every run.

```powershell
python -m producer --dry-run --seed 42      # same matches every time
python -m producer --dry-run --seed 7       # different, but also repeatable
python -m producer --dry-run                # different every run
```

### `--start-time`: fixed timestamps

Sets `provider_event_time` of the first step. Each step adds 5 minutes, and each event within a step adds 1 ms.
Without it, the start is chosen so the simulated matches end at the current time.
Use it together with `--seed` for **byte-for-byte identical** output.

```powershell
python -m producer --dry-run --seed 42 --start-time 2026-01-01T15:00:00Z
# first event 15:00:00.000Z; full-time event 16:40:00.080Z
```

### `--fixture-prefix`: fixture IDs

Every fixture ID is `<prefix>-0001`, `<prefix>-0002`, … The default prefix is built from the start time,
`fx-<yyyymmddThhmmss>`, so every run has its own fixtures and Gold never mixes two runs into one current row
(DD-18). Market and selection IDs start with the fixture ID, so they follow it. The same `--start-time` gives the
same IDs, so repeatable runs stay repeatable.

```powershell
python -m producer --dry-run --seed 42 --start-time 2026-01-01T15:00:00Z   # fx-20260101T150000-0001, ...
python -m producer --dry-run --seed 42 --fixture-prefix fx-demo            # fx-demo-0001, ...
```

Gold reads only fixtures whose ID starts with the bundle variable `gold_fixture_prefix` (default `fx-`), so a
custom prefix must start with `fx-` to appear in Gold.

### `--duplicates`: exact re-sends

Sends some records twice with the **same `event_id`**, straight after the original. The pipeline must deduplicate them.

```powershell
python -m producer --dry-run --seed 42 --duplicates 0.1     # ~10% of records duplicated
```

### `--out-of-order`: swapped records

Swaps some records with a record up to 4 positions away. The pipeline must keep current state at the highest
`producer_sequence` and must not let an older event overwrite a newer one.

```powershell
python -m producer --dry-run --seed 42 --out-of-order 0.2
```

### `--invalid-rate`: contract violations

Breaks some records in one of six ways. The pipeline must quarantine them with a reason:

| Fault | Applies to | What is wrong |
|---|---|---|
| `missing_fixture_id` | both | Business key removed |
| `wrong_schema_version` | both | `schema_version` = `0.9` |
| `invalid_json` | both | Message text cut in half, so it can't be parsed |
| `negative_clock` | live-game | `clock_seconds` = -60 |
| `unknown_status` | live-game | `status` = `unknown` |
| `non_positive_price` | live-odds | `decimal_price` = 0.0 |

```powershell
python -m producer --dry-run --seed 42 --invalid-rate 0.05
```

### `--late-rate`: late arrivals

Holds some records back and sends them 3 steps later, i.e. 15 minutes of event time, which is beyond the
pipeline's 10-minute lateness threshold. The pipeline must keep them, count them as late, and never regress
current state (see DD-06 and DD-12 in [`../docs/design-decisions.md`](../docs/design-decisions.md)).

```powershell
python -m producer --dry-run --seed 42 --late-rate 0.05
```

### `--interval-ms`: live-feed pacing

Waits between messages, so events arrive over time instead of all at once. This is useful when watching the
pipeline or dashboard update.

```powershell
python -m producer --seed 42 --interval-ms 500       # one message every 0.5 s (336 records ≈ 3 min)
```

### `--livegame-topic` / `--liveodds-topic`: target topics

Override the topic names. The defaults come from `KAFKA_LIVEGAME_TOPIC` / `KAFKA_LIVEODDS_TOPIC` in `.env`,
then fall back to `sports.livegame.v1` / `sports.liveodds.v1`.

```powershell
# Smoke test without touching the real topics
python -m producer --seed 42 --fixtures 1 --steps 3 --livegame-topic connectivity.test --liveodds-topic connectivity.test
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
python -m producer --dry-run --seed 42 --fixtures 1 --steps 2
python -m producer --dry-run --seed 42 | Out-File -Encoding utf8 events.jsonl     # save to a file
```

Output line format:

```json
{"topic":"sports.livegame.v1","key":"fx-20261226T143000-0001","value":{ "...event payload..." },"faults":[]}
```

`value` is plain text for `invalid_json` records. `faults` lists any injected faults.

> In Windows PowerShell 5.1, use `Out-File -Encoding utf8` rather than `>`. Plain `>` writes UTF-16, which
> most JSON tools can't read. PowerShell 5.1 also shows the stderr summary in red; that isn't an error.

### `--timeout`: waiting for Kafka

The number of seconds to wait for cluster metadata (the login check) and for every delivery receipt at the end.

```powershell
python -m producer --seed 42 --timeout 60
```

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
| Key | `fixture_id`, so all events of a match go to the same partition, in order |
| Value | JSON payload per [`livegame-event.schema.json`](../schemas/livegame-event.schema.json) / [`liveodds-event.schema.json`](../schemas/liveodds-event.schema.json) |
| Header `synthetic-fault` | Comma-separated injected faults, e.g. `invalid_json,duplicate`. Only present on faulted records. |

## Run summary and exit codes

Every run prints a summary to stderr:

```text
Records: 350 (livegame: 87 -> sports.livegame.v1, liveodds: 263 -> sports.liveodds.v1)
Faults:  invalid=9 {'invalid_json': 5, 'wrong_schema_version': 3, 'missing_fixture_id': 1}, duplicates=14, late=6, reordered=35
[OK] Connected to the Kafka cluster; topics found. Publishing 350 records...
[OK] Delivered 350 of 350 records.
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

# Clean load of four full matches into the cloud cluster
python -m producer --seed 42

# Pipeline stress test: every fault type at once
python -m producer --seed 42 --fixtures 8 --duplicates 0.05 --out-of-order 0.1 --invalid-rate 0.03 --late-rate 0.02

# Slow live feed for a dashboard demo (no seed = fresh matches)
python -m producer --fixtures 4 --interval-ms 300

# Smoke test against the connectivity topic
python -m producer --seed 42 --fixtures 1 --steps 3 --livegame-topic connectivity.test --liveodds-topic connectivity.test
```
