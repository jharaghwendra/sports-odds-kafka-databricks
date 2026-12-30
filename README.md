# Sports Odds Streaming: Kafka → Databricks Lakehouse

[![CI](https://github.com/jharaghwendra/sports-odds-kafka-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/jharaghwendra/sports-odds-kafka-databricks/actions/workflows/ci.yml)

A near-real-time data platform for **sports live-betting data**. Live match events and live odds are streamed through **Apache Kafka (Aiven for Apache Kafka)** and processed with **Databricks Lakeflow Declarative Pipelines** into a **Delta Lake Bronze / Silver / Gold** medallion architecture on **Unity Catalog**. The project is deployed as code with **Databricks Asset Bundles** and **GitHub Actions**.

> 🚧 **Status: in progress.** This is a portfolio project. See the [roadmap](#roadmap) for what is built and what is planned.
> All data is **synthetic**: no real provider feeds, payloads or credentials are used.

**The setting.** In a typical bookmaker, an in-house feed-handler service consumes a sports data provider. It writes
the operational database, where match administration, wintip setting and settlement happen, and publishes the
processed match and odds data to internal Kafka topics. This project builds the analytics side: it reads those
topics into a Databricks lakehouse for BI and reporting. A synthetic producer stands in for the feed handler's
Kafka output (DD-21).

---

## Architecture

```mermaid
flowchart LR
    SRC["Synthetic event producer<br/>(stands in for an upstream<br/>feed-handler service)"]
    LG["Kafka topic<br/>sports.livegame.v1"]
    LO["Kafka topic<br/>sports.liveodds.v1"]
    B["Bronze<br/>raw events + Kafka lineage"]
    S["Silver<br/>validated, deduplicated events"]
    Q["Quarantine<br/>invalid events + reason"]
    G["Gold<br/>current state · history · metrics"]
    BI["Databricks SQL<br/>dashboards"]

    SRC --> LG
    SRC --> LO
    LG --> B
    LO --> B
    B --> S
    B --> Q
    S --> G
    G --> BI
```

Tables live in one Unity Catalog catalog per environment (`sports_odds_dev`, `sports_odds_prod`), with one schema
per layer:

| Layer | Tables | Purpose |
|---|---|---|
| **Bronze** | `bronze.sports_events` | Immutable copy of every Kafka record (topic, partition, offset, key, headers, raw value), kept for replay and audit |
| **Silver** | `silver.livegame_events`, `silver.liveodds_events` | Typed, contract-validated, deduplicated events. Valid rows only. |
| | `silver.sports_events_quarantine` | Every invalid record with its reason codes: never silently dropped |
| **Gold** | `gold.live_fixture_current`, `gold.live_odds_current` | One current row per fixture / selection; immune to duplicates and out-of-order delivery |
| | `gold.live_fixture_history` | Fixture state history as SCD type 2, for audit and replay |
| | `gold.bookmaker_live_metrics` | 5-minute trading KPIs by sport and competition |
| | `gold.pipeline_quality_metrics`, `gold.kafka_partition_progress` | Feed health: volume, validity, duplicates, lateness, latency, consumed offsets |

Column-level specs: [`schemas/bronze-silver-gold.md`](schemas/bronze-silver-gold.md).
Design rationale: [`docs/design-decisions.md`](docs/design-decisions.md).

## Key engineering concerns

- **Ordering:** the Kafka key is `fixture_id`, so all events for a match land in the same partition in order. Gold current state (AUTO CDC, SCD type 1) is sequenced by `producer_sequence → provider_event_time → Kafka offset`, so late or duplicate events can never move it backwards. The same sequence places every version of the fixture history (SCD type 2) in order.
- **Data contracts:** versioned JSON Schemas (`schema_version`) mirrored as Spark `StructType`s and enforced by named Silver rules, with a dedicated quarantine table.
- **Replayability:** immutable Bronze, Kafka retention and checkpoints managed together.
- **Lineage:** every Gold row can be traced back to its Kafka cluster, topic, partition, offset and event ID.
- **Testing:** a synthetic producer injects duplicates, out-of-order and malformed events at configurable rates to prove the guarantees above.

## Tech stack

| Area | Technology |
|---|---|
| Streaming | Apache Kafka on Aiven (SASL_SSL with SCRAM-SHA-256; Confluent Cloud until its trial ended, DD-17) |
| Processing | Databricks Lakeflow Declarative Pipelines, Spark Structured Streaming (serverless) |
| Storage & governance | Delta Lake, Unity Catalog |
| Orchestration | Databricks Jobs |
| Deployment & CI | Databricks Asset Bundles, GitHub Actions |
| Serving | Databricks SQL warehouse, AI/BI dashboards |
| Language | Python 3.12, SQL |

## Quick start: synthetic producer

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
Copy-Item .env.example .env        # then fill in your Kafka bootstrap, username, password and CA file path
```

```powershell
# Print events as JSON lines (no Kafka needed)
python -m producer --dry-run --seed 42 --fixtures 2

# Publish four full matches to the Kafka cluster in .env
python -m producer --seed 42

# Publish with data-quality faults to exercise the pipeline
python -m producer --seed 42 --duplicates 0.05 --out-of-order 0.1 --invalid-rate 0.03 --late-rate 0.02

# Local Kafka instead of the cloud cluster (Docker)
docker compose -f infra/docker-compose.kafka.yml up -d
python -m producer --local --seed 42
```

Every option, with examples, is documented in the **[producer CLI reference](producer/README.md)**.

### What the producer simulates

- **Full football matches, second by second** (contract 2.0, DD-21 and DD-25), shaped like a live match-data feed: a match list, then per match a pre-match full update, a match clock every minute with stoppage time, and random goals, yellow and red cards and corners at realistic rates, and a match stop at the end. Each stage change (half time, second half, full time) sends a full update; everything in between is a delta (what happened in one second), and every update carries a header with stage, clock, bet status, scout connection and coverage.
- **Cup matches** that are level after 90 minutes go to extra time and, if still level, to a penalty shootout.
- **Live odds** for 10 markets (1x2, double chance, draw no bet, totals 1.5/2.5/3.5, both teams to score, half-time 1x2 and total, to qualify), priced with a Poisson goal model and a 5% margin, shaped like a live odds feed: a **pre-match and a live producer** with a handover at kick-off, `odds_change` with only the markets that changed and the match status (score, clock, cards, corners), **bet stops** whose reason often follows later, market statuses from active to deactivated and settled, early settlement of decided markets, **live and confirmed settlements** with void factors, settlement rollbacks after VAR, **bet cancels** with a time window, fixture changes, and an `alive` heartbeat every 10 s per producer.
- **Incidents with IDs, corrections and deletions:** every goal, card, corner, penalty, shootout kick, kick-off, substitution and VAR review has a stable `incident_id`, its match clock and its entry time; the player (and a goal's type and assist) is added later as a correction, and whatever VAR overturns or a card entered by mistake is deleted. Every full update lists all live incidents, in pages of 200.
- **Players and match details:** fixed squads per team sent as a `lineup` (a stable player dimension), substitutions, second yellow cards, penalties awarded and missed, VAR reviews with their decision (only in matches with VAR), added time announced, interruptions with a reason, late kick-offs, and weather, pitch, attendance and kick-off team.
- **Two coverage levels:** half of the matches have deep coverage: attacks, dangerous attacks, shots (on and off target, blocked, woodwork), free kicks, goal kicks, throw-ins, offsides and injuries as incidents, with a pitch position for shots, and possession every minute; the others leave those stats out, so the lakehouse must keep "not covered" apart from 0. The header also says where a match is followed from (venue or TV), its expected latency and whether its coverage is confirmed.
- **Scenarios:** dangerous attacks that stop bets without a goal, a scout that goes offline (its updates arrive late, then a full update), recovery updates, abandoned matches (every open market void), an odds producer outage (no heartbeat, then a full recovery and `snapshot_complete`), wrong prices whose bets are cancelled (sometimes widened to the whole market), and goals the feed learns about late.
- **Live-feed pacing:** `--speed 1` sends in real time, `--speed 10` ten times faster, `0` everything at once.
- **Ordering guarantees:** the Kafka key is `fixture_id` (or the producer for `alive` and `snapshot_complete`), and `producer_sequence` increases by one for every message of a fixture, across both topics.
- **Reliable delivery:** `acks=all`, idempotent producer, murmur2 partitioning (compatible with the Java client), and a delivery confirmation checked for every message.
- **Reproducible runs:** the same `--seed` and `--start-time` produce identical events, including event IDs.

### Fault injection

| Option | Fault | What the pipeline must do |
|---|---|---|
| `--invalid-rate` | missing `fixture_id`, wrong `schema_version`, truncated JSON, negative clock, unknown stage, unknown player position, unknown coverage level, unknown stop reason, unknown odds producer, non-positive price, unknown bet-stop reason, unknown settlement result, unknown void reason, a rollback without markets, unknown fixture change type | Quarantine with a reason |
| `--duplicates` | exact re-send (same `event_id`) | Deduplicate |
| `--late-rate` | event held back 15 minutes of event time (beyond the 10-minute lateness threshold) | Keep it, count it as late, never regress current state |
| `--out-of-order` | event swapped with a nearby event | Keep current state at the highest sequence |

Injected faults are recorded in the Kafka header `synthetic-fault` (never in the payload). Tests can then compare what was injected with what the pipeline detected.

## Testing

```powershell
python -m pytest            # full suite, no Kafka or network needed
python -m ruff check .      # lint
```

| Suite | Covers |
|---|---|
| `tests/contract/test_event_contracts.py` | Every generated message, with every scenario switched on, validates against the contract 2.0 schemas; every injected invalid record is rejected |
| `tests/contract/test_v2_contracts.py` | Contract 2.0: every example in `schemas/examples/v2/` (43) passes, 120 broken copies fail |
| `tests/unit/test_simulator.py` | Match flow and stages, clock per minute, odds every 5–15 s with only changed markets, the producer handover, pre-match drift, `match_status` against the live-game feed, bet stop before every goal and reasons sent later, prices and margin, live, early and confirmed settlements against the score, rollbacks, `alive` every 10 s, producer outage and recovery, wrong prices and late goals with their cancels, extra time and penalties, match list and match stop, header and bet status, late kick-off, paged full updates, incidents (every full update equals the replay of the deltas before it), corrections and deletions, scout disconnect, scenarios, ordering, reproducibility |
| `tests/unit/test_match_details.py` | Lineups and players (every player joins the lineup), substitutions, goal type and assist, VAR reviews and decisions, penalties, second yellows, shootout kicks, added time, interruptions, match context, kick-offs, VAR availability, coverage header, deep events with pitch positions and their stats vs basic coverage |
| `tests/unit/test_players.py` | Squads (stable per team), players on the pitch, substitutions, send-offs, shootout takers |
| `tests/unit/test_markets.py` | Settlement rules per market, the Poisson score table, prices and margin |
| `tests/unit/test_faults.py` | Each fault type with controlled randomness: invalid (per message type), duplicate, late, reordered |
| `tests/unit/test_kafka_publisher.py` | Cloud (SASL, mechanism, CA file) vs local settings, reliability settings, delivery receipts |
| `tests/unit/test_cli.py` | Option validation, pacing with `--speed`, dry-run output, exit codes, using a fake publisher |
| `tests/unit/test_event_schemas.py` | Silver `StructType`s match the JSON Schemas: fields, required fields, types (no Spark session needed) |
| `tests/unit/test_rules.py` | Contract 1.0 Silver rules (replaced in 8c): all 12 reason codes in DD-05 order; generated SQL |

## Deploy to Databricks

> **Being rebuilt (Phase 8).** This section describes the Lakeflow version of Phases 3 to 7. It was removed for
> a fresh start on contract 2.0 (DD-23) and is being rebuilt as Spark Structured Streaming jobs (DD-24). The
> section is rewritten when the new jobs are deployed.

The pipelines and their schemas are deployed with a **Databricks Asset Bundle** ([`databricks.yml`](databricks.yml),
[`resources/`](resources/)). There is one serverless, triggered pipeline per medallion layer (DD-16). Each update
processes what is new in its source, then stops. A Job runs the layers in order.

| Pipeline | Source → tables | Why separate |
|---|---|---|
| **Bronze ingest** (`sports_odds_bronze_ingest_<target>`) | Kafka → `bronze.sports_events` | Raw data keeps landing even when later layers are broken; Kafka keeps only 7 days |
| **Silver transform** (`sports_odds_silver_transform_<target>`) | Bronze → Silver | Keeps processing what Bronze already holds even when Kafka is unreachable |
| **Gold transform** (`sports_odds_gold_transform_<target>`) | Silver → Gold | Small, Gold-only code; its own run status and history |

The **medallion Job** (`sports_odds_medallion_<target>`, [`resources/sports_odds.job.yml`](resources/sports_odds.job.yml))
runs `bronze_ingest → silver_transform → gold_transform → dq_checks`. It has one run at a time, retries and
timeouts per task, failure e-mails to the deploying user, and a paused hourly schedule.
Silver runs even if Bronze ingest fails (`run_if: ALL_DONE`), so an unreachable Kafka never blocks the rest.
Gold runs only after a successful Silver update, so it never builds on a failed one.
`dq_checks` is a SQL task ([`src/dq/dq_checks.sql`](src/dq/dq_checks.sql), DD-19). It runs 9 checks:
- every Kafka record routed exactly once;
- unique event IDs;
- every injected fault quarantined with its reason;
- no Gold row behind its latest event;
- a gap-free history;
- reconciled feed-health windows;
- complete partitions.

Every result goes to `ops.dq_check_results`. The task fails the run, and sends the e-mail, if any check fails.
Inside each pipeline, Lakeflow orders the tables itself; the Job orders only the pipelines.

**One-time setup**

1. Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and log in:
   `databricks auth login --host <workspace-url> --profile <profile>`.
2. Create the catalog `sports_odds_dev` in Catalog Explorer, using **Default Storage**. The catalog is a
   prerequisite and is not managed by the bundle: on Databricks Free Edition, catalogs on Default Storage can
   only be created in the UI.
3. Create the topics `sports.livegame.v1` and `sports.liveodds.v1` on the Kafka cluster (2 partitions on the
   Aiven free plan, 7 days retention, cleanup `delete`).
4. Store the Kafka connection in a secret scope (the CLI prompts for each value, so nothing lands in shell
   history; the CA certificate is piped from its file):

   ```powershell
   databricks secrets create-scope sports-kafka --profile <profile>
   databricks secrets put-secret sports-kafka bootstrap --profile <profile>   # <host>:<SASL port>
   databricks secrets put-secret sports-kafka username  --profile <profile>
   databricks secrets put-secret sports-kafka password  --profile <profile>
   Get-Content -Raw <path>\ca.pem | databricks secrets put-secret sports-kafka ca_pem --profile <profile>
   ```

   [`notebooks/00_kafka_connectivity_check.py`](notebooks/00_kafka_connectivity_check.py) checks the secrets and
   the connection from serverless compute before the pipelines run.

**Deploy and run**

```powershell
databricks bundle validate -t dev --profile <profile>
databricks bundle deploy   -t dev --profile <profile>   # schemas, pipelines, the medallion Job and the dashboard
databricks bundle run sports_odds_medallion -t dev --profile <profile>   # Job: all layers + DQ checks
# Test the failure alert: adds one check that always fails (red run, failure e-mail)
databricks bundle run sports_odds_medallion -t dev --profile <profile> --params dq_force_failure=true
databricks bundle run sports_odds_pipeline  -t dev --profile <profile>   # Bronze ingest only: Kafka  -> Bronze
databricks bundle run sports_odds_silver    -t dev --profile <profile>   # Silver only:        Bronze -> Silver
databricks bundle run sports_odds_gold      -t dev --profile <profile>   # Gold only:          Silver -> Gold
# Rebuild one Gold table from Silver (e.g. after changing its rules); the other tables run a normal update:
databricks bundle run sports_odds_gold      -t dev --profile <profile> --full-refresh table:live_fixture_history
```

| Target | Catalog | Pipelines and Job | Notes |
|---|---|---|---|
| `dev` (default) | `sports_odds_dev` | `sports_odds_bronze_ingest_dev`, `sports_odds_silver_transform_dev`, `sports_odds_gold_transform_dev`, `sports_odds_medallion_dev` | Development pipeline settings, schedules paused |
| `prod` | `sports_odds_prod` | `sports_odds_bronze_ingest_prod`, `sports_odds_silver_transform_prod`, `sports_odds_gold_transform_prod`, `sports_odds_medallion_prod` | Production mode |

Both targets use the same schema and table names, so `sports_odds_dev.bronze.sports_events` and
`sports_odds_prod.bronze.sports_events` have the same structure. Each pipeline publishes its event log to `ops`:
`ops.pipeline_event_log` (Bronze ingest: Kafka progress, Bronze checks), `ops.silver_event_log`
(Silver checks) and `ops.gold_event_log` (Gold). The Bronze ingest pipeline has `prevent_destroy`: deleting it
would drop Bronze, the only durable copy of the Kafka data. Its bundle resource key is still `sports_odds_pipeline`, because renaming a key
would re-create the pipeline.

**Bronze** (`bronze.sports_events`, [`src/pipelines/bronze/bronze.py`](src/pipelines/bronze/bronze.py)) reads both topics
into one append-only table:
- It keeps the Kafka cluster, position, key, headers and raw value of every record, including malformed ones.
- Each Kafka cluster has its own append flow and checkpoint. The flow `kafka_aiven` reads Aiven; the 511
  records read from Confluent Cloud in Phase 3 stay in the table with `kafka_cluster` = NULL (DD-17).
- It marks each record `parsed` or `invalid_json`, and extracts a few fields best-effort.
- Warn-only expectations (`valid_json`, `has_event_key`, `has_event_id`, `known_event_type`) count problems
  without dropping rows. Contract rules and quarantine are Silver's job.
- Full refresh is disabled, so Bronze can't be truncated (Kafka keeps data for 7 days only).

**Silver** ([`src/pipelines/silver/silver.py`](src/pipelines/silver/silver.py)) routes every Bronze record to exactly one
table:
- `silver.livegame_events` or `silver.liveodds_events`: valid records, typed and deduplicated on `event_id`.
- `silver.sports_events_quarantine`: every invalid record, with all the reason codes it failed and the first one.

The payload `StructType`s and the 12 rules live in [`src/lakehouse/`](src/lakehouse/) and are
unit-tested against the JSON Schemas. A record that breaks a rule is never dropped and never fails the stream.

**Gold** ([`src/pipelines/gold/`](src/pipelines/gold/)) serves the matches and the feed health:
- `live_fixture_current` and `live_odds_current` ([`current_state.py`](src/pipelines/gold/current_state.py)):
  AUTO CDC flows, SCD type 1. A row changes only for an event with a higher sequence (DD-07).
- `live_fixture_history` ([`history.py`](src/pipelines/gold/history.py)): AUTO CDC, SCD type 2. A new version
  starts only when the match state changes (status, period, score); the clock updates the open version in place.
- `bookmaker_live_metrics` ([`bookmaker_metrics.py`](src/pipelines/gold/bookmaker_metrics.py)): a materialized
  view of 5-minute trading KPIs, with sport and competition from `live_fixture_current` (DD-10).
- `pipeline_quality_metrics` and `kafka_partition_progress` ([`feed_health.py`](src/pipelines/gold/feed_health.py)):
  materialized views over Bronze, Silver and quarantine, per Kafka cluster. Every window reconciles:
  input = valid + duplicates + quarantined.

The match tables cover fixtures with unique IDs (`fx-…`, DD-18). The feed-health views cover every Bronze record.

## Dashboard

**Sports Odds Live** is an AI/BI dashboard deployed by the bundle
([`src/dashboards/sports_odds_dashboard.lvdash.json`](src/dashboards/sports_odds_dashboard.lvdash.json), DD-20).
It runs on the serverless SQL warehouse:

| Page | Shows | Reads |
|---|---|---|
| **Fixture board** | Fixtures, live / finished, goals; every match now; state history and score progression of a selected match | `live_fixture_current`, `live_fixture_history` |
| **Odds monitor** | Current home / draw / away prices with the bookmaker margin; active vs suspended selections and odds updates per 5 minutes | `live_odds_current`, `bookmaker_live_metrics` |
| **Feed health** | Per Kafka cluster: records in, valid, quarantined, duplicates; records per window; latency p95; partition completeness | `pipeline_quality_metrics`, `kafka_partition_progress` |
| **Data quality** | Every check of the latest Job run; passed / failed checks per run | `ops.dq_check_results` |

The dataset SQL names `schema.table` only, and the bundle sets the catalog per target (`dataset_catalog`), so the
same file serves dev and prod. To change the dashboard, edit it in the UI, then pull the change into the repo:

```powershell
databricks bundle generate dashboard --resource sports_odds_dashboard --force -t dev --profile <profile>
```

## Roadmap

- [x] Architecture, data contracts and Bronze/Silver/Gold table design
- [x] Kafka topics provisioned (Confluent Cloud, then Aiven after the Confluent trial ended)
- [x] Connectivity validated: Kafka → Databricks serverless (Confluent Cloud, then Aiven with SASL/SCRAM + CA)
- [x] Synthetic producer: realistic match simulation, reliable delivery, reproducible seeds, fault injection
- [x] Contract and unit tests (pytest)
- [x] CI with GitHub Actions (lint, format, tests on Python 3.10 and 3.12)
- [x] Databricks Asset Bundle (dev / prod targets)
- [x] Bronze ingestion from Kafka (verified end to end: every record and every injected fault reconciled)
- [x] Silver validation, deduplication and quarantine (verified per Kafka cluster: Confluent 511 = 497 valid +
  7 quarantined + 7 duplicates; Aiven 511 = 499 + 6 + 6)
- [x] Kafka provider moved from Confluent Cloud to Aiven without losing or re-reading Bronze data (DD-17)
- [x] Medallion Job: one pipeline per layer, retries, Silver runs even when Kafka ingest fails
- [x] Gold current state (SCD 1), fixture history (SCD 2) and metrics (verified: no current row behind its
  highest-sequence event; history without gaps; every feed-health window reconciles)
- [x] Orchestrated job with data-quality checks (9 SQL checks every run, results in `ops.dq_check_results`,
  failure alert tested with `dq_force_failure`)
- [x] AI/BI dashboard as code: fixture board, odds monitor, feed health and data quality (DD-20)
- [ ] **Feed contract 2.0 on Spark Structured Streaming** (Phase 8, DD-21 to DD-25): match list, full and
  delta match updates with a header, match stop, 10 markets, bet stops and settlements, extra time and penalties
  - [x] 8a: contracts, examples, contract tests and design decisions; fresh start (all tables and topics
    emptied, DD-23)
  - [x] 8b: producer emits contract 2.0: second-by-second matches, extra time and penalties, incidents with
    corrections and deletions, scout disconnects, `--speed` pacing; lineups, substitutions, VAR, penalties,
    interruptions, added time and deep-coverage team stats
  - [x] 8b-4: live-game topic shaped like a live match-data feed: match list, full / delta / correction updates
    with a header, match stop, deep-coverage open-play events with pitch positions, late kick-offs, VAR
    availability
  - [x] 8b-3: odds topic shaped like a live odds feed: pre-match and live producers with a handover,
    changed-only odds with match status, live and confirmed settlements, rollbacks, bet cancels, fixture changes,
    `alive` and recovery after a producer outage
  - [ ] 8c-0: spike on serverless: `AvailableNow`, Volume checkpoint, Kafka SASL, `foreachBatch` + `MERGE`
  - [ ] 8c: Bronze and Silver as Structured Streaming jobs; deltas merged into complete match states
  - [ ] 8d: Gold for BI and the trading desk: match incidents, market availability, settlement results
  - [ ] 8e: data-quality checks and dashboard for 2.0
  - [ ] 8f (optional): the same processing code on open-source Spark + Delta with the local Kafka, Spark tests in CI
- [ ] Gold wave 2: odds movement, settlement reconciliation, daily match KPIs

## Repository structure

Folders are added as each roadmap item is completed:

```text
.
├── producer/        # synthetic Kafka event producer (python -m producer)
├── schemas/         # JSON Schema event contracts (1.0, 2.0) with examples + table specifications
├── docs/            # design decisions
├── infra/           # local Kafka (Docker Compose)
├── tools/           # operational utilities (connectivity check)
├── notebooks/       # Databricks notebooks
├── src/pipelines/   # Lakeflow pipeline source, one folder per layer: bronze/, silver/, gold/
├── src/lakehouse/   # event schemas (StructType) and validation rules used by the pipelines (unit-tested)
├── src/dq/          # data-quality checks run by the medallion Job (SQL task)
├── src/dashboards/  # AI/BI dashboard definition (.lvdash.json), deployed by the bundle
├── resources/       # Asset Bundle resources: schemas, one pipeline per layer, the medallion Job, the dashboard
├── tests/           # unit and contract tests (pytest)
└── databricks.yml   # Asset Bundle configuration (dev / prod targets)
```

## Disclaimer

This is an independent portfolio project built on synthetic data. It is not affiliated with any sports data provider or betting operator, and contains no proprietary code, data or credentials.
