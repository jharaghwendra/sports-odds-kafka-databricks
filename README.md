# Sports Odds Streaming: Kafka → Databricks Lakehouse

[![CI](https://github.com/jharaghwendra/sports-odds-kafka-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/jharaghwendra/sports-odds-kafka-databricks/actions/workflows/ci.yml)

A near-real-time data platform for **sports live-betting data**. Live match events and live odds are streamed through **Apache Kafka (Confluent Cloud)** and processed with **Databricks Lakeflow Declarative Pipelines** into a **Delta Lake Bronze / Silver / Gold** medallion architecture on **Unity Catalog**. The project is deployed as code with **Databricks Asset Bundles** and **GitHub Actions**.

> 🚧 **Status: in progress.** This is a portfolio project. See the [roadmap](#roadmap) for what is built and what is planned.
> All data is **synthetic**: no real provider feeds, payloads or credentials are used.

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
| | `gold.live_fixture_history` | Append-only fixture history for audit and replay |
| | `gold.bookmaker_live_metrics` | 5-minute trading KPIs by sport and competition |
| | `gold.pipeline_quality_metrics`, `gold.kafka_partition_progress` | Feed health: volume, validity, duplicates, lateness, latency, consumed offsets |

Column-level specs: [`schemas/bronze-silver-gold.md`](schemas/bronze-silver-gold.md).
Design rationale: [`docs/design-decisions.md`](docs/design-decisions.md).

## Key engineering concerns

- **Ordering:** the Kafka key is `fixture_id`, so all events for a match land in the same partition in order. Gold current state is sequenced by `producer_sequence → provider_event_time → Kafka offset`, so late or duplicate events can never move it backwards.
- **Data contracts:** versioned JSON Schemas (`schema_version`) enforced as pipeline expectations, with a dedicated quarantine table.
- **Replayability:** immutable Bronze, Kafka retention and checkpoints managed together.
- **Lineage:** every Gold row can be traced back to its Kafka topic, partition, offset and event ID.
- **Testing:** a synthetic producer injects duplicates, out-of-order and malformed events at configurable rates to prove the guarantees above.

## Tech stack

| Area | Technology |
|---|---|
| Streaming | Apache Kafka on Confluent Cloud (SASL_SSL) |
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
Copy-Item .env.example .env        # then fill in your Confluent Cloud bootstrap, API key and secret
```

```powershell
# Print events as JSON lines (no Kafka needed)
python -m producer --dry-run --seed 42 --fixtures 2

# Publish four full matches to Confluent Cloud
python -m producer --seed 42

# Publish with data-quality faults to exercise the pipeline
python -m producer --seed 42 --duplicates 0.05 --out-of-order 0.1 --invalid-rate 0.03 --late-rate 0.02

# Local Kafka instead of Confluent Cloud (Docker)
docker compose -f infra/docker-compose.kafka.yml up -d
python -m producer --local --seed 42
```

Every option, with examples, is documented in the **[producer CLI reference](producer/README.md)**.

### What the producer simulates

- **Full football matches** in 5-minute steps: pre-match → kick-off → first half → half-time → second half → full-time. Goals are random.
- **Live odds** for the home/draw/away market, with a 5% bookmaker margin. Prices react to the score and the time remaining. The market is suspended when a goal is scored and closed at full-time.
- **Ordering guarantees:** the Kafka key is `fixture_id`, and `producer_sequence` increases by one for every event of a fixture.
- **Reliable delivery:** `acks=all`, idempotent producer, murmur2 partitioning (compatible with the Java client), and a delivery confirmation checked for every message.
- **Reproducible runs:** the same `--seed` and `--start-time` produce identical events, including event IDs.

### Fault injection

| Option | Fault | What the pipeline must do |
|---|---|---|
| `--invalid-rate` | missing `fixture_id`, wrong `schema_version`, truncated JSON, negative clock, unknown status, non-positive price | Quarantine with a reason |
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
| `tests/contract/` | Every generated event validates against `schemas/*.json`; every injected invalid record is rejected |
| `tests/unit/test_simulator.py` | Match flow, Kafka key, per-fixture sequence and event-time ordering, bookmaker margin, suspension on goals, reproducibility |
| `tests/unit/test_faults.py` | Each fault type with controlled randomness: invalid, duplicate, late, reordered |
| `tests/unit/test_kafka_publisher.py` | Confluent vs local settings, reliability settings, delivery receipts |
| `tests/unit/test_cli.py` | Option validation, dry-run output, exit codes, using a fake publisher |

## Deploy to Databricks

The pipeline and its schemas are deployed with a **Databricks Asset Bundle** ([`databricks.yml`](databricks.yml),
[`resources/`](resources/)). The pipeline is serverless and triggered: each update reads what is new in Kafka,
then stops.

**One-time setup**

1. Install the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) and log in:
   `databricks auth login --host <workspace-url> --profile <profile>`.
2. Create the catalog `sports_odds_dev` in Catalog Explorer, using **Default Storage**. The catalog is a
   prerequisite and is not managed by the bundle: on Databricks Free Edition, catalogs on Default Storage can
   only be created in the UI.
3. Store the Kafka connection in a secret scope (the CLI prompts for each value, so nothing lands in shell
   history):

   ```powershell
   databricks secrets create-scope sports-kafka --profile <profile>
   databricks secrets put-secret sports-kafka bootstrap  --profile <profile>
   databricks secrets put-secret sports-kafka api_key    --profile <profile>
   databricks secrets put-secret sports-kafka api_secret --profile <profile>
   ```

**Deploy and run**

```powershell
databricks bundle validate -t dev --profile <profile>
databricks bundle deploy   -t dev --profile <profile>   # creates bronze/silver/gold/ops schemas + the pipeline
databricks bundle run sports_odds_pipeline -t dev --profile <profile>
```

| Target | Catalog | Pipeline | Notes |
|---|---|---|---|
| `dev` (default) | `sports_odds_dev` | `sports_odds_pipeline_dev` | Development pipeline settings |
| `prod` | `sports_odds_prod` | `sports_odds_pipeline_prod` | Production mode |

Both targets use the same schema and table names, so `sports_odds_dev.bronze.sports_events` and
`sports_odds_prod.bronze.sports_events` have the same structure. The pipeline publishes its event log to
`ops.pipeline_event_log`, which holds run history, data-quality results and Kafka progress.

**Bronze** (`bronze.sports_events`, [`src/pipelines/bronze.py`](src/pipelines/bronze.py)) reads both topics
into one append-only table:
- It keeps the Kafka position, key, headers and raw value of every record, including malformed ones.
- It marks each record `parsed` or `invalid_json`, and extracts a few fields best-effort.
- Warn-only expectations (`valid_json`, `has_event_key`, `has_event_id`, `known_event_type`) count problems
  without dropping rows. Contract rules and quarantine are Silver's job.
- Full refresh is disabled, so Bronze can't be truncated (Kafka keeps data for 7 days only).

## Roadmap

- [x] Architecture, data contracts and Bronze/Silver/Gold table design
- [x] Kafka topics provisioned on Confluent Cloud
- [x] Connectivity validated: Confluent Cloud → Databricks serverless
- [x] Synthetic producer: realistic match simulation, reliable delivery, reproducible seeds, fault injection
- [x] Contract and unit tests (pytest)
- [x] CI with GitHub Actions (lint, format, tests on Python 3.10 and 3.12)
- [x] Databricks Asset Bundle (dev / prod targets)
- [x] Bronze ingestion from Kafka (verified end to end: every record and every injected fault reconciled)
- [ ] Silver validation, deduplication and quarantine
- [ ] Gold current state, history and metrics
- [ ] Orchestrated job with data-quality checks
- [ ] Databricks SQL dashboards (fixture board, odds monitor, feed health)
- [ ] Python reference settlement service (stretch)

## Repository structure

Folders are added as each roadmap item is completed:

```text
.
├── producer/        # synthetic Kafka event producer (python -m producer)
├── schemas/         # JSON Schema event contracts + table specifications
├── docs/            # design decisions
├── infra/           # local Kafka (Docker Compose)
├── tools/           # operational utilities (connectivity check)
├── notebooks/       # Databricks notebooks
├── src/pipelines/   # Lakeflow pipeline source (bronze.py)
├── resources/       # Asset Bundle resources: schemas and pipeline
├── tests/           # unit and contract tests (pytest)
└── databricks.yml   # Asset Bundle configuration (dev / prod targets)
```

## Disclaimer

This is an independent portfolio project built on synthetic data. It is not affiliated with any sports data provider or betting operator, and contains no proprietary code, data or credentials.
