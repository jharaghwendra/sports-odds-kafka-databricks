# Sports Odds Streaming: Kafka → Databricks Lakehouse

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

| Layer | Tables | Purpose |
|---|---|---|
| **Bronze** | `bronze_sports_events` | Append-only Kafka envelope (topic, partition, offset, key) plus raw payload, kept for replay and audit |
| **Silver** | `silver_livegame_events`, `silver_liveodds_events`, `silver_sports_events_quarantine` | Typed, contract-validated, deduplicated events; invalid records quarantined with a reason, never silently dropped |
| **Gold** | `gold_live_fixture_current`, `gold_live_odds_current` | One current row per fixture / selection; immune to duplicates and out-of-order delivery |
| | `gold_live_fixture_history` | Append-only fixture history for audit and replay |
| | `gold_bookmaker_live_metrics`, `gold_pipeline_quality_metrics` | 5-minute bookmaker KPIs and feed-health metrics (volume, validity, duplicates, lateness, latency) |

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
| Deployment | Databricks Asset Bundles, GitHub Actions |
| Serving | Databricks SQL warehouse, AI/BI dashboards |
| Language | Python 3.12, SQL |

## Roadmap

- [x] Architecture, data contracts and Bronze/Silver/Gold table design
- [x] Kafka topics provisioned on Confluent Cloud
- [ ] Synthetic producer: hardened and published (SASL_SSL, deterministic seeds, fault injection)
- [ ] Contract and unit tests + CI
- [ ] Databricks Asset Bundle (dev / prod targets)
- [ ] Bronze ingestion from Kafka
- [ ] Silver validation, deduplication and quarantine
- [ ] Gold current state, history and metrics
- [ ] Orchestrated job with data-quality checks
- [ ] Databricks SQL dashboards (fixture board, odds monitor, feed health)
- [ ] Python reference settlement service (stretch)

## Repository structure

Folders are added as each roadmap item is completed:

```text
.
├── producer/        # synthetic Kafka event producer
├── schemas/         # JSON Schema event contracts + table specifications
├── src/             # Databricks pipeline source
├── resources/       # Asset Bundle job / pipeline definitions
├── tests/           # unit, contract and pipeline tests
└── databricks.yml   # Asset Bundle configuration
```

## Disclaimer

This is an independent portfolio project built on synthetic data. It is not affiliated with any sports data provider or betting operator, and contains no proprietary code, data or credentials.
