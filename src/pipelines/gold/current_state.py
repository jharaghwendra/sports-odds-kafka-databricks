"""Gold current state: one row per fixture and one row per odds selection, always the newest valid event.

Runs in the Gold transform pipeline; reads the Silver event tables, owned by the Silver transform pipeline,
as streams (DD-16).

Specification: schemas/bronze-silver-gold.md -> gold.live_fixture_current, gold.live_odds_current
Decisions:     DD-07 (ordering), DD-08 (suspended prices), DD-17 (source_cluster), DD-18 (fixture scope)

How it works
------------
AUTO CDC (SCD type 1) keeps one row per key. For every incoming event it compares the event's sequence
with the sequence of the row already stored, and only a HIGHER sequence replaces the row. So a late,
reordered or re-sent event can never move the current state backwards, whatever order it arrives in.

    sequence = (producer_sequence, provider_event_time, source_offset)   <- DD-07, compared left to right

Steps
-----
1. fixture_updates / odds_updates  -> temporary views: Silver events in Gold scope, renamed to Gold columns
2. live_fixture_current            -> AUTO CDC flow keyed on fixture_id
3. live_odds_current               -> AUTO CDC flow keyed on (fixture_id, market_id, selection_id)
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

# ---------------------------------------------------------------------------
# Settings. They come from the 'configuration' block in resources/sports_odds_gold.pipeline.yml.
# ---------------------------------------------------------------------------
SILVER_SCHEMA = spark.conf.get("sports.schema.silver")  # e.g. "silver"
GOLD_SCHEMA = spark.conf.get("sports.schema.gold")  # e.g. "gold"
FIXTURE_PREFIX = spark.conf.get("sports.gold.fixture_prefix")  # e.g. "fx-"

FIXTURE_CURRENT_TABLE = GOLD_SCHEMA + ".live_fixture_current"
ODDS_CURRENT_TABLE = GOLD_SCHEMA + ".live_odds_current"

# The newest event wins, compared field by field from left to right (DD-07).
# All events of a fixture share one Kafka partition, so the offset is a valid final tie-break.
CURRENT_STATE_SEQUENCE = F.struct("producer_sequence", "last_event_time", "source_offset")

# Columns of each table, in table order (the spec order).
FIXTURE_CURRENT_COLUMNS = [
    "fixture_id",
    "sport",
    "competition",
    "home_team",
    "away_team",
    "status",
    "period",
    "clock_seconds",
    "home_score",
    "away_score",
    "last_event_time",
    "producer_sequence",
    "source_event_id",
    "source_topic",
    "source_partition",
    "source_offset",
    "updated_at",
    "source_cluster",
]

ODDS_CURRENT_COLUMNS = [
    "fixture_id",
    "market_id",
    "selection_id",
    "market_type",
    "selection_name",
    "decimal_price",
    "is_active",
    "suspension_reason",
    "last_event_time",
    "producer_sequence",
    "source_event_id",
    "source_topic",
    "source_partition",
    "source_offset",
    "updated_at",
    "source_cluster",
]


# ---------------------------------------------------------------------------
# Step 1: Silver events in Gold scope, with Gold column names
# ---------------------------------------------------------------------------
def events_in_scope(silver_table: str, gold_columns: list) -> DataFrame:
    """Read a Silver event table as a stream, keep only Gold-scope fixtures, and rename to Gold columns."""
    silver_df = spark.readStream.table(SILVER_SCHEMA + "." + silver_table)

    # Only fixtures with the unique IDs of Phase 5 and later (DD-18). Older test runs reused
    # 'fixture-0001' for different matches, which would mix several matches into one current row.
    in_scope = F.col("fixture_id").startswith(FIXTURE_PREFIX)
    scoped_df = silver_df.filter(in_scope)

    # Silver name -> Gold name.
    scoped_df = scoped_df.withColumnRenamed("event_id", "source_event_id")
    scoped_df = scoped_df.withColumnRenamed("provider_event_time", "last_event_time")

    # When this row was written to Gold.
    scoped_df = scoped_df.withColumn("updated_at", F.current_timestamp())

    updates_df = scoped_df.select(gold_columns)

    # Example: events_in_scope("livegame_events", FIXTURE_CURRENT_COLUMNS) returns, for one fixture:
    #   fixture_id              | status | home_score | producer_sequence | last_event_time     | source_offset
    #   fx-20261226T132013-0001 | live   | 0          | 41                | 2026-12-26 14:00:13 | 120
    #   fx-20261226T132013-0001 | live   | 1          | 45                | 2026-12-26 14:05:13 | 133
    #   (rows with fixture_id 'fixture-0001' from the old test runs are filtered out)
    return updates_df


@dp.temporary_view(
    name="fixture_updates",
    comment="Valid live-game events in Gold scope, with Gold column names.",
)
def fixture_updates() -> DataFrame:
    return events_in_scope("livegame_events", FIXTURE_CURRENT_COLUMNS)


@dp.temporary_view(
    name="odds_updates",
    comment="Valid live-odds events in Gold scope, with Gold column names.",
)
def odds_updates() -> DataFrame:
    return events_in_scope("liveodds_events", ODDS_CURRENT_COLUMNS)


# ---------------------------------------------------------------------------
# Step 2: current state per fixture
# ---------------------------------------------------------------------------
dp.create_streaming_table(
    name=FIXTURE_CURRENT_TABLE,
    comment="Latest valid state of every fixture; late or duplicate events never move it backwards (DD-07).",
    table_properties={"quality": "gold"},
)

# Example: for fixture fx-...-0001 the events arrive with sequences 41, 45, then 43 (late).
#   41 -> row inserted; 45 -> row replaced (45 > 41); 43 -> ignored (43 < 45). The row keeps sequence 45.
dp.create_auto_cdc_flow(
    target=FIXTURE_CURRENT_TABLE,
    source="fixture_updates",
    keys=["fixture_id"],
    sequence_by=CURRENT_STATE_SEQUENCE,
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------------------
# Step 3: current price per fixture, market and selection
# ---------------------------------------------------------------------------
dp.create_streaming_table(
    name=ODDS_CURRENT_TABLE,
    comment="Latest valid price of every selection; a suspended selection keeps its last price (DD-07, DD-08).",
    table_properties={"quality": "gold"},
)

# Example: selection fx-...-0001-home gets prices 2.10 (sequence 42), then 1.85 (sequence 46).
#   The row ends with decimal_price 1.85 and producer_sequence 46.
dp.create_auto_cdc_flow(
    target=ODDS_CURRENT_TABLE,
    source="odds_updates",
    keys=["fixture_id", "market_id", "selection_id"],
    sequence_by=CURRENT_STATE_SEQUENCE,
    stored_as_scd_type=1,
)
