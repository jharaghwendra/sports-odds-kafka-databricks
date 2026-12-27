"""Gold trading KPIs: market activity in 5-minute windows of event time, by sport and competition.

Runs in the Gold transform pipeline as a materialized view: recomputed from its sources on every update.

Specification: schemas/bronze-silver-gold.md -> gold.bookmaker_live_metrics
Decisions:     DD-10 (fixture dimension), DD-11 (valid activity only), DD-14 (cluster by window_start),
               DD-18 (fixture scope)

Steps
-----
1. Odds events in Gold scope from Silver, each with its 5-minute window.
2. Add sport and competition from gold.live_fixture_current; 'unknown' when the fixture has no live-game event.
3. Mark the latest update of every selection inside each window.
4. Count per window, sport and competition.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

# ---------------------------------------------------------------------------
# Settings. They come from the 'configuration' block in resources/sports_odds_gold.pipeline.yml.
# ---------------------------------------------------------------------------
SILVER_SCHEMA = spark.conf.get("sports.schema.silver")  # e.g. "silver"
GOLD_SCHEMA = spark.conf.get("sports.schema.gold")  # e.g. "gold"
FIXTURE_PREFIX = spark.conf.get("sports.gold.fixture_prefix")  # e.g. "fx-"

BOOKMAKER_METRICS_TABLE = GOLD_SCHEMA + ".bookmaker_live_metrics"
FIXTURE_CURRENT_TABLE = GOLD_SCHEMA + ".live_fixture_current"

WINDOW_LENGTH = "5 minutes"
UNKNOWN = "unknown"


# ---------------------------------------------------------------------------
# Step 1 and 2: odds events with their window, sport and competition
# ---------------------------------------------------------------------------
def odds_events_with_fixture() -> DataFrame:
    """Odds events in Gold scope, with window_start, window_end, sport and competition."""
    odds_df = spark.read.table(SILVER_SCHEMA + ".liveodds_events")

    in_scope = F.col("fixture_id").startswith(FIXTURE_PREFIX)
    odds_df = odds_df.filter(in_scope)

    # A 5-minute window of event time: 14:03:20 falls in [14:00:00, 14:05:00).
    event_window = F.window("provider_event_time", WINDOW_LENGTH)
    odds_df = odds_df.withColumn("event_window", event_window)
    odds_df = odds_df.withColumn("window_start", F.col("event_window.start"))
    odds_df = odds_df.withColumn("window_end", F.col("event_window.end"))

    # The fixture dimension (DD-10): one row per fixture, from the Gold current-state table.
    fixtures_df = spark.read.table(FIXTURE_CURRENT_TABLE)
    fixtures_df = fixtures_df.select("fixture_id", "sport", "competition")

    # Left join: odds of a fixture without any valid live-game event are kept, with NULL sport.
    joined_df = odds_df.join(fixtures_df, on="fixture_id", how="left")

    sport_or_unknown = F.coalesce(F.col("sport"), F.lit(UNKNOWN))
    joined_df = joined_df.withColumn("sport", sport_or_unknown)

    competition_or_unknown = F.coalesce(F.col("competition"), F.lit(UNKNOWN))
    joined_df = joined_df.withColumn("competition", competition_or_unknown)

    # Example: one odds event becomes
    #   selection_id                 | is_active | window_start | sport    | competition
    #   fx-20261226T132013-0001-home | true      | 14:00:00     | football | Synthetic Premier Division
    return joined_df


# ---------------------------------------------------------------------------
# Step 3: the latest update of each selection inside each window
# ---------------------------------------------------------------------------
def mark_latest_update(events_df: DataFrame) -> DataFrame:
    """Add is_latest_in_window: true on the newest event of each selection in each window (DD-07 ordering)."""
    newest_first = Window.partitionBy("window_start", "fixture_id", "market_id", "selection_id").orderBy(
        F.col("producer_sequence").desc(),
        F.col("provider_event_time").desc(),
        F.col("source_offset").desc(),
    )
    position = F.row_number().over(newest_first)
    marked_df = events_df.withColumn("position_in_window", position)

    is_latest = F.col("position_in_window") == 1
    marked_df = marked_df.withColumn("is_latest_in_window", is_latest)

    # Example: a selection with two updates in one window (sequence 42 active, sequence 46 suspended):
    #   producer_sequence | is_active | is_latest_in_window
    #   46                | false     | true    <- counted as suspended
    #   42                | true      | false
    return marked_df


# ---------------------------------------------------------------------------
# Step 4: the KPIs
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=BOOKMAKER_METRICS_TABLE,
    comment="Trading KPIs in 5-minute windows of event time, by sport and competition (valid activity only).",
    cluster_by=["window_start"],
    table_properties={"quality": "gold"},
)
def bookmaker_live_metrics() -> DataFrame:
    events_df = odds_events_with_fixture()
    events_df = mark_latest_update(events_df)

    # Fixture or market IDs only where the selection is active, NULL otherwise. count_distinct skips NULLs.
    active_fixture = F.when(F.col("is_active"), F.col("fixture_id"))
    active_market = F.when(F.col("is_active"), F.col("market_id"))

    latest_and_active = F.col("is_latest_in_window") & F.col("is_active")
    latest_and_suspended = F.col("is_latest_in_window") & ~F.col("is_active")

    metrics_df = events_df.groupBy("window_start", "window_end", "sport", "competition").agg(
        F.count_distinct(active_fixture).alias("active_fixtures"),
        F.count_distinct(active_market).alias("active_markets"),
        F.count_if(latest_and_active).alias("active_selections"),
        F.count_if(latest_and_suspended).alias("suspended_selections"),
        F.count(F.lit(1)).alias("odds_updates"),
    )
    metrics_df = metrics_df.withColumn("calculated_at", F.current_timestamp())

    # Example: one row per window, sport and competition:
    #   window_start | sport    | active_fixtures | active_selections | suspended_selections | odds_updates
    #   14:00:00     | football | 4               | 12                | 0                    | 12
    return metrics_df
