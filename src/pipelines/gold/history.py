"""Gold fixture history: every version of every fixture's match state, as an SCD type 2 table.

Runs in the Gold transform pipeline. Reads the 'fixture_updates' view defined in current_state.py,
which holds the Silver live-game events in Gold scope.

Specification: schemas/bronze-silver-gold.md -> gold.live_fixture_history
Decisions:     DD-07 (ordering), DD-14 (clustered by fixture_id), DD-18 (fixture scope)

How it works
------------
AUTO CDC with SCD type 2 keeps one row per VERSION of a fixture. Each row has two extra columns:

    __START_AT  sequence of the event that opened this version
    __END_AT    sequence of the event that closed it; NULL for the version that is still open

The sequence is the DD-07 struct (producer_sequence, last_event_time, source_offset), so __START_AT and
__END_AT are structs of that shape, not plain timestamps.

A new version starts only when the match state changes: status, period, score or teams. An event that only
moves the clock or changes the lineage columns (event id, Kafka position, cluster, updated_at) updates the
open version in place, without a new row. A late event is placed by its sequence, between the versions it belongs to.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

# ---------------------------------------------------------------------------
# Settings. They come from the 'configuration' block in resources/sports_odds_gold.pipeline.yml.
# ---------------------------------------------------------------------------
GOLD_SCHEMA = spark.conf.get("sports.schema.gold")  # e.g. "gold"

FIXTURE_HISTORY_TABLE = GOLD_SCHEMA + ".live_fixture_history"

# Same ordering as the current-state tables (DD-07): compared field by field, left to right.
HISTORY_SEQUENCE = F.struct("producer_sequence", "last_event_time", "source_offset")

# Columns that do NOT start a new version when they change. Everything else (sport, teams, status,
# period, home_score, away_score) is match state and does.
# clock_seconds, producer_sequence and last_event_time change on every event, so they must be in this
# list, otherwise every event would become its own version. They are still updated in the open version.
NOT_TRACKED_COLUMNS = [
    "clock_seconds",
    "last_event_time",
    "producer_sequence",
    "source_event_id",
    "source_topic",
    "source_partition",
    "source_offset",
    "updated_at",
    "source_cluster",
]


dp.create_streaming_table(
    name=FIXTURE_HISTORY_TABLE,
    comment="Every version of every fixture's match state (SCD type 2); the open version has __END_AT NULL.",
    cluster_by=["fixture_id"],
    table_properties={"quality": "gold"},
)

# Example: one fixture receives these events (sequence: status, score):
#   10: live 0-0   20: live 0-0 (only the clock moved)   30: live 1-0   25: live 0-0 (late)
# The history table then holds two versions:
#   status | home_score | __START_AT.producer_sequence | __END_AT.producer_sequence
#   live   | 0          | 10                           | 30
#   live   | 1          | 30                           | NULL   <- open version, same as live_fixture_current
dp.create_auto_cdc_flow(
    target=FIXTURE_HISTORY_TABLE,
    source="fixture_updates",
    keys=["fixture_id"],
    sequence_by=HISTORY_SEQUENCE,
    stored_as_scd_type=2,
    track_history_except_column_list=NOT_TRACKED_COLUMNS,
)
