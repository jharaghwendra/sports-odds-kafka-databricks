"""Gold feed health: data-quality metrics per 5-minute Kafka-time window, and consumed position per partition.

Runs in the Gold transform pipeline as two materialized views, recomputed on every update.
Both cover EVERY Bronze record, from every Kafka cluster: feed health is not limited to the Gold fixture scope.

Specification: schemas/bronze-silver-gold.md -> gold.pipeline_quality_metrics, gold.kafka_partition_progress
Decisions:     DD-11 (quality figures live here), DD-12 (metric definitions), DD-13 (partition progress),
               DD-17 (kafka_cluster)

How each Bronze record is classified
------------------------------------
Every Bronze record ends in exactly one place (DD-04), found by its Kafka position
(cluster, topic, partition, offset):

    in a Silver event table  -> valid
    in quarantine            -> quarantined
    in neither               -> duplicate (removed by Silver deduplication)

So input_events = valid_events + duplicate_events + quarantined_events, per window and topic.
"""

from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.getActiveSession()

# ---------------------------------------------------------------------------
# Settings. They come from the 'configuration' block in resources/sports_odds_gold.pipeline.yml.
# ---------------------------------------------------------------------------
BRONZE_SCHEMA = spark.conf.get("sports.schema.bronze")  # e.g. "bronze"
SILVER_SCHEMA = spark.conf.get("sports.schema.silver")  # e.g. "silver"
GOLD_SCHEMA = spark.conf.get("sports.schema.gold")  # e.g. "gold"

QUALITY_METRICS_TABLE = GOLD_SCHEMA + ".pipeline_quality_metrics"
PARTITION_PROGRESS_TABLE = GOLD_SCHEMA + ".kafka_partition_progress"

WINDOW_LENGTH = "5 minutes"
LATE_AFTER_SECONDS = 600  # DD-12: more than 10 minutes behind the fixture's latest event time

# Stands in for a NULL kafka_cluster (the Confluent records of Phase 3) inside the position key only.
NO_CLUSTER = "<none>"


# ---------------------------------------------------------------------------
# Classify every Bronze record: valid, quarantined or duplicate
# ---------------------------------------------------------------------------
def kafka_position(cluster: str, topic: str, partition: str, offset: str) -> Column:
    """One text key for a Kafka record's position, so Bronze, Silver and quarantine can be joined on it."""
    # A NULL cluster would make the whole key NULL, and NULL never matches in a join, so replace it first.
    cluster_or_none = F.coalesce(F.col(cluster), F.lit(NO_CLUSTER))
    position_key = F.concat_ws("|", cluster_or_none, F.col(topic), F.col(partition), F.col(offset))

    # Example: kafka_position("kafka_cluster", "kafka_topic", "kafka_partition", "kafka_offset") gives
    #   "aiven|sports.liveodds.v1|1|208"     (and "<none>|sports.liveodds.v1|1|208" for a Confluent record)
    return position_key


def valid_positions() -> DataFrame:
    """Kafka positions of all records in the two Silver event tables."""
    livegame_df = spark.read.table(SILVER_SCHEMA + ".livegame_events")
    liveodds_df = spark.read.table(SILVER_SCHEMA + ".liveodds_events")

    livegame_keys_df = livegame_df.select(
        kafka_position("source_cluster", "source_topic", "source_partition", "source_offset").alias("position_key")
    )
    liveodds_keys_df = liveodds_df.select(
        kafka_position("source_cluster", "source_topic", "source_partition", "source_offset").alias("position_key")
    )

    valid_df = livegame_keys_df.unionByName(liveodds_keys_df)
    valid_df = valid_df.withColumn("is_valid", F.lit(True))

    # Example: one row per Silver event: position_key "aiven|sports.livegame.v1|0|57", is_valid true
    return valid_df


def quarantined_positions() -> DataFrame:
    """Kafka positions of all records in quarantine."""
    quarantine_df = spark.read.table(SILVER_SCHEMA + ".sports_events_quarantine")

    quarantined_df = quarantine_df.select(
        kafka_position("kafka_cluster", "kafka_topic", "kafka_partition", "kafka_offset").alias("position_key")
    )
    quarantined_df = quarantined_df.withColumn("is_quarantined", F.lit(True))

    # Example: one row per quarantined record: position_key "aiven|sports.liveodds.v1|1|91", is_quarantined true
    return quarantined_df


def classified_bronze() -> DataFrame:
    """Every Bronze record with is_valid, is_quarantined and is_duplicate (exactly one of them is true)."""
    bronze_df = spark.read.table(BRONZE_SCHEMA + ".sports_events")
    position_key = kafka_position("kafka_cluster", "kafka_topic", "kafka_partition", "kafka_offset")
    bronze_df = bronze_df.withColumn("position_key", position_key)

    classified_df = bronze_df.join(valid_positions(), on="position_key", how="left")
    classified_df = classified_df.join(quarantined_positions(), on="position_key", how="left")

    # The left joins leave NULL where there was no match: turn that into false.
    is_valid = F.coalesce(F.col("is_valid"), F.lit(False))
    classified_df = classified_df.withColumn("is_valid", is_valid)

    is_quarantined = F.coalesce(F.col("is_quarantined"), F.lit(False))
    classified_df = classified_df.withColumn("is_quarantined", is_quarantined)

    is_duplicate = ~F.col("is_valid") & ~F.col("is_quarantined")
    classified_df = classified_df.withColumn("is_duplicate", is_duplicate)

    # Example:
    #   kafka_offset | event_id | is_valid | is_quarantined | is_duplicate
    #   57           | ev-0057  | true     | false          | false
    #   58           | ev-0057  | false    | false          | true     <- re-sent copy, removed by deduplication
    #   59           | NULL     | false    | true           | false    <- missing_event_id
    return classified_df


# ---------------------------------------------------------------------------
# Ordering metrics (DD-12): compare each record with the records before it in the same fixture stream
# ---------------------------------------------------------------------------
def add_ordering_flags(records_df: DataFrame) -> DataFrame:
    """Add is_out_of_order and is_late, comparing each record with the EARLIER records of its fixture."""
    # All records of one fixture, on one cluster and topic, in Kafka offset order. A fixture is always on
    # one partition (it is the message key), so the offset gives the arrival order.
    # rowsBetween(unboundedPreceding, -1) means "every earlier record, but not this one".
    earlier_records = (
        Window.partitionBy("kafka_cluster", "kafka_topic", "fixture_id")
        .orderBy("kafka_partition", "kafka_offset")
        .rowsBetween(Window.unboundedPreceding, -1)
    )

    highest_earlier_sequence = F.max("producer_sequence").over(earlier_records)
    flagged_df = records_df.withColumn("highest_earlier_sequence", highest_earlier_sequence)

    latest_earlier_event_time = F.max("provider_event_time").over(earlier_records)
    flagged_df = flagged_df.withColumn("latest_earlier_event_time", latest_earlier_event_time)

    # NULL (first record of a fixture, or no sequence) compares as NULL; coalesce turns that into false.
    lower_sequence = F.col("producer_sequence") < F.col("highest_earlier_sequence")
    is_out_of_order = F.coalesce(lower_sequence, F.lit(False))
    flagged_df = flagged_df.withColumn("is_out_of_order", is_out_of_order)

    seconds_behind = F.unix_timestamp("latest_earlier_event_time") - F.unix_timestamp("provider_event_time")
    too_far_behind = seconds_behind > LATE_AFTER_SECONDS
    is_late = F.coalesce(too_far_behind, F.lit(False))
    flagged_df = flagged_df.withColumn("is_late", is_late)

    # Example: one fixture's records in offset order:
    #   kafka_offset | producer_sequence | provider_event_time | is_out_of_order | is_late
    #   120          | 41                | 14:40               | false           | false
    #   121          | 45                | 14:45               | false           | false
    #   122          | 13                | 14:10               | true            | true    <- 35 minutes behind 14:45
    return flagged_df


# ---------------------------------------------------------------------------
# gold.pipeline_quality_metrics
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=QUALITY_METRICS_TABLE,
    comment="Feed-health metrics in 5-minute windows of Kafka time, by Kafka cluster and topic (DD-12).",
    cluster_by=["window_start"],
    table_properties={"quality": "gold"},
)
def pipeline_quality_metrics() -> DataFrame:
    records_df = classified_bronze()
    records_df = add_ordering_flags(records_df)

    kafka_window = F.window("kafka_timestamp", WINDOW_LENGTH)
    records_df = records_df.withColumn("kafka_window", kafka_window)
    records_df = records_df.withColumn("window_start", F.col("kafka_window.start"))
    records_df = records_df.withColumn("window_end", F.col("kafka_window.end"))

    # Processing latency: Kafka record time -> Databricks ingestion, in milliseconds.
    latency_micros = F.unix_micros("ingested_at") - F.unix_micros("kafka_timestamp")
    latency_ms = latency_micros.cast("double") / 1000
    records_df = records_df.withColumn("processing_latency_ms", latency_ms)

    is_invalid_json = F.col("parse_status") == "invalid_json"

    metrics_df = records_df.groupBy("window_start", "window_end", "kafka_cluster", "kafka_topic").agg(
        F.count(F.lit(1)).alias("input_events"),
        F.count_if(is_invalid_json).alias("invalid_json_events"),
        F.count_if(F.col("is_valid")).alias("valid_events"),
        F.count_if(F.col("is_duplicate")).alias("duplicate_events"),
        F.count_if(F.col("is_quarantined")).alias("quarantined_events"),
        F.count_if(F.col("is_late")).alias("late_events"),
        F.count_if(F.col("is_out_of_order")).alias("out_of_order_events"),
        F.avg("processing_latency_ms").alias("processing_latency_ms_avg"),
        F.percentile_approx("processing_latency_ms", 0.95).alias("processing_latency_ms_p95"),
        F.max("kafka_timestamp").alias("latest_kafka_timestamp"),
    )
    metrics_df = metrics_df.withColumn("calculated_at", F.current_timestamp())

    # Example: one row per window, cluster and topic:
    #   window_start | kafka_cluster | kafka_topic        | input_events | valid_events | duplicate_events | quarantined
    #   13:20:00     | aiven         | sports.liveodds.v1 | 260          | 252          | 3                | 5
    return metrics_df


# ---------------------------------------------------------------------------
# gold.kafka_partition_progress
# ---------------------------------------------------------------------------
@dp.materialized_view(
    name=PARTITION_PROGRESS_TABLE,
    comment="Latest consumed Kafka position per cluster, topic and partition (DD-13).",
    table_properties={"quality": "gold"},
)
def kafka_partition_progress() -> DataFrame:
    bronze_df = spark.read.table(BRONZE_SCHEMA + ".sports_events")

    progress_df = bronze_df.groupBy("kafka_cluster", "kafka_topic", "kafka_partition").agg(
        F.max("kafka_offset").alias("latest_offset"),
        F.count(F.lit(1)).alias("records_ingested"),
        F.max_by("kafka_timestamp", "kafka_offset").alias("latest_kafka_timestamp"),
        F.max("ingested_at").alias("latest_ingested_at"),
    )

    # Example: one row per cluster, topic and partition:
    #   kafka_cluster | kafka_topic        | kafka_partition | latest_offset | records_ingested
    #   aiven         | sports.livegame.v1 | 0               | 140           | 141
    #   NULL          | sports.livegame.v1 | 0               | 60            | 61      <- Confluent, Phase 3
    return progress_df
