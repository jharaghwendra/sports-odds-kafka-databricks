"""Job task bronze_ingest: Kafka (Aiven) -> bronze.sports_events, with Spark Structured Streaming (DD-24).

How a run works
---------------
1. Read the job parameters.
2. Create the Bronze table if it does not exist yet.
3. Build the Kafka settings, with the credentials from the Databricks secret scope.
4. Run the stream once: read what is new in Kafka, append it to Bronze, stop.
5. Print what this run added: records per topic, Kafka offsets, the delay, and the Bronze total.

Why it is safe to run again and again
-------------------------------------
* Trigger.AvailableNow: the stream processes everything new, then stops (serverless jobs allow no
  always-on stream).
* The checkpoint (a folder in a Unity Catalog Volume) stores the Kafka offsets already written, so the next
  run starts exactly where this one stopped. Together with the Delta sink, every record is written once, also
  when a failed run is retried.
* failOnDataLoss: if Kafka deleted records before we read them, the run fails instead of skipping them.
* A broken record never stops the stream: it is kept in Bronze as parse_status = 'invalid_json'.

Where to change things
----------------------
* Topics, cluster, checkpoint and limits: the bundle variables in databricks.yml, passed in by
  resources/sports_odds.job.yml.
* The Bronze table's columns: bronze_table_ddl() and to_bronze_rows() in src/lakehouse/bronze.py.
* How a record is parsed: to_bronze_rows() in src/lakehouse/bronze.py.
"""

import argparse
import sys
from datetime import datetime

from databricks.sdk.runtime import dbutils
from pyspark.sql import SparkSession

from lakehouse.bronze import bronze_table_ddl, build_kafka_options, to_bronze_rows

# The keys of the Kafka secrets in the secret scope.
SECRET_KEYS = ["bootstrap", "username", "password", "ca_pem"]


def read_arguments() -> argparse.Namespace:
    """The job parameters, from resources/sports_odds.job.yml."""
    parser = argparse.ArgumentParser(description="Kafka -> Bronze ingest")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--secret_scope", required=True)
    parser.add_argument("--kafka_cluster", required=True)
    parser.add_argument("--sasl_mechanism", required=True)
    parser.add_argument("--kafka_class_prefix", required=True)
    parser.add_argument("--topics", required=True)
    parser.add_argument("--starting_offsets", required=True)
    parser.add_argument("--max_offsets_per_trigger", required=True, type=int)
    parser.add_argument("--checkpoint_path", required=True)
    parser.add_argument("--stream_name", required=True)
    job_arguments = parser.parse_args(sys.argv[1:])

    # Example: read_arguments() -> Namespace(catalog="sports_odds_dev", topics="connectivity.test",
    #   max_offsets_per_trigger=10000, checkpoint_path="/Volumes/sports_odds_dev/ops/checkpoints/...", ...)
    return job_arguments


def read_kafka_secrets(secret_scope: str) -> dict[str, str]:
    """The Kafka connection secrets. Databricks hides their values in any output."""
    kafka_secrets = {}
    for key in SECRET_KEYS:
        kafka_secrets[key] = dbutils.secrets.get(secret_scope, key)

    # Example: read_kafka_secrets("sports-kafka") -> {"bootstrap": "<host>:<port>", "username": "<user>",
    #   "password": "<password>", "ca_pem": "-----BEGIN CERTIFICATE-----..."}
    return kafka_secrets


def run_stream(spark: SparkSession, kafka_source_options: dict[str, str], job_arguments: argparse.Namespace) -> None:
    """Read what is new in Kafka, append it to Bronze, and wait until the stream has stopped."""
    bronze_table = job_arguments.catalog + ".bronze.sports_events"
    raw_kafka_stream_df = spark.readStream.format("kafka").options(**kafka_source_options).load()
    bronze_stream_df = to_bronze_rows(raw_kafka_stream_df, job_arguments.kafka_cluster)

    streaming_query = (
        bronze_stream_df.writeStream.format("delta")
        .queryName(job_arguments.stream_name)
        .outputMode("append")
        .option("checkpointLocation", job_arguments.checkpoint_path)
        .trigger(availableNow=True)
        .toTable(bronze_table)
    )
    streaming_query.awaitTermination()

    # Example: run_stream(spark, kafka_source_options, job_arguments) -> None; 1,410 new records appended
    return None


def print_records_added(spark: SparkSession, bronze_table: str, run_started_at: datetime) -> int:
    """Print how many records this run added, per topic and parse status. Returns the total added."""
    added_query = f"""
        SELECT kafka_topic, parse_status, count(*) AS records
        FROM {bronze_table}
        WHERE ingested_at >= :run_started_at
        GROUP BY kafka_topic, parse_status
        ORDER BY kafka_topic, parse_status
    """
    added_rows = spark.sql(added_query, args={"run_started_at": run_started_at}).collect()

    records_added = 0
    for added_row in added_rows:
        topic_and_status = f"{added_row['kafka_topic']} {added_row['parse_status']}"
        print(f"[bronze_ingest] {topic_and_status}: {added_row['records']} records added")
        records_added = records_added + added_row["records"]

    # Example: print_records_added(...) prints "[bronze_ingest] connectivity.test parsed: 118 records added"
    #   and returns 118
    return records_added


def print_offsets_read(spark: SparkSession, bronze_table: str, run_started_at: datetime) -> None:
    """Print the Kafka offsets this run read, per topic and partition."""
    offsets_query = f"""
        SELECT kafka_topic, kafka_partition, min(kafka_offset) AS first_offset, max(kafka_offset) AS last_offset
        FROM {bronze_table}
        WHERE ingested_at >= :run_started_at
        GROUP BY kafka_topic, kafka_partition
        ORDER BY kafka_topic, kafka_partition
    """
    offset_rows = spark.sql(offsets_query, args={"run_started_at": run_started_at}).collect()

    for offset_row in offset_rows:
        partition = f"{offset_row['kafka_topic']} partition {offset_row['kafka_partition']}"
        print(f"[bronze_ingest] {partition}: offsets {offset_row['first_offset']}-{offset_row['last_offset']}")

    # Example: print_offsets_read(...) prints "[bronze_ingest] connectivity.test partition 0: offsets 2332-2391"
    return None


def print_delay(spark: SparkSession, bronze_table: str, run_started_at: datetime) -> None:
    """Print how long the records of this run waited in Kafka: from kafka_timestamp to ingested_at.

    With a schedule this is about the schedule interval plus the run's start-up. On the first run after a
    pause it is large, because the records waited in Kafka during the pause.
    """
    delay_query = f"""
        SELECT
            round(avg(unix_millis(ingested_at) - unix_millis(kafka_timestamp)) / 1000) AS average_seconds,
            round(max(unix_millis(ingested_at) - unix_millis(kafka_timestamp)) / 1000) AS maximum_seconds
        FROM {bronze_table}
        WHERE ingested_at >= :run_started_at
    """
    delay_row = spark.sql(delay_query, args={"run_started_at": run_started_at}).first()
    average_seconds = int(delay_row["average_seconds"])
    maximum_seconds = int(delay_row["maximum_seconds"])
    print(f"[bronze_ingest] Delay from Kafka to Bronze: average {average_seconds} s, maximum {maximum_seconds} s")

    # Example: print_delay(...) prints "[bronze_ingest] Delay from Kafka to Bronze: average 63 s, maximum 118 s"
    return None


def print_ingest_summary(spark: SparkSession, bronze_table: str, run_started_at: datetime) -> None:
    """Print what this run added to Bronze: records, Kafka offsets, delay, and the new Bronze total.

    run_started_at comes from the same Spark session clock that stamps ingested_at, with full precision,
    so rows from an earlier run are never counted.
    """
    records_added = print_records_added(spark, bronze_table, run_started_at)

    if records_added == 0:
        print("[bronze_ingest] Nothing new in Kafka: 0 records added.")
    else:
        print_offsets_read(spark, bronze_table, run_started_at)
        print_delay(spark, bronze_table, run_started_at)

    bronze_total = spark.table(bronze_table).count()
    print(f"[bronze_ingest] Bronze now holds {bronze_total} records")

    # Example: print_ingest_summary(...) prints
    #   [bronze_ingest] connectivity.test parsed: 118 records added
    #   [bronze_ingest] connectivity.test partition 0: offsets 2332-2391
    #   [bronze_ingest] connectivity.test partition 1: offsets 2290-2347
    #   [bronze_ingest] Delay from Kafka to Bronze: average 63 s, maximum 118 s
    #   [bronze_ingest] Bronze now holds 2450 records
    return None


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    print(f"[bronze_ingest] Spark version: {spark.version}")
    run_started_at = spark.sql("SELECT current_timestamp() AS now").first()["now"]

    # 1. Job parameters
    job_arguments = read_arguments()
    bronze_table = job_arguments.catalog + ".bronze.sports_events"

    # 2. The Bronze table (only created on the first run)
    spark.sql(bronze_table_ddl(bronze_table))

    # 3. Kafka settings
    kafka_secrets = read_kafka_secrets(job_arguments.secret_scope)
    kafka_source_options = build_kafka_options(
        kafka_secrets,
        job_arguments.sasl_mechanism,
        job_arguments.kafka_class_prefix,
        job_arguments.topics,
        job_arguments.starting_offsets,
        job_arguments.max_offsets_per_trigger,
    )

    # 4. Read what is new, append it, stop
    run_stream(spark, kafka_source_options, job_arguments)

    # 5. What this run added
    print_ingest_summary(spark, bronze_table, run_started_at)


if __name__ == "__main__":
    main()
