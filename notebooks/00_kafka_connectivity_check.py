# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 0 — Kafka connectivity check (Confluent Cloud → Databricks serverless)
# MAGIC
# MAGIC Verifies that Databricks Free Edition serverless compute can reach Confluent Cloud and read messages
# MAGIC published by `tools/connectivity/send_test_message.py`.
# MAGIC
# MAGIC **Prerequisites:** secret scope `sports-kafka` with keys `bootstrap`, `api_key`, `api_secret`;
# MAGIC topic `connectivity.test` with at least one message.
# MAGIC
# MAGIC | Result | Meaning |
# MAGIC |---|---|
# MAGIC | Cell 2 fails (timeout / unreachable) | Serverless egress to Confluent is blocked → use the file-drop fallback (plan §6) |
# MAGIC | Cell 2 passes, cell 3 fails with auth error | Wrong key/secret in the secret scope |
# MAGIC | Cell 3 shows your messages | ✅ Go: Kafka source works on serverless |

# COMMAND ----------

SCOPE = "sports-kafka"
TOPIC = "connectivity.test"

bootstrap = dbutils.secrets.get(SCOPE, "bootstrap")
api_key = dbutils.secrets.get(SCOPE, "api_key")
api_secret = dbutils.secrets.get(SCOPE, "api_secret")

# COMMAND ----------

# Cell 2 — raw network check: can serverless open a TCP connection to the broker?
import socket

host, port = bootstrap.split(",")[0].rsplit(":", 1)
try:
    with socket.create_connection((host, int(port)), timeout=10):
        print(f"[OK] TCP connection to Confluent bootstrap on port {port} succeeded.")
except OSError as exc:
    print(f"[FAIL] Cannot reach Confluent bootstrap on port {port}: {exc}")
    raise

# COMMAND ----------

# Cell 3 — read the topic with the Spark Kafka source (batch).
from pyspark.sql import functions as F

jaas = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="{api_key}" password="{api_secret}";'
)

raw = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas)
    .option("kafka.request.timeout.ms", "30000")
    .option("kafka.default.api.timeout.ms", "60000")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

messages = (
    raw.select(
        "topic",
        "partition",
        "offset",
        "timestamp",
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
    )
    .withColumn("check_id", F.get_json_object("value", "$.check_id"))
    .orderBy(F.col("timestamp").desc())
)

print(f"Messages read from {TOPIC}: {messages.count()}")
display(messages)
