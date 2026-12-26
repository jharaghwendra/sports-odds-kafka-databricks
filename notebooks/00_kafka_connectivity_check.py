# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka connectivity check (Aiven for Apache Kafka → Databricks serverless)
# MAGIC
# MAGIC Verifies that Databricks Free Edition serverless compute can reach the Kafka cluster and read the messages
# MAGIC published by `tools/connectivity/send_test_message.py`. It uses the same connection options as the
# MAGIC Bronze pipeline: SASL_SSL with SCRAM and the cluster's CA certificate given as text (DD-17).
# MAGIC Phase 0 ran this check against Confluent Cloud.
# MAGIC
# MAGIC **Prerequisites:** secret scope `sports-kafka` with keys `bootstrap`, `username`, `password`, `ca_pem`;
# MAGIC topic `connectivity.test` with at least one message.
# MAGIC
# MAGIC | Result | Meaning |
# MAGIC |---|---|
# MAGIC | Cell 2 fails | The `ca_pem` secret is not a PEM certificate → store it again |
# MAGIC | Cell 3 fails (timeout / unreachable) | Serverless cannot reach the broker → check host, port, IP allowlist |
# MAGIC | Cell 4 fails with an authentication error | Wrong username/password or SASL mechanism |
# MAGIC | Cell 4 fails with an SSL/certificate error | The CA certificate does not match the cluster |
# MAGIC | Cell 4 shows your messages | ✅ Go: the Kafka source works on serverless |

# COMMAND ----------

SCOPE = "sports-kafka"
TOPIC = "connectivity.test"
# SCRAM-SHA-256 (default), SCRAM-SHA-512 or PLAIN
SASL_MECHANISM = "SCRAM-SHA-256"

bootstrap = dbutils.secrets.get(SCOPE, "bootstrap")
username = dbutils.secrets.get(SCOPE, "username")
password = dbutils.secrets.get(SCOPE, "password")
ca_certificate = dbutils.secrets.get(SCOPE, "ca_pem")

# COMMAND ----------

# Cell 2 - is the CA secret a PEM certificate? Only OK/FAIL is printed, never the value.
ca_text = ca_certificate.strip()
starts_ok = ca_text.startswith("-----BEGIN CERTIFICATE-----")
ends_ok = ca_text.endswith("-----END CERTIFICATE-----")

if starts_ok and ends_ok:
    print(f"[OK] ca_pem looks like a PEM certificate ({len(ca_text.splitlines())} lines).")
else:
    print("[FAIL] ca_pem is not a PEM certificate: store the content of ca.pem again.")
    raise ValueError("ca_pem secret is not a PEM certificate")

# COMMAND ----------

# Cell 3 - raw network check: can serverless open a TCP connection to the broker?
import socket

first_server = bootstrap.split(",")[0]
host, port = first_server.rsplit(":", 1)

try:
    with socket.create_connection((host, int(port)), timeout=10):
        print(f"[OK] TCP connection to the Kafka bootstrap on port {port} succeeded.")
except OSError as exc:
    print(f"[FAIL] Cannot reach the Kafka bootstrap on port {port}: {exc}")
    raise

# COMMAND ----------

# Cell 4 - read the topic with the Spark Kafka source (batch), with the same options as Bronze.
from pyspark.sql import functions as F

# Databricks ships a renamed ("shaded") Kafka client, so the login classes start with 'kafkashaded.'.
if SASL_MECHANISM.startswith("SCRAM"):
    login_module = "kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule"
else:
    login_module = "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule"

jaas_config = login_module + ' required username="' + username + '" password="' + password + '";'

raw_df = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", bootstrap)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", SASL_MECHANISM)
    .option("kafka.sasl.jaas.config", jaas_config)
    # Trust the cluster's CA, given as text: no certificate file is needed on serverless.
    .option("kafka.ssl.truststore.type", "PEM")
    .option("kafka.ssl.truststore.certificates", ca_certificate)
    .option("kafka.request.timeout.ms", "30000")
    .option("kafka.default.api.timeout.ms", "60000")
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .load()
)

messages_df = raw_df.select(
    "topic",
    "partition",
    "offset",
    "timestamp",
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),
)
messages_df = messages_df.withColumn("check_id", F.get_json_object("value", "$.check_id"))
messages_df = messages_df.orderBy(F.col("timestamp").desc())

print(f"Messages read from {TOPIC}: {messages_df.count()}")
display(messages_df)
