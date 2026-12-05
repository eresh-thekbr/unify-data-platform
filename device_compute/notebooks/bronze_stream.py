# Databricks notebook source
# MAGIC %md
# MAGIC # DCA bronze: Kafka to bronze_device_events
# MAGIC Reads every new record from `dca.<env>.device.events` on Confluent Cloud and appends it unchanged.
# MAGIC `Trigger.AvailableNow` processes what is in the topic and stops; the checkpoint remembers the offsets.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
env = dbutils.widgets.get("env")
assert env in ("dev", "qa", "prod"), f"env must be dev, qa or prod, got {env!r}"

TOPIC = f"dca.{env}.device.events"
BRONZE_TABLE = f"workspace.dca_{env}.bronze_device_events"
CHECKPOINT_PATH = f"/Volumes/workspace/dca_{env}/checkpoints/bronze_device_events"

kafka_bootstrap = dbutils.secrets.get("dca", "kafka_bootstrap")
kafka_api_key = dbutils.secrets.get("dca", "kafka_api_key")
kafka_api_secret = dbutils.secrets.get("dca", "kafka_api_secret")
jaas_config = ("kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
               f'username="{kafka_api_key}" password="{kafka_api_secret}";')

# COMMAND ----------

kafka_records = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

bronze_rows = kafka_records.select(
    F.col("key").cast("string").alias("key"),
    F.col("value").cast("string").alias("value"),
    "topic",
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_ts"),
    F.current_timestamp().alias("ingest_ts"),
)

# Managed Iceberg tables reject streaming sinks, so each micro-batch is appended as a batch write.
query = (
    bronze_rows.writeStream
    .foreachBatch(lambda batch, batch_id: batch.writeTo(BRONZE_TABLE).append())
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
print(f"Bronze rows in {BRONZE_TABLE}: {spark.table(BRONZE_TABLE).count()}")
