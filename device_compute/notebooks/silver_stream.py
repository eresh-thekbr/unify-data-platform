# Databricks notebook source
# MAGIC %md
# MAGIC # DCA silver: bronze to silver_device_events and silver_rejected_events
# MAGIC Parses each new bronze record with the contract schema. Valid events are merged on `event_id`
# MAGIC (Kafka redeliveries and producer retries never create duplicates). Records without a valid
# MAGIC envelope go to `silver_rejected_events` with a reason.

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

dbutils.widgets.text("env", "dev")
env = dbutils.widgets.get("env")
assert env in ("dev", "qa", "prod"), f"env must be dev, qa or prod, got {env!r}"

BRONZE_TABLE = f"workspace.dca_{env}.bronze_device_events"
SILVER_TABLE = f"workspace.dca_{env}.silver_device_events"
REJECTED_TABLE = f"workspace.dca_{env}.silver_rejected_events"
CHECKPOINT_PATH = f"/Volumes/workspace/dca_{env}/checkpoints/silver_device_events"

EVENT_TYPES = ["device.provisioned", "session.started", "session.ended",
               "job.started", "job.completed", "job.failed", "device.heartbeat"]

# Envelope plus the union of all payload fields from device_compute/contracts/.
EVENT_SCHEMA = """
  event_id STRING, event_type STRING, event_version INT, event_ts TIMESTAMP, device_id STRING, source STRING,
  payload STRUCT<
    model: STRING, os_version: STRING, region: STRING, provision_duration_sec: DOUBLE,
    session_id: STRING, team: STRING,
    job_id: STRING, job_type: STRING, duration_sec: DOUBLE, failure_reason: STRING,
    cpu_pct: DOUBLE, mem_pct: DOUBLE, battery_pct: DOUBLE, thermal_state: STRING>
"""
PAYLOAD_FIELDS = ["model", "os_version", "region", "provision_duration_sec", "session_id", "team",
                  "job_id", "job_type", "duration_sec", "failure_reason",
                  "cpu_pct", "mem_pct", "battery_pct", "thermal_state"]

# COMMAND ----------

def with_reject_reason(bronze_batch: DataFrame) -> DataFrame:
    """Parse the JSON and label rows that break the envelope; reject_reason is null for good rows."""
    parsed = bronze_batch.withColumn("event", F.from_json("value", EVENT_SCHEMA))
    return parsed.withColumn(
        "reject_reason",
        F.when(F.col("event.event_id").isNull(), "unparseable_json_or_missing_event_id")
        .when(~F.col("event.event_type").isin(EVENT_TYPES), "unknown_event_type")
        .when(F.col("event.event_ts").isNull(), "missing_or_invalid_event_ts")
        .when(F.col("event.device_id").isNull(), "missing_device_id")
        .when(F.col("event.payload").isNull(), "missing_payload"),
    )


def merge_valid_events(parsed_batch: DataFrame) -> None:
    valid_events = (
        parsed_batch.where("reject_reason IS NULL")
        .select("event.event_id", "event.event_type", "event.event_version", "event.event_ts",
                "event.device_id", "event.source",
                *[F.col(f"event.payload.{field}").alias(field) for field in PAYLOAD_FIELDS],
                "kafka_partition", "kafka_offset", F.current_timestamp().alias("silver_ts"))
        .dropDuplicates(["event_id"])
    )
    valid_events.createOrReplaceTempView("incoming_silver_events")
    valid_events.sparkSession.sql(f"""
        MERGE INTO {SILVER_TABLE} AS silver
        USING incoming_silver_events AS incoming
        ON silver.event_id = incoming.event_id
        WHEN NOT MATCHED THEN INSERT *
    """)


def append_rejected_events(parsed_batch: DataFrame) -> None:
    (parsed_batch.where("reject_reason IS NOT NULL")
     .select("value", "reject_reason", "topic", "kafka_partition", "kafka_offset", "kafka_ts",
             F.current_timestamp().alias("rejected_ts"))
     .writeTo(REJECTED_TABLE).append())


def process_batch(bronze_batch: DataFrame, batch_id: int) -> None:
    parsed_batch = with_reject_reason(bronze_batch).cache()
    merge_valid_events(parsed_batch)
    append_rejected_events(parsed_batch)
    parsed_batch.unpersist()

# COMMAND ----------

query = (
    spark.readStream.table(BRONZE_TABLE).writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
print(f"Silver rows: {spark.table(SILVER_TABLE).count()}, rejected rows: {spark.table(REJECTED_TABLE).count()}")
