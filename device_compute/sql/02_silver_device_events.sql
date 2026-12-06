-- One row per unique event_id. Envelope typed, payload fields flattened; fields not used by an event type are null.
CREATE TABLE IF NOT EXISTS workspace.dca_${env}.silver_device_events (
  event_id STRING,
  event_type STRING,
  event_version INT,
  event_ts TIMESTAMP,
  device_id STRING,
  source STRING,
  model STRING,
  os_version STRING,
  region STRING,
  provision_duration_sec DOUBLE,
  session_id STRING,
  team STRING,
  job_id STRING,
  job_type STRING,
  duration_sec DOUBLE,
  failure_reason STRING,
  cpu_pct DOUBLE,
  mem_pct DOUBLE,
  battery_pct DOUBLE,
  thermal_state STRING,
  kafka_partition INT,
  kafka_offset BIGINT,
  silver_ts TIMESTAMP COMMENT 'When the row was written to silver'
)
USING ICEBERG
COMMENT 'Silver: validated, deduplicated device events';
