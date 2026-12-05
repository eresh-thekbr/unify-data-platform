-- Raw Kafka records exactly as received. value keeps the full JSON so nothing is ever lost.
CREATE TABLE IF NOT EXISTS workspace.dca_${env}.bronze_device_events (
  key STRING COMMENT 'Kafka key, the device_id',
  value STRING COMMENT 'Raw event JSON',
  topic STRING,
  kafka_partition INT,
  kafka_offset BIGINT,
  kafka_ts TIMESTAMP COMMENT 'Kafka record timestamp',
  ingest_ts TIMESTAMP COMMENT 'When the record was written to bronze'
)
USING ICEBERG
COMMENT 'Bronze: device events from Kafka, raw JSON';
