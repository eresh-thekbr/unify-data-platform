-- Bronze records that could not be parsed into a valid envelope, kept with the reason.
CREATE TABLE IF NOT EXISTS workspace.dca_${env}.silver_rejected_events (
  value STRING COMMENT 'Raw event JSON from bronze',
  reject_reason STRING,
  topic STRING,
  kafka_partition INT,
  kafka_offset BIGINT,
  kafka_ts TIMESTAMP,
  rejected_ts TIMESTAMP
)
USING ICEBERG
COMMENT 'Silver: events that failed parsing';
