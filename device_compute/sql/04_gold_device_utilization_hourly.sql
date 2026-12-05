-- Average CPU and memory per device per hour, rebuilt from silver heartbeats on every run.
CREATE TABLE IF NOT EXISTS workspace.dca_${env}.gold_device_utilization_hourly (
  device_id STRING,
  hour TIMESTAMP COMMENT 'Start of the UTC hour',
  avg_cpu_pct DOUBLE,
  avg_mem_pct DOUBLE
)
USING ICEBERG
COMMENT 'Gold: hourly device utilization';
