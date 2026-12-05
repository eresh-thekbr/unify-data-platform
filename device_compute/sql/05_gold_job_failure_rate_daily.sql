-- Finished jobs per day, device model and OS version, rebuilt from silver on every run.
CREATE TABLE IF NOT EXISTS workspace.dca_${env}.gold_job_failure_rate_daily (
  day DATE COMMENT 'UTC day the job finished',
  model STRING,
  os_version STRING,
  jobs_total BIGINT,
  jobs_failed BIGINT,
  failure_rate DOUBLE COMMENT 'jobs_failed / jobs_total'
)
USING ICEBERG
COMMENT 'Gold: daily job failure rate by model and OS version';
