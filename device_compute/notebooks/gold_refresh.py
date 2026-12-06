# Databricks notebook source
# MAGIC %md
# MAGIC # DCA gold: rebuild gold tables from silver
# MAGIC Both tables are fully recomputed with `INSERT OVERWRITE`, so a rerun always gives the same result.

# COMMAND ----------

dbutils.widgets.text("env", "dev")
env = dbutils.widgets.get("env")
assert env in ("dev", "qa", "prod"), f"env must be dev, qa or prod, got {env!r}"

SCHEMA = f"workspace.dca_{env}"

# COMMAND ----------

spark.sql(f"""
INSERT OVERWRITE {SCHEMA}.gold_device_utilization_hourly
SELECT device_id,
       date_trunc('HOUR', event_ts) AS hour,
       round(avg(cpu_pct), 2) AS avg_cpu_pct,
       round(avg(mem_pct), 2) AS avg_mem_pct
FROM {SCHEMA}.silver_device_events
WHERE event_type = 'device.heartbeat'
GROUP BY device_id, date_trunc('HOUR', event_ts)
""")

# COMMAND ----------

# Model and OS version come from each device's latest device.provisioned event.
spark.sql(f"""
INSERT OVERWRITE {SCHEMA}.gold_job_failure_rate_daily
WITH device_profile AS (
  SELECT device_id,
         max_by(model, event_ts) AS model,
         max_by(os_version, event_ts) AS os_version
  FROM {SCHEMA}.silver_device_events
  WHERE event_type = 'device.provisioned'
  GROUP BY device_id
),
finished_jobs AS (
  SELECT device_id, to_date(event_ts) AS day, event_type
  FROM {SCHEMA}.silver_device_events
  WHERE event_type IN ('job.completed', 'job.failed')
)
SELECT finished_jobs.day,
       coalesce(device_profile.model, 'unknown') AS model,
       coalesce(device_profile.os_version, 'unknown') AS os_version,
       count(*) AS jobs_total,
       count_if(finished_jobs.event_type = 'job.failed') AS jobs_failed,
       round(count_if(finished_jobs.event_type = 'job.failed') / count(*), 4) AS failure_rate
FROM finished_jobs
LEFT JOIN device_profile ON finished_jobs.device_id = device_profile.device_id
GROUP BY ALL
""")

for table in ("gold_device_utilization_hourly", "gold_job_failure_rate_daily"):
    print(f"{table}: {spark.table(f'{SCHEMA}.{table}').count()} rows")
