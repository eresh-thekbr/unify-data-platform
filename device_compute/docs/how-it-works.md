# How Device Compute Analytics works

This page explains the ideas behind the pipeline in plain words: where the data comes
from, why it passes through three layers, why the tables are Iceberg, and what to do
when a new field appears.

![DCA flow](dca-flow.svg)

## 1. Where the data comes from

All data is created by a Python program on your Mac, the **producer**. Nothing else
writes to the pipeline.

| Producer | What it sends | Real or simulated |
|---|---|---|
| `producer/fleet_simulator.py` | 50 made-up iPhones, iPads and Macs: provisioning, sessions, jobs (about 5 percent fail), heartbeats | Simulated |
| `producer/mac_heartbeat.py` | Your Mac's real CPU, memory and battery every 5 seconds | Real |

Before sending, each event is checked against the **contract** in `contracts/` (JSON
Schema). An event that breaks the contract is never sent.

Valid events go to the Kafka topic `dca.<env>.device.events` on Confluent Cloud.
Kafka is only a holding queue: it keeps events until Databricks reads them. Databricks
cannot reach your Mac directly, which is why a cloud Kafka sits in the middle.

## 2. Why bronze, silver and gold

It looks like we only copy events from Kafka into a table. So why three layers?
Because each layer solves a different problem.

| Layer | Problem it solves | In this project |
|---|---|---|
| **Bronze** | Kafka deletes old messages (Confluent keeps them 7 days by default). A bug in parsing could lose data. | `bronze_device_events` stores every Kafka message forever, exactly as received, as raw JSON. It never changes shape. If silver has a bug, we fix the code and rebuild silver from bronze. |
| **Silver** | Raw JSON is hard to query. Kafka can deliver the same message twice. Some messages may be broken. | `silver_device_events` has proper typed columns (`event_ts` is a timestamp, `cpu_pct` is a number). A `MERGE` on `event_id` keeps exactly one row per event. Broken messages go to `silver_rejected_events` with a reason, so nothing is silently dropped. |
| **Gold** | Dashboards should not scan every heartbeat to answer a simple question. | Small, ready-made answers. In the first run, 1,193 heartbeats in silver became 50 rows in `gold_device_utilization_hourly`. `gold_job_failure_rate_daily` answers "which model and OS version fail the most jobs?" directly. |

Short version: **bronze keeps everything, silver makes it correct, gold makes it useful.**

Each layer also has its own rule for how it is written:

- Bronze: append only.
- Silver: merge on `event_id`, so reruns never create duplicates.
- Gold: fully rebuilt from silver with `INSERT OVERWRITE`, so it always matches silver.

## 3. What kind of tables, and why Iceberg

All five tables are **managed Apache Iceberg tables** in Unity Catalog, catalog
`workspace`, schema `dca_dev`, `dca_qa` or `dca_prod`. "Managed" means Databricks decides
where the files live and looks after them.

An Iceberg table is a set of Parquet data files plus metadata files that list which
data files belong to the table, its columns and its history. That design gives us:

| Benefit | What it means here |
|---|---|
| **Open format** | Spark, Trino, Flink, Snowflake and other engines can read the same tables. The data is not locked into one vendor. |
| **ACID writes** | A `MERGE` or `INSERT OVERWRITE` either fully succeeds or does nothing. A dashboard never sees a half-written gold table. |
| **Cheap schema changes** | Columns are tracked by ID in metadata. Adding a column only writes new metadata; no data file is rewritten. Old rows read the new column as null. |
| **Snapshots** | Every write creates a snapshot, so you can see or query earlier versions of a table. |

One trade-off we found on Databricks serverless: managed Iceberg tables do not accept
a Structured Streaming sink directly. So both streams use `foreachBatch`. Each small
batch is written with a normal batch write: append for bronze, `MERGE` for silver.

## 4. Schema evolution: what happens when a new field arrives

Say the devices start sending a new heartbeat field, `gpu_pct`.

### What happens if we do nothing

| Layer | Result |
|---|---|
| Producer | Refuses to send. The v1 contract does not allow unknown fields, so the change has to be made on purpose. |
| Bronze | Would store it. Bronze keeps the full raw JSON, so `gpu_pct` is never lost. |
| Silver | Ignores it. `from_json` only reads the fields listed in `EVENT_SCHEMA`, so the job keeps running and simply has no `gpu_pct` column. |
| Gold | Unchanged. |

Nothing breaks, and the new field waits safely in bronze until we decide to use it.

### How to add the field properly (5 steps)

1. **Contract.** Copy `contracts/payloads/device.heartbeat.v1.schema.json` to
   `device.heartbeat.v2.schema.json` and add `gpu_pct`. The producer sends heartbeats
   with `event_version: 2`. Old v1 events stay valid.

2. **Table.** Add a new numbered SQL file. Never edit the existing ones.

   ```sql
   -- sql/06_silver_add_gpu_pct.sql
   ALTER TABLE workspace.dca_${env}.silver_device_events
   ADD COLUMNS (gpu_pct DOUBLE COMMENT 'GPU use, heartbeat v2 and later');
   ```

   The `run_sql_ddl` task runs every SQL file on each job run. The first run adds the
   column. Later runs skip it, because `run_sql_ddl` ignores the `FIELD_ALREADY_EXISTS` error;
   Databricks has no `ADD COLUMN IF NOT EXISTS`. On Iceberg this is a metadata-only
   change, so it is instant even on a large table.

3. **Silver parsing.** In `notebooks/silver_stream.py`, add `gpu_pct: DOUBLE` to
   `EVENT_SCHEMA` and `"gpu_pct"` to `PAYLOAD_FIELDS`.

4. **Deploy Databricks first, then the producer.** Run `databricks bundle deploy`
   before starting the new producer, so silver is ready when the first v2 event arrives.

5. **Backfill, only if events arrived before step 3.** Those rows are already in
   silver with `gpu_pct` null, but bronze still has the value. One `MERGE` copies it over:

   ```sql
   MERGE INTO workspace.dca_dev.silver_device_events AS silver
   USING (
     SELECT get_json_object(value, '$.event_id') AS event_id,
            CAST(get_json_object(value, '$.payload.gpu_pct') AS DOUBLE) AS gpu_pct
     FROM workspace.dca_dev.bronze_device_events
     WHERE get_json_object(value, '$.payload.gpu_pct') IS NOT NULL
   ) AS bronze
   ON silver.event_id = bronze.event_id
   WHEN MATCHED AND silver.gpu_pct IS NULL THEN UPDATE SET silver.gpu_pct = bronze.gpu_pct;
   ```

   This backfill is possible only because bronze kept the raw JSON.

### Rules of thumb

- **Adding an optional field** is safe. Follow the 5 steps above.
- **Renaming, removing or changing the type of a field** breaks consumers. Add a new
  field or a new `event_version` instead, and keep the old silver column.
- **Bronze never changes shape.** Schema changes only touch the contract, silver and gold.
