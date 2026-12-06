# Device Compute Analytics (DCA)

DCA simulates an internal device cloud: a lab of iPhones, iPads and Macs that teams book
to run jobs such as UI tests, benchmarks and battery drain runs. Every device reports
what it does as events. The events go from a Mac, through Kafka on Confluent Cloud,
into Databricks, where they are stored in bronze, silver and gold Iceberg tables.

![DCA flow](docs/dca-flow.svg)

New to the project? Read [How it works](docs/how-it-works.md). It explains in plain words
why there are three layers, why the tables are Iceberg, and how a new field is added.

## The flow in one minute

| Step | Where | What happens |
|---|---|---|
| 1. Produce | Your Mac | `fleet_simulator` (50 simulated devices) or `mac_heartbeat` (real Mac metrics) creates events, checks each one against the contract, and sends it |
| 2. Hold | Confluent Cloud | Kafka topic `dca.<env>.device.events` keeps the events, keyed by `device_id` |
| 3. Bronze | Databricks | `bronze_stream` copies new Kafka messages as raw JSON into `bronze_device_events` |
| 4. Silver | Databricks | `silver_stream` parses the JSON into columns, removes duplicates, and puts bad records in `silver_rejected_events` |
| 5. Gold | Databricks | `gold_refresh` rebuilds `gold_device_utilization_hourly` and `gold_job_failure_rate_daily` |

Steps 3 to 5 are one serverless Databricks job (`databricks.yml`). Each run reads only
data it has not seen before, then stops (`Trigger.AvailableNow`).

## Run it end to end

Run every command from this `device_compute/` folder. You need Python 3.11+, the
Databricks CLI signed in to your workspace, and a Confluent Cloud account.

**1. Install and configure**

```sh
python3 -m venv ../.venv
../.venv/bin/pip install -r requirements-dev.txt
cp -n .env.example .env
```

**2. Create Kafka on Confluent Cloud.** Create a **Basic** cluster on AWS us-east-2 (the
same region as the Databricks workspace). On the cluster page, open **API keys**, then
**Add API key**, then **My account**. Put the three values in `.env`:

```sh
KAFKA_BOOTSTRAP_SERVERS=<bootstrap server from Cluster settings>
KAFKA_API_KEY=<key>
KAFKA_API_SECRET=<secret>
```

**3. Give Databricks the same Kafka credentials** (secret scope `dca`):

```sh
set -a && source .env && set +a
databricks secrets create-scope dca
databricks secrets put-secret dca kafka_bootstrap --string-value "$KAFKA_BOOTSTRAP_SERVERS"
databricks secrets put-secret dca kafka_api_key --string-value "$KAFKA_API_KEY"
databricks secrets put-secret dca kafka_api_secret --string-value "$KAFKA_API_SECRET"
```

**4. Send events.** Run one or both producers. `--count` stops after N ticks or heartbeats.
The first run creates the topic.

```sh
../.venv/bin/python -m producer.fleet_simulator --count 120   # about 2 minutes, ~1,500 events
../.venv/bin/python -m producer.mac_heartbeat                 # real Mac metrics, Ctrl+C to stop
```

**5. Deploy and run the Databricks job**

```sh
databricks bundle deploy -t dev
databricks bundle run -t dev dca_pipeline
```

The job runs `run_sql_ddl -> bronze_stream -> silver_stream -> gold_refresh`. Use
`-t qa` or `-t prod` for the other environments (schemas `dca_qa` and `dca_prod`).

**6. Check the result** in the Databricks SQL editor:

```sql
-- Bronze: every Kafka message, per partition
SELECT kafka_partition, count(*) AS records, max(kafka_offset) AS last_offset
FROM workspace.dca_dev.bronze_device_events GROUP BY kafka_partition;

-- Silver: unique events by type, plus rejects
SELECT event_type, count(*) AS events, count(DISTINCT device_id) AS devices
FROM workspace.dca_dev.silver_device_events GROUP BY event_type
UNION ALL
SELECT 'rejected', count(*), NULL FROM workspace.dca_dev.silver_rejected_events;

-- Gold: job failure rate per model and OS version
SELECT * FROM workspace.dca_dev.gold_job_failure_rate_daily ORDER BY jobs_total DESC;
```

The tables appear in **Catalog > workspace > dca_dev**. If the schema is missing, click
the refresh icon in the Catalog panel.

### Verified run (dev)

| Table | Rows |
|---|---|
| bronze_device_events | 1,513 (same as events produced) |
| silver_device_events | 1,513 |
| silver_rejected_events | 0 |
| gold_device_utilization_hourly | 50 |
| gold_job_failure_rate_daily | 16 |

Running the job again with no new events added 0 rows. All 5 tables report format `ICEBERG`.

## Run locally without the cloud

Useful for checking producer changes. Nothing leaves your Mac.

```sh
../.venv/bin/python -m pytest -q                                    # contract and producer tests
../.venv/bin/python -m producer.fleet_simulator --dry-run --count 3  # print events instead of sending
```

A local Kafka is also available: `docker compose up -d` starts one on `localhost:29092`.
Set `KAFKA_BOOTSTRAP_SERVERS=localhost:29092` and leave the API key empty. Databricks cannot
read a Kafka on your Mac, so this is for producer testing only.

## Event contract

[`contracts/`](contracts/) is the source of truth for event shapes: one envelope schema,
one payload schema per event type and version, and one sample per type.

| Envelope field | Meaning |
|---|---|
| `event_id` | UUID, used to remove duplicates in silver |
| `event_type` | `device.provisioned`, `session.started`, `session.ended`, `job.started`, `job.completed`, `job.failed`, `device.heartbeat` |
| `event_version` | Payload schema version (integer) |
| `event_ts` | When it happened, UTC ISO-8601 ending in `Z` |
| `device_id` | Device name; also the Kafka key, so one device's events stay in order |
| `source` | `simulator` or `mac_real` |
| `payload` | Fields for that event type, for example `cpu_pct`, `mem_pct`, `battery_pct`, `thermal_state` for a heartbeat |

## Settings (`.env`)

| Variable | Default | Meaning |
|---|---|---|
| `DCA_ENV` | `dev` | `dev`, `qa` or `prod`; picks the Kafka topic |
| `KAFKA_BOOTSTRAP_SERVERS` | required | Kafka address |
| `KAFKA_API_KEY`, `KAFKA_API_SECRET` | empty | Confluent Cloud API key; when set, the producer connects with SASL_SSL |
| `HEARTBEAT_INTERVAL_SECONDS` | `5` | Heartbeat interval |
| `FLEET_DEVICE_COUNT` | `50` | Number of simulated devices |
| `FLEET_TICK_SECONDS` | `1` | How often the simulator advances |
| `FLEET_JOB_FAILURE_RATE` | `0.05` | Share of jobs that fail |
| `FLEET_RANDOM_SEED` | empty | Set an integer for a repeatable fleet |

`.env` is ignored by git. Never commit API keys.

## Project layout

```
device_compute/
  producer/          Python producers: fleet_simulator, mac_heartbeat, contract validation, Kafka publisher
  contracts/         JSON Schemas and one sample event per type
  tests/             pytest suite
  sql/               numbered table definitions (Iceberg), schema name from ${env}
  notebooks/         Databricks job tasks: run_sql_ddl, bronze_stream, silver_stream, gold_refresh
  databricks.yml     Asset Bundle: one serverless job, targets dev, qa, prod
  docs/              flow diagram and "How it works"
  docker-compose.yml optional local Kafka
```

## Good to know

- **Python, not Scala.** Databricks serverless rejects Scala notebooks ("Scala is not yet
  supported by Serverless compute"), and Free Edition has no classic clusters.
- **No duplicates.** The producer is idempotent, and silver merges on `event_id`, so
  retries and reruns never double count.
- **Restarting the simulator** creates a fresh fleet, so `device.provisioned` events
  appear again for the same device names. Gold uses each device's latest one.
- **Cost.** The Confluent Basic cluster's first eCKU is free. Delete the cluster when you
  finish testing to be sure nothing is billed.
