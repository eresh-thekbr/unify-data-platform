# Device Compute Analytics (DCA)

DCA models an internal device cloud: a lab of iPhones, iPads and Macs that teams
book for sessions and run jobs on (UI tests, benchmarks, battery drain runs).
Every device reports what it is doing as events. The events stream from this Mac
through Kafka into Databricks, where they land in Iceberg tables (bronze, silver,
gold) for fleet health, utilization and job reliability analytics.

Two producers feed the stream:

- **mac_heartbeat** sends real CPU, memory, battery and thermal readings from this
  Mac every 5 seconds (`source = mac_real`, `device_id` = hostname).
- **fleet_simulator** simulates 50 lab devices across iPhone, iPad and Mac models with
  mixed OS versions. Each device is provisioned, opens sessions for a team, runs jobs
  (about 5 percent fail) and sends heartbeats (`source = simulator`).

Kafka runs on Confluent Cloud (or locally with docker compose). On Databricks Free
Edition a serverless job streams the topic into bronze, silver and gold managed Iceberg
tables in catalog `workspace`, schema `dca_dev`, `dca_qa` or `dca_prod`.

The notebooks are **Python, not Scala**: serverless compute rejects Scala cells
("Scala is not yet supported by Serverless compute"), and Free Edition has no classic clusters.

## Flow

```mermaid
flowchart LR
    mac["mac_heartbeat<br/>real psutil metrics"] --> validate
    sim["fleet_simulator<br/>50 simulated devices"] --> validate
    validate{"validate against<br/>contracts/*.schema.json"} -- valid --> kafka[("Kafka<br/>dca.&lt;env&gt;.device.events<br/>key = device_id")]
    validate -- invalid --> reject["rejected, never sent"]
    kafka -- "bronze_stream<br/>AvailableNow" --> bronze["bronze_device_events<br/>raw JSON"]
    bronze -- "silver_stream<br/>from_json + MERGE on event_id" --> silver["silver_device_events"]
    bronze -- "bad envelope" --> rejected["silver_rejected_events"]
    silver -- "gold_refresh<br/>INSERT OVERWRITE" --> gold["gold_device_utilization_hourly<br/>gold_job_failure_rate_daily"]
```

All tables are managed Iceberg in Unity Catalog. Managed Iceberg tables do not accept
streaming sinks, so both streams write each micro-batch with `foreachBatch`.

## Event contract

The contract in [`contracts/`](contracts/) is the source of truth for every later step.

| Item | Value |
|---|---|
| Topic | `dca.<env>.device.events`, with `env` = `dev`, `qa` or `prod` |
| Kafka key | `device_id`, so all events for one device stay in order on one partition |
| Envelope | `event_id` (uuid), `event_type`, `event_version` (int), `event_ts` (UTC ISO-8601, `Z` suffix), `device_id`, `source` (`mac_real` or `simulator`), `payload` |

| event_type | payload fields |
|---|---|
| `device.provisioned` | `model`, `os_version`, `region`, `provision_duration_sec` |
| `session.started`, `session.ended` | `session_id`, `team` |
| `job.started` | `job_id`, `session_id`, `job_type`, `duration_sec` (always `null` at start) |
| `job.completed` | `job_id`, `session_id`, `job_type`, `duration_sec` |
| `job.failed` | `job_id`, `session_id`, `job_type`, `duration_sec`, `failure_reason` |
| `device.heartbeat` | `cpu_pct`, `mem_pct`, `battery_pct` (`null` without a battery), `thermal_state` |

Files:

- `contracts/envelope.schema.json`: the envelope shared by every event.
- `contracts/payloads/<event_type>.v<version>.schema.json`: one payload schema per type and
  version. A new payload shape gets a new file and a higher `event_version`.
- `contracts/samples/<event_type>.json`: one valid example per type.

Both producers validate every event against the envelope and its payload schema
before sending. An invalid event raises an error and is never published. Schemas
reject unknown fields, so contract drift fails loudly.

## Layout

```
device_compute/
  contracts/            JSON Schemas and sample events
  producer/
    config.py           env-driven settings (.env), topic per environment
    contract.py         JSON Schema validation
    events.py           envelope builder, UTC timestamps
    publisher.py        validate then send to Kafka (or stdout with --dry-run)
    mac_heartbeat.py    real Mac metrics
    fleet_simulator.py  50-device simulated fleet
  tests/                pytest suite for the contract and event generation
  sql/                  numbered Iceberg DDL, schema name from ${env}
  notebooks/            run_sql_ddl, bronze_stream, silver_stream, gold_refresh
  databricks.yml        Asset Bundle: one serverless job, targets dev, qa, prod
  pytest.ini            lets pytest run from this folder or the repo root
  docker-compose.yml    single-node Kafka (KRaft) plus topic creation
  .env.example          all settings, copy to .env
```

## Run locally

Run every command from this `device_compute/` folder. Python 3.11 or newer and
Docker Desktop are required.

1. Install packages and create your settings:

   ```sh
   python3 -m venv ../.venv
   ../.venv/bin/pip install -r requirements-dev.txt
   cp -n .env.example .env
   ```

   Set `DCA_ENV` in `.env` to `dev`, `qa` or `prod`. Exported variables take precedence over `.env`.

2. Start Kafka. It listens on `localhost:29092` (set by `DCA_KAFKA_HOST_PORT`) so it does
   not clash with another Kafka on 9092. The `create-topics` service creates
   `dca.dev.device.events`, `dca.qa.device.events` and `dca.prod.device.events` with 3 partitions.

   ```sh
   docker compose up -d
   docker compose logs create-topics
   ```

3. Run the tests:

   ```sh
   ../.venv/bin/python -m pytest tests -q
   ```

4. Try the producers without Kafka. `--dry-run` validates and prints each event as one
   JSON line; `--count` stops after N heartbeats or ticks.

   ```sh
   ../.venv/bin/python -m producer.mac_heartbeat --dry-run --count 3
   ../.venv/bin/python -m producer.fleet_simulator --dry-run --count 5
   ```

5. Stream to Kafka, each producer in its own terminal. Ctrl+C flushes pending events and exits.

   ```sh
   ../.venv/bin/python -m producer.mac_heartbeat
   ../.venv/bin/python -m producer.fleet_simulator
   ```

6. Watch the topic:

   ```sh
   docker exec -it dca-kafka /opt/kafka/bin/kafka-console-consumer.sh \
     --bootstrap-server localhost:19092 --topic dca.dev.device.events \
     --property print.key=true --property key.separator=' | '
   ```

7. Stop Kafka with `docker compose down` (add `-v` to delete stored events).

## Run end to end

1. **Confluent Cloud.** Create a Basic cluster, then a cluster API key (Cluster
   overview, API Keys, Create key, My account). Put the cluster bootstrap server, key and secret in `.env`:

   ```sh
   KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxx.<region>.<cloud>.confluent.cloud:9092
   KAFKA_API_KEY=<key>
   KAFKA_API_SECRET=<secret>
   ```

   The producer creates `dca.<env>.device.events` with 3 partitions on first run.

2. **Databricks secrets** (scope `dca`, read by `bronze_stream`):

   ```sh
   databricks secrets create-scope dca
   databricks secrets put-secret dca kafka_bootstrap --string-value "$KAFKA_BOOTSTRAP_SERVERS"
   databricks secrets put-secret dca kafka_api_key --string-value "$KAFKA_API_KEY"
   databricks secrets put-secret dca kafka_api_secret --string-value "$KAFKA_API_SECRET"
   ```

3. **Produce events** for a few minutes (Ctrl+C to stop):

   ```sh
   ../.venv/bin/python -m producer.fleet_simulator
   ```

4. **Deploy and run** the job `run_sql_ddl -> bronze_stream -> silver_stream -> gold_refresh`:

   ```sh
   databricks bundle deploy -t dev
   databricks bundle run -t dev dca_pipeline
   ```

   Each run picks up only new Kafka offsets and new bronze rows (checkpoints in the
   `checkpoints` Volume), so it can run on any schedule.

5. **Verify** in the SQL editor:

   ```sql
   -- Bronze: every Kafka record, by partition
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

## Schema evolution

Bronze stores the raw JSON in `value`, so a new payload field is never lost on ingest.
To expose it in silver, add a new numbered file such as
`sql/06_silver_add_<field>.sql` with `ALTER TABLE ... ADD COLUMN`, add the field to
`EVENT_SCHEMA` in `silver_stream.py`, and bump `event_version` in the contract. Existing
files are never edited. On Iceberg, adding a nullable column is a metadata-only change:
no data files are rewritten, and old rows read the new column as null.

## Settings

All settings live in `.env` (see [`.env.example`](.env.example)); nothing is hardcoded.

| Variable | Default | Meaning |
|---|---|---|
| `DCA_ENV` | `dev` | Target environment, picks the topic |
| `KAFKA_BOOTSTRAP_SERVERS` | required | Broker address, `localhost:29092` for the compose Kafka |
| `KAFKA_API_KEY`, `KAFKA_API_SECRET` | empty | Confluent Cloud cluster API key; when set, the producer uses SASL_SSL |
| `DCA_KAFKA_HOST_PORT` | `29092` | Host port docker compose publishes Kafka on |
| `KAFKA_TOPIC_PARTITIONS` | `3` | Partitions if the producer must create the topic |
| `HEARTBEAT_INTERVAL_SECONDS` | `5` | Heartbeat interval for the Mac and each simulated device |
| `FLEET_DEVICE_COUNT` | `50` | Number of simulated devices |
| `FLEET_TICK_SECONDS` | `1` | How often the simulator advances every device |
| `FLEET_JOB_FAILURE_RATE` | `0.05` | Share of jobs that end in `job.failed` |
| `FLEET_RANDOM_SEED` | empty | Integer for a repeatable fleet |

## Delivery guarantees and limits

- The Kafka producer is idempotent, so broker retries do not create duplicates. A
  producer crash can still lose events that were buffered but not yet acknowledged.
  Downstream steps deduplicate on `event_id`.
- Per-device order is kept because every event is keyed by `device_id`.
- Simulator state lives in memory. A restart provisions a fresh fleet, so
  `device.provisioned` appears again for the same `device_id`s.
- On macOS, `thermal_state` comes from the CPU speed limit reported by `pmset -g therm`.
  With no throttling recorded it is `nominal`.
- The Mac sends heartbeats only; it does not emit lifecycle, session or job events.
