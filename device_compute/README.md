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

This folder holds **step 1**: the event contract, both producers, local Kafka and tests.
Later steps add Spark Scala jobs on Databricks serverless (Free Edition, catalog
`workspace`, schemas `dca_dev`, `dca_qa`, `dca_prod`) and a `databricks.yml` bundle.

## Flow

```mermaid
flowchart LR
    mac["mac_heartbeat<br/>real psutil metrics"] --> validate
    sim["fleet_simulator<br/>50 simulated devices"] --> validate
    validate{"validate against<br/>contracts/*.schema.json"} -- valid --> kafka[("Kafka<br/>dca.&lt;env&gt;.device.events<br/>key = device_id")]
    validate -- invalid --> reject["rejected, never sent"]
    kafka -.-> bronze["Databricks bronze<br/>(Iceberg)"] -.-> silver["silver"] -.-> gold["gold"]
```

Solid arrows are built in step 1. Dotted arrows are the Databricks steps that follow.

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
  pytest.ini            lets pytest run from this folder or the repo root
  docker-compose.yml    single-node Kafka (KRaft) plus topic creation
  .env.example          all settings, copy to .env
```

## Run step 1 locally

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

## Settings

All settings live in `.env` (see [`.env.example`](.env.example)); nothing is hardcoded.

| Variable | Default | Meaning |
|---|---|---|
| `DCA_ENV` | `dev` | Target environment, picks the topic |
| `KAFKA_BOOTSTRAP_SERVERS` | required | Broker address, `localhost:29092` for the compose Kafka |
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
