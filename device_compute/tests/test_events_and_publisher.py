"""Envelope building, settings and publishing behave as the contract expects."""
import io
import json
from datetime import datetime, timedelta, timezone

import pytest

from producer.config import Settings
from producer.contract import ContractViolation
from producer.events import SOURCE_SIMULATOR, build_event, format_event_ts
from producer.publisher import EventPublisher, StdoutSink, serialize_event

HEARTBEAT_PAYLOAD = {"cpu_pct": 10.0, "mem_pct": 40.0, "battery_pct": None, "thermal_state": "nominal"}


class RecordingSink:
    def __init__(self):
        self.messages = []

    def send(self, key, value):
        self.messages.append((key, value))

    def close(self):
        pass


def test_event_ts_is_converted_to_utc_with_z_suffix():
    pacific_time = datetime(2026, 12, 5, 10, 0, 0, 123456, tzinfo=timezone(timedelta(hours=-8)))
    assert format_event_ts(pacific_time) == "2026-12-05T18:00:00.123Z"


def test_naive_timestamps_are_refused():
    with pytest.raises(ValueError):
        format_event_ts(datetime(2026, 12, 5, 18, 0, 0))


def test_build_event_fills_the_envelope():
    occurred_at = datetime(2026, 12, 5, 18, 0, tzinfo=timezone.utc)
    first = build_event("device.heartbeat", "sim-mac-001", SOURCE_SIMULATOR, HEARTBEAT_PAYLOAD, occurred_at)
    second = build_event("device.heartbeat", "sim-mac-001", SOURCE_SIMULATOR, HEARTBEAT_PAYLOAD, occurred_at)
    assert first["event_version"] == 1
    assert first["event_ts"] == "2026-12-05T18:00:00.000Z"
    assert first["event_id"] != second["event_id"]


def test_publisher_keys_messages_by_device_id():
    sink = RecordingSink()
    event = build_event("device.heartbeat", "sim-ipad-003", SOURCE_SIMULATOR, HEARTBEAT_PAYLOAD,
                        datetime.now(timezone.utc))
    EventPublisher(sink).publish(event)
    key, value = sink.messages[0]
    assert key == "sim-ipad-003"
    assert json.loads(value) == event


def test_publisher_sends_nothing_when_contract_is_broken():
    sink = RecordingSink()
    publisher = EventPublisher(sink)
    bad_event = build_event("device.heartbeat", "sim-ipad-003", SOURCE_SIMULATOR,
                            {**HEARTBEAT_PAYLOAD, "cpu_pct": 400}, datetime.now(timezone.utc))
    with pytest.raises(ContractViolation):
        publisher.publish(bad_event)
    assert sink.messages == []
    assert publisher.published_count == 0


def test_serializer_refuses_nan():
    with pytest.raises(ValueError):
        serialize_event({"value": float("nan")})


def test_stdout_sink_writes_one_line_per_event():
    stream = io.StringIO()
    StdoutSink(stream).send("device", b'{"a":1}')
    assert stream.getvalue() == '{"a":1}\n'


@pytest.mark.parametrize("environment", ["dev", "qa", "prod"])
def test_topic_follows_environment(environment):
    settings = Settings.from_environment({"DCA_ENV": environment, "KAFKA_BOOTSTRAP_SERVERS": "localhost:29092"})
    assert settings.topic == f"dca.{environment}.device.events"


def test_settings_defaults():
    settings = Settings.from_environment({"KAFKA_BOOTSTRAP_SERVERS": "localhost:29092"})
    assert settings.environment == "dev"
    assert settings.heartbeat_interval_seconds == 5
    assert settings.fleet_device_count == 50
    assert settings.fleet_job_failure_rate == 0.05
    assert settings.fleet_random_seed is None


@pytest.mark.parametrize("overrides", [
    {"DCA_ENV": "staging"},
    {"KAFKA_BOOTSTRAP_SERVERS": ""},
    {"HEARTBEAT_INTERVAL_SECONDS": "0"},
    {"HEARTBEAT_INTERVAL_SECONDS": "nan"},
    {"FLEET_DEVICE_COUNT": "-1"},
    {"FLEET_JOB_FAILURE_RATE": "1.5"},
])
def test_invalid_settings_are_rejected(overrides):
    with pytest.raises(ValueError):
        Settings.from_environment({"KAFKA_BOOTSTRAP_SERVERS": "localhost:29092", **overrides})


def test_local_kafka_uses_plaintext():
    settings = Settings.from_environment({"KAFKA_BOOTSTRAP_SERVERS": "localhost:29092"})
    assert settings.kafka_client_config() == {"bootstrap.servers": "localhost:29092"}


def test_api_key_switches_to_sasl_ssl():
    settings = Settings.from_environment({"KAFKA_BOOTSTRAP_SERVERS": "pkc-1.confluent.cloud:9092",
                                          "KAFKA_API_KEY": "key", "KAFKA_API_SECRET": "secret"})
    client_config = settings.kafka_client_config()
    assert client_config["security.protocol"] == "SASL_SSL"
    assert client_config["sasl.mechanisms"] == "PLAIN"
    assert (client_config["sasl.username"], client_config["sasl.password"]) == ("key", "secret")


def test_api_key_without_secret_is_rejected():
    with pytest.raises(ValueError):
        Settings.from_environment({"KAFKA_BOOTSTRAP_SERVERS": "pkc-1.confluent.cloud:9092", "KAFKA_API_KEY": "key"})
