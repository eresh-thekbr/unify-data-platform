"""Contract files are complete, samples are valid, and invalid events are rejected."""
import copy
import json

import pytest

from producer.contract import (SAMPLE_DIRECTORY, ContractViolation, event_types, payload_schema_path,
                               validate_event)

EXPECTED_EVENT_TYPES = {
    "device.provisioned", "session.started", "session.ended",
    "job.started", "job.completed", "job.failed", "device.heartbeat",
}


def load_sample(event_type: str) -> dict:
    return json.loads((SAMPLE_DIRECTORY / f"{event_type}.json").read_text())


def test_envelope_lists_exactly_the_contract_event_types():
    assert set(event_types()) == EXPECTED_EVENT_TYPES


@pytest.mark.parametrize("event_type", sorted(EXPECTED_EVENT_TYPES))
def test_every_event_type_has_a_payload_schema_and_valid_sample(event_type):
    assert payload_schema_path(event_type, 1).exists()
    sample = load_sample(event_type)
    assert sample["event_type"] == event_type
    validate_event(sample)


@pytest.mark.parametrize("missing_field", ["event_id", "event_type", "event_version", "event_ts",
                                           "device_id", "source", "payload"])
def test_missing_envelope_field_is_rejected(missing_field):
    event = load_sample("device.heartbeat")
    del event[missing_field]
    with pytest.raises(ContractViolation, match=missing_field):
        validate_event(event)


@pytest.mark.parametrize("field_name, bad_value", [
    ("event_id", "not-a-uuid"),
    ("event_type", "device.exploded"),
    ("event_version", "1"),
    ("event_ts", "2026-12-05T18:00:00+02:00"),
    ("event_ts", "2026-12-05 18:00:00Z"),
    ("event_ts", "2026-13-05T18:00:00Z"),
    ("device_id", ""),
    ("source", "laptop"),
    ("payload", []),
])
def test_invalid_envelope_values_are_rejected(field_name, bad_value):
    event = load_sample("device.heartbeat")
    event[field_name] = bad_value
    with pytest.raises(ContractViolation):
        validate_event(event)


def test_unknown_envelope_field_is_rejected():
    event = load_sample("device.heartbeat")
    event["extra"] = True
    with pytest.raises(ContractViolation, match="extra"):
        validate_event(event)


def test_unknown_event_version_is_rejected():
    event = load_sample("device.heartbeat")
    event["event_version"] = 2
    with pytest.raises(ContractViolation, match="no payload schema"):
        validate_event(event)


@pytest.mark.parametrize("event_type, payload_change", [
    ("device.heartbeat", {"cpu_pct": 150}),
    ("device.heartbeat", {"mem_pct": -1}),
    ("device.heartbeat", {"thermal_state": "warm"}),
    ("device.heartbeat", {"unexpected": 1}),
    ("device.provisioned", {"os_version": "18.1"}),
    ("device.provisioned", {"provision_duration_sec": -5}),
    ("session.started", {"session_id": "abc"}),
    ("job.started", {"duration_sec": 12.0}),
    ("job.completed", {"failure_reason": "assertion_failed"}),
    ("job.completed", {"duration_sec": None}),
])
def test_invalid_payload_values_are_rejected(event_type, payload_change):
    event = load_sample(event_type)
    event["payload"].update(payload_change)
    with pytest.raises(ContractViolation, match="payload"):
        validate_event(event)


def test_failed_job_requires_failure_reason():
    event = load_sample("job.failed")
    del event["payload"]["failure_reason"]
    with pytest.raises(ContractViolation, match="failure_reason"):
        validate_event(event)


def test_heartbeat_allows_null_battery_for_devices_without_one():
    event = load_sample("device.heartbeat")
    event["payload"]["battery_pct"] = None
    validate_event(event)


def test_payload_of_another_type_is_rejected():
    event = load_sample("session.started")
    event["payload"] = copy.deepcopy(load_sample("device.heartbeat")["payload"])
    with pytest.raises(ContractViolation):
        validate_event(event)
