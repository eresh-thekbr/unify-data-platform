"""The simulated fleet is varied, contract-valid, ordered per device, and fails about 5 percent of jobs."""
import random
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

import pytest

from producer.contract import validate_event
from producer.fleet_simulator import FleetSimulator, thermal_state_for_cpu

START = datetime(2026, 12, 5, 18, 0, tzinfo=timezone.utc)
TICK = timedelta(seconds=1)


def run_simulation(tick_count: int, seed: int = 7, failure_rate: float = 0.05, device_count: int = 50):
    simulator = FleetSimulator(device_count, failure_rate, heartbeat_interval_seconds=5, rng=random.Random(seed))
    events = []
    for tick_index in range(tick_count):
        events.extend(simulator.tick(START + tick_index * TICK))
    return simulator, events


@pytest.fixture(scope="module")
def one_hour_of_events():
    return run_simulation(tick_count=3600)


def test_fleet_has_fifty_unique_devices_across_families_and_os_versions():
    simulator, _ = run_simulation(tick_count=0)
    device_ids = [device.device_id for device in simulator.devices]
    assert len(device_ids) == 50 == len(set(device_ids))
    assert {device.model.family for device in simulator.devices} == {"iphone", "ipad", "mac"}
    assert len({device.os_version for device in simulator.devices}) >= 8


def test_every_event_matches_the_contract(one_hour_of_events):
    _, events = one_hour_of_events
    for event in events:
        validate_event(event)
        assert event["source"] == "simulator"


def test_all_event_types_are_produced(one_hour_of_events):
    _, events = one_hour_of_events
    assert {event["event_type"] for event in events} == {
        "device.provisioned", "session.started", "session.ended",
        "job.started", "job.completed", "job.failed", "device.heartbeat",
    }


def test_job_failure_rate_is_about_five_percent(one_hour_of_events):
    _, events = one_hour_of_events
    outcomes = Counter(event["event_type"] for event in events if event["event_type"] in ("job.completed", "job.failed"))
    finished_jobs = outcomes["job.completed"] + outcomes["job.failed"]
    assert finished_jobs > 1000
    assert 0.03 <= outcomes["job.failed"] / finished_jobs <= 0.07


def test_failure_rate_setting_is_respected():
    _, events = run_simulation(tick_count=600, failure_rate=0.0, device_count=10)
    assert not any(event["event_type"] == "job.failed" for event in events)


def test_each_device_follows_the_lifecycle_order(one_hour_of_events):
    _, events = one_hour_of_events
    events_by_device = defaultdict(list)
    for event in events:
        events_by_device[event["device_id"]].append(event)
    for device_events in events_by_device.values():
        assert_device_lifecycle(device_events)


def assert_device_lifecycle(device_events):
    lifecycle = [event for event in device_events if event["event_type"] != "device.heartbeat"]
    assert lifecycle[0]["event_type"] == "device.provisioned"
    assert sum(event["event_type"] == "device.provisioned" for event in lifecycle) == 1
    open_session_id, open_job_id = None, None
    for event in lifecycle[1:]:
        event_type, payload = event["event_type"], event["payload"]
        if event_type == "session.started":
            assert open_session_id is None
            open_session_id = payload["session_id"]
        elif event_type == "job.started":
            assert open_job_id is None and payload["session_id"] == open_session_id
            open_job_id = payload["job_id"]
        elif event_type in ("job.completed", "job.failed"):
            assert payload["job_id"] == open_job_id and payload["session_id"] == open_session_id
            open_job_id = None
        elif event_type == "session.ended":
            assert open_job_id is None and payload["session_id"] == open_session_id
            open_session_id = None


def test_heartbeats_respect_the_interval(one_hour_of_events):
    _, events = one_hour_of_events
    heartbeat_times = defaultdict(list)
    for event in events:
        if event["event_type"] == "device.heartbeat":
            heartbeat_times[event["device_id"]].append(datetime.fromisoformat(event["event_ts"].replace("Z", "+00:00")))
    for times in heartbeat_times.values():
        gaps = [later - earlier for earlier, later in zip(times, times[1:])]
        assert all(gap >= timedelta(seconds=5) for gap in gaps)


def test_desktop_macs_report_no_battery(one_hour_of_events):
    simulator, events = one_hour_of_events
    desktop_ids = {device.device_id for device in simulator.devices if not device.model.has_battery}
    assert desktop_ids
    desktop_heartbeats = [event for event in events
                          if event["event_type"] == "device.heartbeat" and event["device_id"] in desktop_ids]
    assert desktop_heartbeats and all(event["payload"]["battery_pct"] is None for event in desktop_heartbeats)


def test_same_seed_gives_same_fleet():
    first, _ = run_simulation(tick_count=0, seed=42)
    second, _ = run_simulation(tick_count=0, seed=42)
    assert [(d.device_id, d.os_version, d.region) for d in first.devices] == \
           [(d.device_id, d.os_version, d.region) for d in second.devices]


@pytest.mark.parametrize("cpu_pct, expected_state", [(10, "nominal"), (80, "fair"), (92, "serious"), (99, "critical")])
def test_thermal_state_tracks_cpu(cpu_pct, expected_state):
    assert thermal_state_for_cpu(cpu_pct) == expected_state
