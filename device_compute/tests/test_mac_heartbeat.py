"""Mac heartbeats carry real readings and match the contract."""
import socket
from datetime import datetime, timezone

import pytest

from producer.contract import validate_event
from producer.mac_heartbeat import (MacMetrics, build_heartbeat_event, mac_device_id, read_mac_metrics,
                                    thermal_state_from_pmset)

NOW = datetime(2026, 12, 5, 18, 0, tzinfo=timezone.utc)


def test_device_id_is_the_hostname():
    assert mac_device_id() == socket.gethostname()


def test_heartbeat_event_matches_contract():
    metrics = MacMetrics(cpu_pct=23.4, mem_pct=71.2, battery_pct=86.0, thermal_state="nominal")
    event = build_heartbeat_event("lab-macbook-pro.local", metrics, NOW)
    validate_event(event)
    assert event["source"] == "mac_real"
    assert event["event_type"] == "device.heartbeat"
    assert event["payload"]["cpu_pct"] == 23.4


def test_heartbeat_without_battery_matches_contract():
    metrics = MacMetrics(cpu_pct=5.0, mem_pct=30.0, battery_pct=None, thermal_state="nominal")
    validate_event(build_heartbeat_event("lab-mac-mini.local", metrics, NOW))


def test_live_metrics_from_this_machine_are_within_range():
    metrics = read_mac_metrics()
    assert 0 <= metrics.cpu_pct <= 100
    assert 0 < metrics.mem_pct <= 100
    assert metrics.battery_pct is None or 0 <= metrics.battery_pct <= 100
    validate_event(build_heartbeat_event(mac_device_id(), metrics, NOW))


@pytest.mark.parametrize("pmset_output, expected_state", [
    ("Note: No thermal warning level has been recorded", "nominal"),
    ("CPU_Scheduler_Limit = 100\nCPU_Available_CPUs = 8\nCPU_Speed_Limit = 100", "nominal"),
    ("CPU_Speed_Limit = 85", "fair"),
    ("CPU_Speed_Limit = 60", "serious"),
    ("CPU_Speed_Limit = 30", "critical"),
])
def test_thermal_state_from_pmset(pmset_output, expected_state):
    assert thermal_state_from_pmset(pmset_output) == expected_state
