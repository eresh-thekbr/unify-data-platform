"""Simulate a fleet of lab devices emitting lifecycle, session, job and heartbeat events.

Each device moves through: provisioned -> session started -> jobs (completed or failed) -> session ended,
and sends a heartbeat on the configured interval. Events for one device are always in lifecycle order.

Run from device_compute/:  python -m producer.fleet_simulator [--dry-run] [--count N]
"""
from __future__ import annotations

import logging
import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from producer.config import Settings, load_settings
from producer.events import SOURCE_SIMULATOR, build_event, new_id, utc_now
from producer.publisher import EventPublisher, create_publisher
from producer.runtime import common_arguments, configure_logging, run_every, stop_on_signals

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class DeviceModel:
    family: str
    name: str
    os_versions: tuple[str, ...]
    has_battery: bool = True


DEVICE_MODELS = (
    DeviceModel("iphone", "iPhone 16 Pro", ("iOS 18.0", "iOS 18.1", "iOS 18.2")),
    DeviceModel("iphone", "iPhone 15", ("iOS 17.6", "iOS 18.1")),
    DeviceModel("iphone", "iPhone 14", ("iOS 17.5", "iOS 17.6", "iOS 18.0")),
    DeviceModel("ipad", "iPad Pro 13-inch (M4)", ("iPadOS 17.5", "iPadOS 18.1")),
    DeviceModel("ipad", "iPad Air (M2)", ("iPadOS 17.6", "iPadOS 18.0")),
    DeviceModel("mac", "MacBook Pro 14-inch (M3)", ("macOS 14.6", "macOS 15.1")),
    DeviceModel("mac", "Mac mini (M2)", ("macOS 14.7", "macOS 15.0"), has_battery=False),
    DeviceModel("mac", "Mac Studio (M2 Max)", ("macOS 15.1",), has_battery=False),
)
REGIONS = ("us-west-2", "us-east-1", "eu-west-1", "ap-south-1")
TEAMS = ("camera", "maps", "health", "wallet", "siri", "photos")
JOB_DURATION_RANGES_SEC = {
    "unit_test": (5, 40),
    "build_install": (10, 60),
    "ui_test": (20, 120),
    "perf_benchmark": (60, 300),
    "battery_drain": (120, 600),
}
FAILURE_REASONS = ("device_disconnected", "test_timeout", "assertion_failed", "thermal_throttle", "install_error")
PROVISION_DURATION_RANGE_SEC = (30, 300)

# Per-tick probabilities that keep the fleet busy without every device acting at once.
PROVISION_PROBABILITY = 0.3
SESSION_START_PROBABILITY = 0.25
JOB_START_PROBABILITY = 0.5
SESSION_END_PROBABILITY = 0.15


@dataclass
class RunningJob:
    job_id: str
    job_type: str
    started_at: datetime
    ends_at: datetime
    will_fail: bool


@dataclass
class SimulatedDevice:
    device_id: str
    model: DeviceModel
    os_version: str
    region: str
    provisioned: bool = False
    session_id: str | None = None
    team: str | None = None
    jobs_in_session: int = 0
    running_job: RunningJob | None = None
    battery_pct: float | None = None
    last_heartbeat_at: datetime | None = None


def build_fleet(device_count: int, rng: random.Random) -> list[SimulatedDevice]:
    """Create devices round-robin across models so every family and several OS versions appear."""
    family_counters: dict[str, int] = {}
    fleet = []
    for index in range(device_count):
        model = DEVICE_MODELS[index % len(DEVICE_MODELS)]
        family_counters[model.family] = family_counters.get(model.family, 0) + 1
        fleet.append(SimulatedDevice(
            device_id=f"sim-{model.family}-{family_counters[model.family]:03d}",
            model=model,
            os_version=rng.choice(model.os_versions),
            region=rng.choice(REGIONS),
            battery_pct=round(rng.uniform(40, 100), 1) if model.has_battery else None,
        ))
    return fleet


class FleetSimulator:
    """Advances every device one step per tick and returns the events produced."""

    def __init__(self, device_count: int, job_failure_rate: float, heartbeat_interval_seconds: float,
                 rng: random.Random) -> None:
        self._rng = rng
        self._job_failure_rate = job_failure_rate
        self._heartbeat_interval = timedelta(seconds=heartbeat_interval_seconds)
        self.devices = build_fleet(device_count, rng)

    @classmethod
    def from_settings(cls, settings: Settings) -> FleetSimulator:
        return cls(settings.fleet_device_count, settings.fleet_job_failure_rate,
                   settings.heartbeat_interval_seconds, random.Random(settings.fleet_random_seed))

    def tick(self, now: datetime) -> list[dict[str, Any]]:
        events = []
        for device in self.devices:
            events.extend(self._advance_device(device, now))
        return events

    def _advance_device(self, device: SimulatedDevice, now: datetime) -> list[dict[str, Any]]:
        events = []
        lifecycle_event = self._next_lifecycle_event(device, now)
        if lifecycle_event is not None:
            events.append(lifecycle_event)
        if device.provisioned and self._heartbeat_due(device, now):
            events.append(self._heartbeat(device, now))
        return events

    def _next_lifecycle_event(self, device: SimulatedDevice, now: datetime) -> dict[str, Any] | None:
        if not device.provisioned:
            return self._provision(device, now) if self._chance(PROVISION_PROBABILITY) else None
        if device.session_id is None:
            return self._start_session(device, now) if self._chance(SESSION_START_PROBABILITY) else None
        if device.running_job is not None:
            return self._finish_job(device, now) if now >= device.running_job.ends_at else None
        if device.jobs_in_session > 0 and self._chance(SESSION_END_PROBABILITY):
            return self._end_session(device, now)
        return self._start_job(device, now) if self._chance(JOB_START_PROBABILITY) else None

    def _provision(self, device: SimulatedDevice, now: datetime) -> dict[str, Any]:
        device.provisioned = True
        payload = {
            "model": device.model.name,
            "os_version": device.os_version,
            "region": device.region,
            "provision_duration_sec": round(self._rng.uniform(*PROVISION_DURATION_RANGE_SEC), 1),
        }
        return self._event("device.provisioned", device, payload, now)

    def _start_session(self, device: SimulatedDevice, now: datetime) -> dict[str, Any]:
        device.session_id = new_id()
        device.team = self._rng.choice(TEAMS)
        device.jobs_in_session = 0
        return self._event("session.started", device, self._session_payload(device), now)

    def _end_session(self, device: SimulatedDevice, now: datetime) -> dict[str, Any]:
        event = self._event("session.ended", device, self._session_payload(device), now)
        device.session_id = None
        device.team = None
        return event

    def _start_job(self, device: SimulatedDevice, now: datetime) -> dict[str, Any]:
        job_type = self._rng.choice(tuple(JOB_DURATION_RANGES_SEC))
        planned_duration_sec = self._rng.uniform(*JOB_DURATION_RANGES_SEC[job_type])
        will_fail = self._chance(self._job_failure_rate)
        if will_fail:  # failures usually cut a job short
            planned_duration_sec *= self._rng.uniform(0.1, 0.9)
        device.running_job = RunningJob(new_id(), job_type, now, now + timedelta(seconds=planned_duration_sec), will_fail)
        device.jobs_in_session += 1
        return self._event("job.started", device, self._job_payload(device, device.running_job, None), now)

    def _finish_job(self, device: SimulatedDevice, now: datetime) -> dict[str, Any]:
        job = device.running_job
        device.running_job = None
        duration_sec = round((now - job.started_at).total_seconds(), 1)
        payload = self._job_payload(device, job, duration_sec)
        if job.will_fail:
            payload["failure_reason"] = self._rng.choice(FAILURE_REASONS)
            return self._event("job.failed", device, payload, now)
        return self._event("job.completed", device, payload, now)

    def _heartbeat_due(self, device: SimulatedDevice, now: datetime) -> bool:
        return device.last_heartbeat_at is None or now - device.last_heartbeat_at >= self._heartbeat_interval

    def _heartbeat(self, device: SimulatedDevice, now: datetime) -> dict[str, Any]:
        device.last_heartbeat_at = now
        busy = device.running_job is not None
        cpu_pct = self._rng.uniform(55, 98) if busy else self._rng.uniform(2, 20)
        mem_pct = self._rng.uniform(50, 90) if busy else self._rng.uniform(25, 50)
        self._update_battery(device, busy)
        payload = {
            "cpu_pct": round(cpu_pct, 1),
            "mem_pct": round(mem_pct, 1),
            "battery_pct": device.battery_pct,
            "thermal_state": thermal_state_for_cpu(cpu_pct),
        }
        return self._event("device.heartbeat", device, payload, now)

    def _update_battery(self, device: SimulatedDevice, busy: bool) -> None:
        """Drain while a job runs, recharge on the lab charger while idle."""
        if device.battery_pct is None:
            return
        change = -self._rng.uniform(0.2, 1.0) if busy else self._rng.uniform(0.1, 0.5)
        device.battery_pct = round(min(100.0, max(1.0, device.battery_pct + change)), 1)

    @staticmethod
    def _session_payload(device: SimulatedDevice) -> dict[str, Any]:
        return {"session_id": device.session_id, "team": device.team}

    @staticmethod
    def _job_payload(device: SimulatedDevice, job: RunningJob, duration_sec: float | None) -> dict[str, Any]:
        return {"job_id": job.job_id, "session_id": device.session_id, "job_type": job.job_type,
                "duration_sec": duration_sec}

    @staticmethod
    def _event(event_type: str, device: SimulatedDevice, payload: dict[str, Any], now: datetime) -> dict[str, Any]:
        return build_event(event_type, device.device_id, SOURCE_SIMULATOR, payload, now)

    def _chance(self, probability: float) -> bool:
        return self._rng.random() < probability


def thermal_state_for_cpu(cpu_pct: float) -> str:
    if cpu_pct >= 97:
        return "critical"
    if cpu_pct >= 90:
        return "serious"
    if cpu_pct >= 75:
        return "fair"
    return "nominal"


def publish_tick(simulator: FleetSimulator, publisher: EventPublisher) -> None:
    events = simulator.tick(utc_now())
    for event in events:
        publisher.publish(event)
    if events:
        LOGGER.info("Tick sent %d events (%d total)", len(events), publisher.published_count)


def main() -> None:
    arguments = common_arguments(__doc__.splitlines()[0], "stop after N ticks").parse_args()
    configure_logging()
    settings = load_settings()
    simulator = FleetSimulator.from_settings(settings)
    publisher = create_publisher(settings, arguments.dry_run)
    LOGGER.info("Simulating %d devices, tick %ss, failure rate %.0f%%, to %s", len(simulator.devices),
                settings.fleet_tick_seconds, settings.fleet_job_failure_rate * 100,
                "stdout" if arguments.dry_run else settings.topic)
    stopped = stop_on_signals()
    try:
        run_every(settings.fleet_tick_seconds, lambda: publish_tick(simulator, publisher), stopped, arguments.count)
    finally:
        publisher.close()
        LOGGER.info("Stopped after %d events", publisher.published_count)


if __name__ == "__main__":
    main()
