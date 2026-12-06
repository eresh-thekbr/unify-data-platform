"""Send real CPU, memory, battery and thermal readings from this Mac as device.heartbeat events.

Run from device_compute/:  python -m producer.mac_heartbeat [--dry-run] [--count N]
"""
from __future__ import annotations

import logging
import re
import socket
import subprocess
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psutil

from producer.config import load_settings
from producer.events import SOURCE_MAC_REAL, build_event, utc_now
from producer.publisher import EventPublisher, create_publisher
from producer.runtime import common_arguments, configure_logging, run_every, stop_on_signals

LOGGER = logging.getLogger(__name__)
CPU_SPEED_LIMIT_PATTERN = re.compile(r"CPU_Speed_Limit\s*=\s*(\d+)")
PMSET_TIMEOUT_SECONDS = 5


@dataclass(frozen=True)
class MacMetrics:
    cpu_pct: float
    mem_pct: float
    battery_pct: float | None
    thermal_state: str


def mac_device_id() -> str:
    """The Mac's hostname is its device_id."""
    return socket.gethostname()


def thermal_state_from_pmset(pmset_output: str) -> str:
    """Map macOS CPU speed limit (100 means no throttling) to the contract's thermal states."""
    match = CPU_SPEED_LIMIT_PATTERN.search(pmset_output)
    if match is None:
        return "nominal"
    speed_limit_pct = int(match.group(1))
    if speed_limit_pct >= 100:
        return "nominal"
    if speed_limit_pct >= 80:
        return "fair"
    if speed_limit_pct >= 50:
        return "serious"
    return "critical"


def read_thermal_state() -> str:
    """Ask pmset for throttling status; fall back to nominal if it is unavailable."""
    try:
        completed = subprocess.run(["pmset", "-g", "therm"], capture_output=True, text=True,
                                   timeout=PMSET_TIMEOUT_SECONDS, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return "nominal"
    return thermal_state_from_pmset(completed.stdout)


def read_battery_pct() -> float | None:
    """Battery charge, or None on a Mac without a battery."""
    battery = psutil.sensors_battery()
    return None if battery is None else round(float(battery.percent), 1)


def read_mac_metrics() -> MacMetrics:
    """Sample live system metrics; CPU is the average since the previous call."""
    return MacMetrics(
        cpu_pct=round(psutil.cpu_percent(interval=None), 1),
        mem_pct=round(psutil.virtual_memory().percent, 1),
        battery_pct=read_battery_pct(),
        thermal_state=read_thermal_state(),
    )


def build_heartbeat_event(device_id: str, metrics: MacMetrics, occurred_at: datetime) -> dict[str, Any]:
    payload = {
        "cpu_pct": metrics.cpu_pct,
        "mem_pct": metrics.mem_pct,
        "battery_pct": metrics.battery_pct,
        "thermal_state": metrics.thermal_state,
    }
    return build_event("device.heartbeat", device_id, SOURCE_MAC_REAL, payload, occurred_at)


def send_heartbeat(publisher: EventPublisher, device_id: str) -> None:
    event = build_heartbeat_event(device_id, read_mac_metrics(), utc_now())
    publisher.publish(event)
    LOGGER.info("Heartbeat %s cpu=%s mem=%s battery=%s thermal=%s", device_id,
                *(event["payload"][field] for field in ("cpu_pct", "mem_pct", "battery_pct", "thermal_state")))


def main() -> None:
    arguments = common_arguments(__doc__.splitlines()[0], "stop after N heartbeats").parse_args()
    configure_logging()
    settings = load_settings()
    device_id = mac_device_id()
    psutil.cpu_percent(interval=None)  # prime the CPU counter so the first sample is meaningful
    publisher = create_publisher(settings, arguments.dry_run)
    LOGGER.info("Mac heartbeat for %s every %ss to %s", device_id, settings.heartbeat_interval_seconds,
                "stdout" if arguments.dry_run else settings.topic)
    stopped = stop_on_signals()
    try:
        stopped.wait(1)  # let the primed CPU counter accumulate one second of load
        run_every(settings.heartbeat_interval_seconds, lambda: send_heartbeat(publisher, device_id),
                  stopped, arguments.count)
    finally:
        publisher.close()
        LOGGER.info("Stopped after %d heartbeats", publisher.published_count)


if __name__ == "__main__":
    main()
