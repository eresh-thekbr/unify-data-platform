"""Environment-driven settings shared by both producers."""
from __future__ import annotations

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

DEVICE_COMPUTE_ROOT = Path(__file__).resolve().parents[1]
SUPPORTED_ENVIRONMENTS = ("dev", "qa", "prod")
TOPIC_TEMPLATE = "dca.{environment}.device.events"


@dataclass(frozen=True)
class Settings:
    """Validated producer configuration for one target environment."""

    environment: str
    bootstrap_servers: str
    kafka_api_key: str
    kafka_api_secret: str = field(repr=False)
    topic_partitions: int
    heartbeat_interval_seconds: float
    fleet_device_count: int
    fleet_tick_seconds: float
    fleet_job_failure_rate: float
    fleet_random_seed: int | None

    def kafka_client_config(self) -> dict[str, str]:
        """Kafka connection settings; SASL_SSL is used when an API key is set (Confluent Cloud)."""
        client_config = {"bootstrap.servers": self.bootstrap_servers}
        if self.kafka_api_key:
            client_config.update({
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": self.kafka_api_key,
                "sasl.password": self.kafka_api_secret,
            })
        return client_config

    @property
    def topic(self) -> str:
        """Kafka topic for this environment, as fixed by the event contract."""
        return TOPIC_TEMPLATE.format(environment=self.environment)

    @classmethod
    def from_environment(cls, environ: Mapping[str, str] = os.environ) -> Settings:
        """Build settings from environment variables and reject invalid values early."""
        environment = environ.get("DCA_ENV", "dev").strip().lower()
        if environment not in SUPPORTED_ENVIRONMENTS:
            raise ValueError(f"DCA_ENV must be one of {', '.join(SUPPORTED_ENVIRONMENTS)}, got {environment!r}")
        bootstrap_servers = environ.get("KAFKA_BOOTSTRAP_SERVERS", "").strip()
        if not bootstrap_servers:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS is required; copy .env.example to .env")
        if environ.get("KAFKA_API_KEY", "").strip() and not environ.get("KAFKA_API_SECRET", "").strip():
            raise ValueError("KAFKA_API_SECRET is required when KAFKA_API_KEY is set")
        seed_text = environ.get("FLEET_RANDOM_SEED", "").strip()
        return cls(
            environment=environment,
            bootstrap_servers=bootstrap_servers,
            kafka_api_key=environ.get("KAFKA_API_KEY", "").strip(),
            kafka_api_secret=environ.get("KAFKA_API_SECRET", "").strip(),
            topic_partitions=_positive_int(environ, "KAFKA_TOPIC_PARTITIONS", "3"),
            heartbeat_interval_seconds=_positive_float(environ, "HEARTBEAT_INTERVAL_SECONDS", "5"),
            fleet_device_count=_positive_int(environ, "FLEET_DEVICE_COUNT", "50"),
            fleet_tick_seconds=_positive_float(environ, "FLEET_TICK_SECONDS", "1"),
            fleet_job_failure_rate=_probability(environ, "FLEET_JOB_FAILURE_RATE", "0.05"),
            fleet_random_seed=int(seed_text) if seed_text else None,
        )


def load_settings() -> Settings:
    """Read device_compute/.env (exported variables win) and return validated settings."""
    load_dotenv(DEVICE_COMPUTE_ROOT / ".env")
    return Settings.from_environment()


def _positive_float(environ: Mapping[str, str], name: str, default: str) -> float:
    value = float(environ.get(name, default))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive number")
    return value


def _positive_int(environ: Mapping[str, str], name: str, default: str) -> int:
    value = int(environ.get(name, default))
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def _probability(environ: Mapping[str, str], name: str, default: str) -> float:
    value = float(environ.get(name, default))
    if not 0 <= value <= 1:
        raise ValueError(f"{name} must be between 0 and 1")
    return value
