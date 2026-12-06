"""Validate events and deliver them to Kafka (or stdout for a dry run)."""
from __future__ import annotations

import json
import logging
import sys
from typing import Any, Protocol, TextIO

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from producer.config import Settings
from producer.contract import validate_event

LOGGER = logging.getLogger(__name__)
ADMIN_TIMEOUT_SECONDS = 15
FLUSH_TIMEOUT_SECONDS = 30


class EventSink(Protocol):
    """Destination for serialized events."""

    def send(self, key: str, value: bytes) -> None: ...

    def close(self) -> None: ...


class EventPublisher:
    """Rejects any event that breaks the contract, then sends it keyed by device_id."""

    def __init__(self, sink: EventSink) -> None:
        self._sink = sink
        self.published_count = 0

    def publish(self, event: dict[str, Any]) -> None:
        validate_event(event)
        self._sink.send(event["device_id"], serialize_event(event))
        self.published_count += 1

    def close(self) -> None:
        self._sink.close()


def serialize_event(event: dict[str, Any]) -> bytes:
    """Compact UTF-8 JSON; NaN and infinity are refused because Spark and JSON Schema reject them."""
    return json.dumps(event, allow_nan=False, separators=(",", ":")).encode("utf-8")


class KafkaSink:
    """Asynchronous Kafka producer with idempotence and per-message delivery logging."""

    def __init__(self, settings: Settings) -> None:
        self._topic = settings.topic
        self._producer = Producer({
            **settings.kafka_client_config(),
            "enable.idempotence": True,
            "linger.ms": 50,
            "client.id": f"dca-producer-{settings.environment}",
        })
        self.delivery_failures = 0

    def send(self, key: str, value: bytes) -> None:
        self._producer.produce(self._topic, key=key.encode("utf-8"), value=value, on_delivery=self._on_delivery)
        self._producer.poll(0)

    def close(self) -> None:
        remaining = self._producer.flush(FLUSH_TIMEOUT_SECONDS)
        if remaining:
            LOGGER.error("%d events were not delivered before shutdown", remaining)

    def _on_delivery(self, error: KafkaError | None, message: Any) -> None:
        if error is not None:
            self.delivery_failures += 1
            LOGGER.error("Delivery failed for key %s: %s", message.key(), error)


class StdoutSink:
    """Prints one JSON event per line; used by --dry-run so no broker is needed."""

    def __init__(self, stream: TextIO = sys.stdout) -> None:
        self._stream = stream

    def send(self, key: str, value: bytes) -> None:
        self._stream.write(value.decode("utf-8") + "\n")
        self._stream.flush()

    def close(self) -> None:
        self._stream.flush()


def ensure_topic(settings: Settings) -> None:
    """Create the environment topic if absent, tolerating one that already exists."""
    admin = AdminClient(settings.kafka_client_config())
    # replication_factor=-1 uses the broker default: 1 on local Kafka, 3 on Confluent Cloud.
    new_topic = NewTopic(settings.topic, num_partitions=settings.topic_partitions, replication_factor=-1)
    future = admin.create_topics([new_topic], request_timeout=ADMIN_TIMEOUT_SECONDS)[settings.topic]
    try:
        future.result(timeout=ADMIN_TIMEOUT_SECONDS)
        LOGGER.info("Created topic %s with %d partitions", settings.topic, settings.topic_partitions)
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def create_publisher(settings: Settings, dry_run: bool) -> EventPublisher:
    """Publisher for stdout in a dry run, otherwise for the environment's Kafka topic."""
    if dry_run:
        return EventPublisher(StdoutSink())
    ensure_topic(settings)
    return EventPublisher(KafkaSink(settings))
