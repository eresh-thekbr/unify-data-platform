"""Build contract-shaped event envelopes."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from producer.contract import CURRENT_EVENT_VERSION

SOURCE_MAC_REAL = "mac_real"
SOURCE_SIMULATOR = "simulator"


def utc_now() -> datetime:
    """Current time as a timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def format_event_ts(moment: datetime) -> str:
    """Render a timezone-aware datetime as UTC ISO-8601 with millisecond precision and a Z suffix."""
    if moment.tzinfo is None:
        raise ValueError("event timestamps must be timezone-aware")
    return moment.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_id() -> str:
    """Random UUID string for event, session and job ids."""
    return str(uuid.uuid4())


def build_event(event_type: str, device_id: str, source: str, payload: dict[str, Any],
                occurred_at: datetime) -> dict[str, Any]:
    """Wrap a payload in the standard envelope. Validation happens at publish time."""
    return {
        "event_id": new_id(),
        "event_type": event_type,
        "event_version": CURRENT_EVENT_VERSION,
        "event_ts": format_event_ts(occurred_at),
        "device_id": device_id,
        "source": source,
        "payload": payload,
    }
