"""Validate events against the JSON Schema contract in device_compute/contracts/."""
from __future__ import annotations

import json
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

CONTRACTS_DIRECTORY = Path(__file__).resolve().parents[1] / "contracts"
ENVELOPE_SCHEMA_PATH = CONTRACTS_DIRECTORY / "envelope.schema.json"
PAYLOAD_SCHEMA_DIRECTORY = CONTRACTS_DIRECTORY / "payloads"
SAMPLE_DIRECTORY = CONTRACTS_DIRECTORY / "samples"
CURRENT_EVENT_VERSION = 1


class ContractViolation(ValueError):
    """Raised when an event does not match the contract; lists every problem found."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("; ".join(problems))
        self.problems = problems


def event_types() -> tuple[str, ...]:
    """Event types allowed by the envelope schema."""
    return tuple(_load_json(ENVELOPE_SCHEMA_PATH)["properties"]["event_type"]["enum"])


def payload_schema_path(event_type: str, event_version: int) -> Path:
    """Location of the payload schema for one event type and version."""
    return PAYLOAD_SCHEMA_DIRECTORY / f"{event_type}.v{event_version}.schema.json"


def validate_event(event: Any) -> None:
    """Raise ContractViolation unless the envelope and its payload are both valid."""
    envelope_problems = _schema_problems(_envelope_validator(), event)
    if envelope_problems:
        raise ContractViolation([f"envelope: {problem}" for problem in envelope_problems])
    timestamp_problem = _event_ts_problem(event["event_ts"])
    if timestamp_problem:
        raise ContractViolation([f"envelope: {timestamp_problem}"])
    payload_validator = _payload_validator(event["event_type"], event["event_version"])
    if payload_validator is None:
        raise ContractViolation([f"no payload schema for {event['event_type']} v{event['event_version']}"])
    payload_problems = _schema_problems(payload_validator, event["payload"])
    if payload_problems:
        raise ContractViolation([f"payload: {problem}" for problem in payload_problems])


def _schema_problems(validator: Draft202012Validator, instance: Any) -> list[str]:
    errors = sorted(validator.iter_errors(instance), key=lambda error: list(error.absolute_path))
    return [f"{'/'.join(map(str, error.absolute_path)) or '<root>'}: {error.message}" for error in errors]


def _event_ts_problem(event_ts: str) -> str | None:
    """The schema pattern checks the shape; this catches impossible dates such as month 13."""
    try:
        datetime.fromisoformat(event_ts.replace("Z", "+00:00"))
    except ValueError:
        return f"event_ts: {event_ts!r} is not a real UTC timestamp"
    return None


@lru_cache(maxsize=None)
def _envelope_validator() -> Draft202012Validator:
    return _build_validator(ENVELOPE_SCHEMA_PATH)


@lru_cache(maxsize=None)
def _payload_validator(event_type: str, event_version: int) -> Draft202012Validator | None:
    schema_path = payload_schema_path(event_type, event_version)
    return _build_validator(schema_path) if schema_path.exists() else None


def _build_validator(schema_path: Path) -> Draft202012Validator:
    schema = _load_json(schema_path)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


def _load_json(path: Path) -> Any:
    return json.loads(path.read_text())
