"""JSON Schema validation of every message before it reaches Kafka."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

from simulator.messages import (
    TOPIC_DLQ,
    TOPIC_EVENTS,
    TOPIC_FLOW,
    TOPIC_SPEED,
    TOPIC_WEATHER,
)

SCHEMA_FILES = {
    TOPIC_FLOW: "traffic.sensor.flow.schema.json",
    TOPIC_SPEED: "traffic.sensor.speed.schema.json",
    TOPIC_WEATHER: "traffic.weather.schema.json",
    TOPIC_EVENTS: "traffic.events.schema.json",
    TOPIC_DLQ: "traffic.dlq.schema.json",
}

DEFAULT_SCHEMA_DIR = Path(__file__).resolve().parent / "schemas"


class ContractError(ValueError):
    """Raised when a generated message does not satisfy its contract."""


class ContractValidator:
    """Load the committed contracts once and validate payloads against them."""

    def __init__(self, directory: Path = DEFAULT_SCHEMA_DIR) -> None:
        self.validators: dict[str, Draft202012Validator] = {}
        for topic, filename in SCHEMA_FILES.items():
            path = directory / filename
            schema = json.loads(path.read_text(encoding="utf-8"))
            self.validators[topic] = Draft202012Validator(schema, format_checker=FormatChecker())

    def validate(self, topic: str, payload: Mapping[str, Any]) -> None:
        validator = self.validators.get(topic)
        if validator is None:
            raise ContractError(f"no contract registered for topic {topic!r}")
        errors = sorted(validator.iter_errors(payload), key=lambda error: list(error.path))
        if errors:
            error = errors[0]
            location = "/".join(str(part) for part in error.path) or "<root>"
            raise ContractError(f"{topic}: {location}: {error.message}")
