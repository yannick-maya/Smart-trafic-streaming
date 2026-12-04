"""Deterministic, explicitly logged defect injection for pipeline testing."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import timedelta
from typing import Any

from simulator.config import AnomalyConfig
from simulator.messages import (
    SENSOR_TOPICS,
    TOPIC_EVENTS,
    TOPIC_FLOW,
    TOPIC_SPEED,
    TOPIC_WEATHER,
    Emission,
    serialise,
)
from simulator.model import stable_rng

ANOMALY_TYPES = ("duplicate", "out_of_range", "missing_field", "invalid_json", "late")
LATE_OFFSET = timedelta(minutes=20)

_OUT_OF_RANGE = {
    TOPIC_FLOW: ("vehicle_count_5min", -3),
    TOPIC_SPEED: ("average_speed_kmh", 180.0),
    TOPIC_WEATHER: ("precipitation_mm", -1.0),
    TOPIC_EVENTS: ("severity", 9),
}

_MISSING_FIELD = {
    TOPIC_FLOW: "troncon_id",
    TOPIC_SPEED: "troncon_id",
    TOPIC_WEATHER: "data_origin",
    TOPIC_EVENTS: "affected_troncon_ids",
}


class AnomalyInjector:
    """Corrupt a configurable fraction of messages in reproducible ways."""

    def __init__(
        self,
        config: AnomalyConfig,
        seed: int,
        muted_sensor_ids: frozenset[str] = frozenset(),
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.seed = seed
        self.muted_sensor_ids = muted_sensor_ids
        self.logger = logger or logging.getLogger("simulator.anomalies")
        self.counts = dict.fromkeys(ANOMALY_TYPES, 0)
        self.muted = 0

    def apply(self, topic: str, key: str, payload: Mapping[str, Any]) -> list[Emission]:
        """Return zero, one or two emissions for ``payload``."""
        sensor_id = payload.get("sensor_id")
        if (
            topic in SENSOR_TOPICS
            and isinstance(sensor_id, str)
            and sensor_id in self.muted_sensor_ids
        ):
            self.muted += 1
            return []
        rng = stable_rng(self.seed, "anomaly", topic, payload.get("event_id"))
        data = dict(payload)
        for anomaly in ANOMALY_TYPES:
            if rng.random() >= getattr(self.config, anomaly):
                continue
            self.counts[anomaly] += 1
            self.logger.debug(
                "injecting anomaly", extra={"fields": {"anomaly": anomaly, "topic": topic}}
            )
            if anomaly == "late":
                data = _make_late(data)
                return [Emission(topic, key, serialise(data), anomaly)]
            if anomaly == "missing_field":
                data.pop(_MISSING_FIELD[topic], None)
                return [Emission(topic, key, serialise(data), anomaly)]
            if anomaly == "out_of_range":
                field, value = _OUT_OF_RANGE[topic]
                data[field] = value
                return [Emission(topic, key, serialise(data), anomaly)]
            if anomaly == "invalid_json":
                return [Emission(topic, key, _corrupt_json(data), anomaly)]
            if anomaly == "duplicate":
                text = serialise(data)
                return [
                    Emission(topic, key, text),
                    Emission(topic, key, text, "duplicate"),
                ]
        return [Emission(topic, key, serialise(data))]

    def summary(self) -> dict[str, int]:
        return {**self.counts, "muted_messages": self.muted}


def _make_late(payload: dict[str, Any]) -> dict[str, Any]:
    for field in ("observed_at", "started_at", "ends_at"):
        value = payload.get(field)
        if isinstance(value, str):
            from datetime import datetime

            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            payload[field] = (parsed - LATE_OFFSET).isoformat().replace("+00:00", "Z")
    return payload


def _corrupt_json(payload: Mapping[str, Any]) -> str:
    text = serialise(payload)
    return text[: max(12, int(len(text) * 0.6))]
