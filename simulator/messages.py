"""Kafka message builders and the emission envelope."""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from simulator.events import TrafficEvent
from simulator.model import TrafficState
from simulator.references import Sensor, Troncon

MESSAGE_NAMESPACE = uuid.UUID("1c7d6f0b-4c2e-5c6a-9f3e-8a0b5d2e4f71")

TOPIC_FLOW = "traffic.sensor.flow"
TOPIC_SPEED = "traffic.sensor.speed"
TOPIC_WEATHER = "traffic.weather"
TOPIC_EVENTS = "traffic.events"
TOPIC_DLQ = "traffic.dlq"

SENSOR_TOPICS = (TOPIC_FLOW, TOPIC_SPEED)
ALL_TOPICS = (TOPIC_FLOW, TOPIC_SPEED, TOPIC_WEATHER, TOPIC_EVENTS, TOPIC_DLQ)

LOCATION_ID = "lome-centre"
LOCATION_LATITUDE = 6.1314
LOCATION_LONGITUDE = 1.2196


@dataclass(frozen=True)
class Emission:
    """One message ready to be written to a sink."""

    topic: str
    key: str
    payload: str
    anomaly: str | None = None


def isoformat_z(ts: datetime) -> str:
    """ISO 8601 UTC with a ``Z`` suffix, as required by the contracts."""
    return ts.isoformat().replace("+00:00", "Z")


def make_event_id(seed: int, topic: str, key: str, observed_at: datetime) -> str:
    """Deterministic UUID for a message, so replays produce the same identifiers."""
    return str(
        uuid.uuid5(
            MESSAGE_NAMESPACE,
            f"lome-smart-traffic|{seed}|{topic}|{key}|{isoformat_z(observed_at)}",
        )
    )


def serialise(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def flow_payload(
    troncon: Troncon,
    state: TrafficState,
    sensor: Sensor,
    vehicle_count: int,
    share: float,
    event_id: str,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "observed_at": isoformat_z(state.observed_at),
        "sensor_id": sensor.sensor_id,
        "troncon_id": troncon.troncon_id,
        "vehicle_count_5min": vehicle_count,
        "two_wheeler_share": round(share, 3),
        "data_origin": "simulated",
    }


def speed_payload(
    troncon: Troncon,
    state: TrafficState,
    sensor: Sensor,
    speed_kmh: float,
    occupancy: float,
    event_id: str,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "observed_at": isoformat_z(state.observed_at),
        "sensor_id": sensor.sensor_id,
        "troncon_id": troncon.troncon_id,
        "average_speed_kmh": round(speed_kmh, 1),
        "occupancy_rate": round(occupancy, 3),
        "service_level": state.service_level,
        "data_origin": "simulated",
    }


def weather_payload(
    observed_at: datetime,
    temperature_c: float,
    relative_humidity_pct: int,
    precipitation_mm: float,
    wind_speed_kmh: float,
    visibility_m: int | None,
    data_origin: str,
    event_id: str,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "observed_at": isoformat_z(observed_at),
        "location_id": LOCATION_ID,
        "latitude": LOCATION_LATITUDE,
        "longitude": LOCATION_LONGITUDE,
        "temperature_c": round(float(temperature_c), 1),
        "relative_humidity_pct": relative_humidity_pct,
        "precipitation_mm": round(float(precipitation_mm), 2),
        "wind_speed_kmh": round(float(wind_speed_kmh), 1),
        "visibility_m": visibility_m,
        "data_origin": data_origin,
    }


def event_payload(event: TrafficEvent) -> dict[str, Any]:
    return event.as_payload()
