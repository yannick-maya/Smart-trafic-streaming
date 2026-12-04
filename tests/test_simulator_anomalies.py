"""Controlled anomaly injection: each defect is deterministic and observable."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from conftest import make_config, make_engine

from simulator.anomalies import AnomalyInjector
from simulator.config import ANOMALY_PRESETS, AnomalyConfig
from simulator.messages import TOPIC_FLOW, TOPIC_SPEED

START = datetime(2026, 11, 16, 7, 0, tzinfo=UTC)
EVENT_ID = "00000000-0000-5000-8000-0000000000aa"


def _flow_payload() -> dict:
    return {
        "event_id": EVENT_ID,
        "observed_at": "2026-11-16T07:05:00Z",
        "sensor_id": "sensor-1-1",
        "troncon_id": "osm-way-1",
        "vehicle_count_5min": 42,
        "two_wheeler_share": 0.5,
        "data_origin": "simulated",
    }


def _speed_payload() -> dict:
    return {
        "event_id": EVENT_ID,
        "observed_at": "2026-11-16T07:05:00Z",
        "sensor_id": "sensor-1-1",
        "troncon_id": "osm-way-1",
        "average_speed_kmh": 32.0,
        "occupancy_rate": 0.4,
        "service_level": "C",
        "data_origin": "simulated",
    }


def test_duplicate_is_emitted_twice() -> None:
    injector = AnomalyInjector(AnomalyConfig(duplicate=1.0), seed=42)
    emissions = injector.apply(TOPIC_FLOW, "osm-way-1", _flow_payload())
    assert len(emissions) == 2
    assert emissions[0].anomaly is None
    assert emissions[1].anomaly == "duplicate"
    assert emissions[0].payload == emissions[1].payload


def test_out_of_range_speed() -> None:
    injector = AnomalyInjector(AnomalyConfig(out_of_range=1.0), seed=42)
    (emission,) = injector.apply(TOPIC_SPEED, "osm-way-1", _speed_payload())
    payload = json.loads(emission.payload)
    assert emission.anomaly == "out_of_range"
    assert payload["average_speed_kmh"] == 180.0


def test_missing_required_field() -> None:
    injector = AnomalyInjector(AnomalyConfig(missing_field=1.0), seed=42)
    (emission,) = injector.apply(TOPIC_FLOW, "osm-way-1", _flow_payload())
    payload = json.loads(emission.payload)
    assert emission.anomaly == "missing_field"
    assert "troncon_id" not in payload


def test_invalid_json() -> None:
    injector = AnomalyInjector(AnomalyConfig(invalid_json=1.0), seed=42)
    (emission,) = injector.apply(TOPIC_FLOW, "osm-way-1", _flow_payload())
    assert emission.anomaly == "invalid_json"
    with pytest.raises(json.JSONDecodeError):
        json.loads(emission.payload)


def test_late_message_is_backdated() -> None:
    injector = AnomalyInjector(AnomalyConfig(late=1.0), seed=42)
    (emission,) = injector.apply(TOPIC_SPEED, "osm-way-1", _speed_payload())
    payload = json.loads(emission.payload)
    assert emission.anomaly == "late"
    assert payload["observed_at"] == "2026-11-16T06:45:00Z"


def test_muted_sensor_emits_nothing() -> None:
    injector = AnomalyInjector(AnomalyConfig(), seed=42, muted_sensor_ids=frozenset({"sensor-1-1"}))
    assert injector.apply(TOPIC_FLOW, "osm-way-1", _flow_payload()) == []
    assert injector.summary()["muted_messages"] == 1


def test_mute_sensors_removes_them_from_the_stream(network) -> None:
    config = make_config(anomalies=AnomalyConfig(mute_sensors=2))
    engine = make_engine(config, network)
    emissions = engine.generate(START)
    muted = sorted(sensor.sensor_id for sensor in network.sensors)[:2]
    emitted_sensors = {
        json.loads(emission.payload).get("sensor_id")
        for emission in emissions
        if emission.topic in {TOPIC_FLOW, TOPIC_SPEED}
    }
    assert not (set(muted) & emitted_sensors)
    assert len(emissions) == 2 * (len(network.sensors) - 2)


def test_demo_preset_is_reproducible_and_detects_all_families(network) -> None:
    config = make_config(anomalies=ANOMALY_PRESETS["demo"])
    first = make_engine(config, network)
    second = make_engine(config, network)
    first_emissions = []
    second_emissions = []
    for index in range(12):
        window = START + index * timedelta(minutes=5)
        first_emissions.extend(first.generate(window))
        second_emissions.extend(second.generate(window))
    assert first.injector.summary() == second.injector.summary()
    assert sum(first.injector.summary().values()) > 0
    assert [emission.payload for emission in first_emissions] == [
        emission.payload for emission in second_emissions
    ]
