"""Demand, rain and service-level model behaviour."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from simulator.model import (
    CAPACITY_5MIN,
    daily_factor,
    rain_speed_factor,
    service_level,
    simulate_troncon,
    split_sensor_vehicles,
    stable_rng,
    weekday_factor,
)
from simulator.references import ReferenceNetwork

THRESHOLDS = (0.85, 0.67, 0.50, 0.40, 0.30)


def _at(hour: int, day: int = 16) -> datetime:
    return datetime(2026, 11, day, hour, 0, tzinfo=UTC)


def test_morning_and_evening_peaks_exceed_night() -> None:
    assert daily_factor(_at(8)) > daily_factor(_at(3))
    assert daily_factor(_at(18)) > daily_factor(_at(12))
    assert daily_factor(_at(8)) == pytest.approx(1.0, abs=0.05)


def test_weekend_is_quieter() -> None:
    weekday = datetime(2026, 11, 17, 8, 0, tzinfo=UTC)  # Tuesday
    saturday = datetime(2026, 11, 21, 8, 0, tzinfo=UTC)
    sunday = datetime(2026, 11, 22, 8, 0, tzinfo=UTC)
    assert weekday_factor(weekday) == 1.0
    assert weekday_factor(saturday) < weekday_factor(weekday)
    assert weekday_factor(sunday) < weekday_factor(saturday)


def test_rain_reduces_speed_monotonically() -> None:
    assert rain_speed_factor(0.0) == 1.0
    assert rain_speed_factor(0.2) < rain_speed_factor(0.0)
    assert rain_speed_factor(2.0) < rain_speed_factor(0.2)
    assert rain_speed_factor(6.0) < rain_speed_factor(2.0)


def test_service_level_thresholds() -> None:
    assert service_level(0.99, THRESHOLDS) == "A"
    assert service_level(0.70, THRESHOLDS) == "B"
    assert service_level(0.55, THRESHOLDS) == "C"
    assert service_level(0.45, THRESHOLDS) == "D"
    assert service_level(0.35, THRESHOLDS) == "E"
    assert service_level(0.10, THRESHOLDS) == "F"


def test_peak_is_more_congested_than_night(network: ReferenceNetwork) -> None:
    troncon = sorted(network.troncons.values(), key=lambda item: -item.length_m)[0]
    night = simulate_troncon(troncon, _at(3), seed=42, thresholds=THRESHOLDS)
    peak = simulate_troncon(troncon, _at(8), seed=42, thresholds=THRESHOLDS)
    assert peak.speed_kmh < night.speed_kmh
    assert peak.volume_capacity_ratio > night.volume_capacity_ratio
    assert peak.demand_vehicles > night.demand_vehicles


def test_rain_slows_traffic_at_equal_demand(network: ReferenceNetwork) -> None:
    troncon = sorted(network.troncons.values(), key=lambda item: item.troncon_id)[0]
    dry = simulate_troncon(troncon, _at(8), seed=42, thresholds=THRESHOLDS)
    wet = simulate_troncon(troncon, _at(8), seed=42, thresholds=THRESHOLDS, precipitation_mm=5.0)
    assert wet.speed_kmh < dry.speed_kmh
    assert wet.two_wheeler_share < dry.two_wheeler_share


def test_event_impact_reduces_speed(network: ReferenceNetwork) -> None:
    troncon = sorted(network.troncons.values(), key=lambda item: item.troncon_id)[0]
    baseline = simulate_troncon(troncon, _at(8), seed=42, thresholds=THRESHOLDS)
    impacted = simulate_troncon(
        troncon,
        _at(8),
        seed=42,
        thresholds=THRESHOLDS,
        speed_impacts={troncon.troncon_id: 0.5},
        demand_impacts={troncon.troncon_id: 1.2},
    )
    assert impacted.speed_kmh < baseline.speed_kmh
    assert impacted.service_level >= baseline.service_level


def test_sensor_split_is_deterministic_and_positive(network: ReferenceNetwork) -> None:
    troncon = next(iter(network.troncons.values()))
    state = simulate_troncon(troncon, _at(8), seed=42, thresholds=THRESHOLDS)
    counts = [
        split_sensor_vehicles(state.demand_vehicles, index, 2, stable_rng(42, "split", index))
        for index in range(2)
    ]
    assert counts == [
        split_sensor_vehicles(state.demand_vehicles, index, 2, stable_rng(42, "split", index))
        for index in range(2)
    ]
    assert all(count >= 0 for count in counts)
    assert sum(counts) > 0
    assert CAPACITY_5MIN[troncon.highway_class] > 0
