"""Shared fixtures for simulator tests (offline, deterministic, no Kafka)."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from simulator.config import SimulatorConfig
from simulator.events import EventSchedule
from simulator.pipeline import SimulationEngine
from simulator.references import ReferenceNetwork
from simulator.weather import FixtureWeatherProvider, NullWeatherProvider

ROOT = Path(__file__).resolve().parents[1]
REFERENCE_DIR = ROOT / "data" / "reference"
WEATHER_FIXTURE = ROOT / "data" / "fixtures" / "weather" / "open-meteo-lome-2026-11-16.json"


@pytest.fixture(scope="session")
def network() -> ReferenceNetwork:
    return ReferenceNetwork.load(REFERENCE_DIR)


@pytest.fixture(scope="session")
def weather_fixture() -> FixtureWeatherProvider:
    return FixtureWeatherProvider(WEATHER_FIXTURE)


def make_config(**overrides) -> SimulatorConfig:
    base = SimulatorConfig(
        mode="replay",
        seed=42,
        speed=120.0,
        duration=timedelta(minutes=30),
        start_at=datetime(2026, 11, 16, 6, 0, tzinfo=UTC),
        sink="stdout",
        weather_source="none",
        events_per_hour=0.0,
    )
    config = replace(base, **overrides)
    config.validate()
    return config


@pytest.fixture
def config() -> SimulatorConfig:
    return make_config()


def make_engine(
    config: SimulatorConfig,
    network: ReferenceNetwork,
    weather=None,
    schedule: EventSchedule | None = None,
) -> SimulationEngine:
    weather = weather or NullWeatherProvider()
    if schedule is None:
        start = config.start_at or datetime(2026, 11, 16, tzinfo=UTC)
        schedule = EventSchedule.generate(
            network,
            start,
            start + config.duration,
            config.events_per_hour,
            config.seed,
        )
    return SimulationEngine(config, network, weather, schedule)
