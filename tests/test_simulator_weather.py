"""Weather fixtures and the explicit synthetic-rain switch."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from conftest import WEATHER_FIXTURE

from simulator.weather import (
    FixtureWeatherProvider,
    ForceRainProvider,
    KafkaWeatherProvider,
    WeatherError,
)


def test_fixture_is_attributed_and_complete(weather_fixture: FixtureWeatherProvider) -> None:
    document = json.loads(Path(WEATHER_FIXTURE).read_text(encoding="utf-8"))
    meta = document["_meta"]
    assert meta["data_origin"] == "real"
    assert "Open-Meteo" in meta["attribution"]
    assert meta["license"] == "CC BY 4.0"
    assert len(document["hourly"]["time"]) == 24
    assert weather_fixture.first_hour == datetime(2026, 11, 16, 0, tzinfo=UTC)
    assert weather_fixture.last_hour == datetime(2026, 11, 16, 23, tzinfo=UTC)


def test_rainy_afternoon_is_present(weather_fixture: FixtureWeatherProvider) -> None:
    rainy = [weather_fixture.at(datetime(2026, 11, 16, hour, tzinfo=UTC)) for hour in range(24)]
    assert any(sample is not None and sample.precipitation_mm > 0 for sample in rainy)
    dry_hours = [sample for sample in rainy if sample is not None and sample.precipitation_mm == 0]
    assert dry_hours


def test_missing_period_returns_none(weather_fixture: FixtureWeatherProvider) -> None:
    assert weather_fixture.at(datetime(2030, 1, 1, tzinfo=UTC)) is None


def test_force_rain_marks_samples_simulated(weather_fixture: FixtureWeatherProvider) -> None:
    provider = ForceRainProvider(weather_fixture, seed=42)
    sample = provider.at(datetime(2026, 11, 16, 12, 30, tzinfo=UTC))
    assert sample.data_origin == "simulated"
    assert sample.precipitation_mm >= 3.0
    assert sample.visibility_m is not None


def test_kafka_provider_requires_bootstrap_but_not_a_live_broker() -> None:
    # Building the consumer is lazy: no connection is attempted until poll().
    provider = KafkaWeatherProvider("localhost:9092", "test-client")
    provider.close()


def test_missing_fixture_file_is_reported(tmp_path) -> None:
    with pytest.raises(OSError):
        FixtureWeatherProvider(tmp_path / "missing.json")


def test_invalid_fixture_is_reported(tmp_path) -> None:
    path = tmp_path / "bad.json"
    path.write_text(json.dumps({"hourly": {"time": []}}), encoding="utf-8")
    with pytest.raises(WeatherError):
        FixtureWeatherProvider(path)
