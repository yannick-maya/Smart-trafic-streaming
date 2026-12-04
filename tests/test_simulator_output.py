"""Generated messages: contracts, determinism and five-minute grain."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta

from conftest import make_config, make_engine

from simulator.messages import (
    TOPIC_EVENTS,
    TOPIC_FLOW,
    TOPIC_SPEED,
    TOPIC_WEATHER,
)
from simulator.schemas import ContractError, ContractValidator
from simulator.weather import FixtureWeatherProvider, ForceRainProvider

START = datetime(2026, 11, 16, 7, 0, tzinfo=UTC)


def test_one_flow_and_one_speed_message_per_sensor(config, network) -> None:
    engine = make_engine(config, network)
    emissions = engine.generate(START)
    assert len(emissions) == 2 * len(network.sensors)
    assert {emission.topic for emission in emissions} == {TOPIC_FLOW, TOPIC_SPEED}
    validator = ContractValidator()
    for emission in emissions:
        validator.validate(emission.topic, json.loads(emission.payload))
        assert emission.anomaly is None


def test_observed_at_is_the_end_of_the_five_minute_window(config, network) -> None:
    emissions = make_engine(config, network).generate(START)
    for emission in emissions:
        payload = json.loads(emission.payload)
        assert payload["observed_at"] == "2026-11-16T07:05:00Z"
        assert payload["data_origin"] == "simulated"
        assert str(uuid.UUID(payload["event_id"])) == payload["event_id"]


def test_same_seed_produces_identical_output(config, network) -> None:
    first = make_engine(config, network).generate(START)
    second = make_engine(config, network).generate(START)
    assert [item.payload for item in first] == [item.payload for item in second]
    assert [item.key for item in first] == [item.key for item in second]


def test_different_seed_changes_the_values(network) -> None:
    first = make_engine(make_config(seed=1), network).generate(START)
    second = make_engine(make_config(seed=2), network).generate(START)
    assert [item.payload for item in first] != [item.payload for item in second]


def test_weather_is_not_emitted_without_force_rain(network, weather_fixture) -> None:
    config = make_config(weather_source="fixture")
    engine = make_engine(config, network, weather=weather_fixture)
    emissions = engine.generate(START)
    assert TOPIC_WEATHER not in {item.topic for item in emissions}


def test_force_rain_emits_explicitly_simulated_weather(network, weather_fixture) -> None:
    config = make_config(weather_source="fixture", force_rain=True)
    weather = ForceRainProvider(weather_fixture, seed=config.seed)
    emissions = make_engine(config, network, weather=weather).generate(START)
    weather_messages = [item for item in emissions if item.topic == TOPIC_WEATHER]
    assert len(weather_messages) == 1
    payload = json.loads(weather_messages[0].payload)
    assert payload["data_origin"] == "simulated"
    assert payload["precipitation_mm"] > 0
    ContractValidator().validate(TOPIC_WEATHER, payload)


def test_events_are_emitted_when_scheduled(network) -> None:
    config = make_config(events_per_hour=4.0, duration=timedelta(hours=2))
    engine = make_engine(config, network)
    emissions = []
    for index in range(config.windows):
        emissions.extend(engine.generate(START + index * timedelta(minutes=5)))
    event_messages = [item for item in emissions if item.topic == TOPIC_EVENTS]
    assert event_messages
    validator = ContractValidator()
    for message in event_messages:
        payload = json.loads(message.payload)
        validator.validate(TOPIC_EVENTS, payload)
        assert set(payload["affected_troncon_ids"]) <= set(network.troncons)


def test_unknown_topic_is_rejected() -> None:
    try:
        ContractValidator().validate("traffic.unknown", {})
    except ContractError as exc:
        assert "no contract" in str(exc)
    else:  # pragma: no cover - defensive
        raise AssertionError("unknown topic was accepted")


def test_fixture_weather_provider_is_real_and_rainy(weather_fixture) -> None:
    assert isinstance(weather_fixture, FixtureWeatherProvider)
    sample = weather_fixture.at(datetime(2026, 11, 16, 12, 40, tzinfo=UTC))
    assert sample is not None
    assert sample.observed_at == datetime(2026, 11, 16, 12, 0, tzinfo=UTC)
    assert sample.data_origin == "real"
    assert sample.precipitation_mm > 0
