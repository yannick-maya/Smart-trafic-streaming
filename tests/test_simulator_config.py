"""Configuration precedence, duration parsing and validation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from conftest import make_config

from simulator.config import (
    ANOMALY_PRESETS,
    ConfigError,
    SimulatorConfig,
    config_from_env,
    load_config_file,
    parse_bool,
    parse_duration,
    parse_timestamp,
    resolve_config,
)


def test_parse_duration_units() -> None:
    assert parse_duration("90s") == timedelta(seconds=90)
    assert parse_duration("30m") == timedelta(minutes=30)
    assert parse_duration("2h") == timedelta(hours=2)
    assert parse_duration("1d") == timedelta(days=1)
    assert parse_duration(45) == timedelta(minutes=45)


@pytest.mark.parametrize("value", ["0m", "abc", "-5m", "", "10x"])
def test_parse_duration_rejects_invalid_values(value: str) -> None:
    with pytest.raises(ConfigError):
        parse_duration(value)


def test_parse_timestamp_requires_offset() -> None:
    parsed = parse_timestamp("2026-11-16T06:00:00Z")
    assert parsed == datetime(2026, 11, 16, 6, tzinfo=UTC)
    with pytest.raises(ConfigError):
        parse_timestamp("2026-11-16T06:00:00")


def test_parse_bool() -> None:
    for value in ("1", "true", "YES", "on"):
        assert parse_bool(value) is True
    for value in ("0", "false", "no", "OFF"):
        assert parse_bool(value) is False
    with pytest.raises(ConfigError):
        parse_bool("maybe")


def test_environment_overrides_defaults() -> None:
    config = config_from_env(
        SimulatorConfig(),
        {"SIM_SEED": "7", "SIM_DURATION": "1h", "SIM_FORCE_RAIN": "true"},
    )
    assert config.seed == 7
    assert config.duration == timedelta(hours=1)
    assert config.force_rain is True


def test_yaml_file_merges_with_anomaly_preset(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(
        "\n".join(
            [
                "mode: replay",
                "duration: 15m",
                "anomalies:",
                "  preset: demo",
                "  duplicate: 0.5",
            ]
        ),
        encoding="utf-8",
    )
    config = load_config_file(path, SimulatorConfig())
    assert config.mode == "replay"
    assert config.duration == timedelta(minutes=15)
    assert config.anomalies.duplicate == 0.5
    assert config.anomalies.out_of_range == ANOMALY_PRESETS["demo"].out_of_range


def test_unknown_configuration_key_is_rejected(tmp_path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text("banana: 1\n", encoding="utf-8")
    with pytest.raises(ConfigError):
        load_config_file(path, SimulatorConfig())


def test_cli_wins_over_environment(monkeypatch) -> None:
    config, _ = resolve_config(
        ["--seed", "9", "--weather-source", "none"],
        environ={"SIM_SEED": "1", "SIM_DURATION": "10m"},
    )
    assert config.seed == 9
    assert config.duration == timedelta(minutes=10)
    assert config.weather_source == "none"


def test_invalid_mode_is_rejected() -> None:
    with pytest.raises(ConfigError):
        make_config(mode="bogus")


def test_duration_must_match_the_five_minute_grain() -> None:
    with pytest.raises(ConfigError):
        make_config(duration=timedelta(minutes=7))


def test_file_sink_requires_a_path() -> None:
    with pytest.raises(ConfigError):
        make_config(sink="file", output_path=None)


def test_naive_start_at_is_rejected() -> None:
    with pytest.raises(ConfigError):
        make_config(start_at=datetime(2026, 1, 1, 0, 0))


def test_thresholds_must_be_strictly_decreasing() -> None:
    with pytest.raises(ConfigError):
        make_config(service_level_thresholds=(0.5, 0.6, 0.4, 0.3, 0.2))
    with pytest.raises(ConfigError):
        make_config(service_level_thresholds=(0.8, 0.6))


def test_describe_never_contains_credentials() -> None:
    description = make_config().describe()
    flattened = str(description).lower()
    assert "password" not in flattened
    assert "secret" not in flattened
    assert description["windows"] == 6


def test_cli_anomaly_preset_is_applied() -> None:
    config, _ = resolve_config(["--anomalies", "demo", "--weather-source", "none"])
    assert config.anomalies == ANOMALY_PRESETS["demo"]


def test_cli_individual_anomaly_flags_are_applied() -> None:
    config, _ = resolve_config(
        [
            "--anomaly-duplicate",
            "0.25",
            "--anomaly-invalid-json",
            "0.1",
            "--mute-sensors",
            "3",
            "--weather-source",
            "none",
        ]
    )
    assert config.anomalies.duplicate == 0.25
    assert config.anomalies.invalid_json == 0.1
    assert config.anomalies.mute_sensors == 3
