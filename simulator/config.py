"""Typed simulator configuration resolved from defaults, YAML, environment and CLI.

Precedence, from lowest to highest: built-in defaults, ``--config`` YAML file,
``SIM_*`` / ``KAFKA_BOOTSTRAP_SERVERS`` environment variables, command line.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any, Literal

import yaml

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REFERENCES_DIR = ROOT / "data" / "reference"
DEFAULT_WEATHER_FIXTURE = ROOT / "data" / "fixtures" / "weather" / "open-meteo-lome-2026-11-16.json"
DEFAULT_OUTPUT_DIR = ROOT / "data" / "generated" / "simulator"

# The analytical grain of the platform is five minutes; the column names of the
# Kafka contracts (vehicle_count_5min) and of the warehouse depend on it.
WINDOW = timedelta(minutes=5)

Modes = Literal["live", "replay"]
WeatherSources = Literal["kafka", "fixture", "none"]
Sinks = Literal["kafka", "stdout", "file"]

MODES: tuple[str, ...] = ("live", "replay")
WEATHER_SOURCES: tuple[str, ...] = ("kafka", "fixture", "none")
SINKS: tuple[str, ...] = ("kafka", "stdout", "file")

# Service level thresholds applied to ratio = speed / free_flow_speed.
DEFAULT_SERVICE_LEVEL_THRESHOLDS: tuple[float, ...] = (0.85, 0.67, 0.50, 0.40, 0.30)

_DURATION_PATTERN = re.compile(r"^\s*(\d+)\s*([smhd])?\s*$", re.IGNORECASE)
_DURATION_UNITS = {
    "s": timedelta(seconds=1),
    "m": timedelta(minutes=1),
    "h": timedelta(hours=1),
    "d": timedelta(days=1),
}


class ConfigError(ValueError):
    """Raised when a configuration value is missing or inconsistent."""


@dataclass(frozen=True)
class AnomalyConfig:
    """Controlled defect injection rates, as a probability per generated message."""

    duplicate: float = 0.0
    out_of_range: float = 0.0
    missing_field: float = 0.0
    invalid_json: float = 0.0
    late: float = 0.0
    mute_sensors: int = 0

    def validate(self) -> None:
        for name in ("duplicate", "out_of_range", "missing_field", "invalid_json", "late"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ConfigError(f"anomaly rate {name} must be in [0, 1], got {value}")
        if self.mute_sensors < 0:
            raise ConfigError("mute_sensors must be greater than or equal to 0")

    @property
    def enabled(self) -> bool:
        return (
            any(
                getattr(self, name) > 0
                for name in ("duplicate", "out_of_range", "missing_field", "invalid_json", "late")
            )
            or self.mute_sensors > 0
        )


ANOMALY_PRESETS: Mapping[str, AnomalyConfig] = {
    "none": AnomalyConfig(),
    "demo": AnomalyConfig(
        duplicate=0.03,
        out_of_range=0.02,
        missing_field=0.01,
        invalid_json=0.005,
        late=0.015,
        mute_sensors=2,
    ),
}


@dataclass(frozen=True)
class SimulatorConfig:
    """Fully resolved, immutable simulator configuration."""

    mode: Modes = "live"
    seed: int = 42
    speed: float = 60.0
    duration: timedelta = timedelta(minutes=60)
    start_at: datetime | None = None
    sink: Sinks = "kafka"
    output_path: Path | None = None
    bootstrap_servers: str = "localhost:9092"
    client_id: str = "lome-simulator"
    weather_source: WeatherSources = "kafka"
    weather_fixture: Path = DEFAULT_WEATHER_FIXTURE
    force_rain: bool = False
    events_per_hour: float = 1.5
    anomalies: AnomalyConfig = field(default_factory=AnomalyConfig)
    references_dir: Path = DEFAULT_REFERENCES_DIR
    service_level_thresholds: tuple[float, ...] = DEFAULT_SERVICE_LEVEL_THRESHOLDS
    log_level: str = "INFO"

    def validate(self) -> None:
        if self.mode not in MODES:
            raise ConfigError(f"mode must be one of {MODES}, got {self.mode!r}")
        if self.sink not in SINKS:
            raise ConfigError(f"sink must be one of {SINKS}, got {self.sink!r}")
        if self.weather_source not in WEATHER_SOURCES:
            raise ConfigError(
                f"weather_source must be one of {WEATHER_SOURCES}, got {self.weather_source!r}"
            )
        if self.seed < 0:
            raise ConfigError("seed must be greater than or equal to 0")
        if self.speed <= 0:
            raise ConfigError("speed must be strictly positive")
        if self.duration <= timedelta(0):
            raise ConfigError("duration must be strictly positive")
        if self.duration.total_seconds() % WINDOW.total_seconds() != 0:
            raise ConfigError("duration must be a whole number of five-minute windows")
        if self.events_per_hour < 0:
            raise ConfigError("events_per_hour must be greater than or equal to 0")
        if self.sink == "file" and self.output_path is None:
            raise ConfigError("sink=file requires an output path")
        if self.start_at is not None and self.start_at.tzinfo is None:
            raise ConfigError("start_at must carry an explicit UTC offset")
        if self.weather_source == "fixture" and not self.weather_fixture.is_file():
            raise ConfigError(f"weather fixture not found: {self.weather_fixture}")
        if not self.references_dir.is_dir():
            raise ConfigError(f"references directory not found: {self.references_dir}")
        thresholds = self.service_level_thresholds
        if len(thresholds) != 5 or any(first <= second for first, second in pairwise(thresholds)):
            raise ConfigError("service level thresholds must be five strictly decreasing values")
        if any(not 0.0 < value < 1.0 for value in thresholds):
            raise ConfigError("service level thresholds must lie strictly inside (0, 1)")
        self.anomalies.validate()

    @property
    def windows(self) -> int:
        return int(self.duration / WINDOW)

    def describe(self) -> dict[str, Any]:
        """Return log-safe configuration fields (no credentials)."""
        return {
            "mode": self.mode,
            "seed": self.seed,
            "speed": self.speed,
            "duration_minutes": int(self.duration.total_seconds() // 60),
            "windows": self.windows,
            "start_at": self.start_at.isoformat() if self.start_at else None,
            "sink": self.sink,
            "weather_source": self.weather_source,
            "force_rain": self.force_rain,
            "events_per_hour": self.events_per_hour,
            "anomalies": {
                "duplicate": self.anomalies.duplicate,
                "out_of_range": self.anomalies.out_of_range,
                "missing_field": self.anomalies.missing_field,
                "invalid_json": self.anomalies.invalid_json,
                "late": self.anomalies.late,
                "mute_sensors": self.anomalies.mute_sensors,
            },
        }


def parse_duration(value: str | int) -> timedelta:
    """Parse ``90s``, ``30m``, ``2h``, ``1d`` or a bare number of minutes."""
    if isinstance(value, bool):
        raise ConfigError("duration must be a string or an integer number of minutes")
    if isinstance(value, int):
        if value <= 0:
            raise ConfigError("duration must be strictly positive")
        return timedelta(minutes=value)
    match = _DURATION_PATTERN.match(value)
    if match is None:
        raise ConfigError(f"invalid duration {value!r}; expected e.g. 90s, 30m, 2h or 1d")
    amount = int(match.group(1))
    if amount <= 0:
        raise ConfigError("duration must be strictly positive")
    unit = (match.group(2) or "m").lower()
    return amount * _DURATION_UNITS[unit]


def parse_timestamp(value: str) -> datetime:
    """Parse an ISO 8601 timestamp with an explicit offset and normalise to UTC."""
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ConfigError(f"invalid ISO 8601 timestamp: {value!r}") from exc
    if parsed.tzinfo is None:
        raise ConfigError("timestamp must carry an explicit UTC offset")
    return parsed.astimezone(UTC)


def parse_bool(value: str | bool) -> bool:
    if isinstance(value, bool):
        return value
    lowered = value.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"invalid boolean value: {value!r}")


_ENV_KEYS: Mapping[str, str] = {
    "SIM_MODE": "mode",
    "SIM_SEED": "seed",
    "SIM_SPEED": "speed",
    "SIM_DURATION": "duration",
    "SIM_START_AT": "start_at",
    "SIM_SINK": "sink",
    "SIM_OUTPUT": "output_path",
    "SIM_WEATHER_SOURCE": "weather_source",
    "SIM_WEATHER_FIXTURE": "weather_fixture",
    "SIM_FORCE_RAIN": "force_rain",
    "SIM_EVENTS_PER_HOUR": "events_per_hour",
    "SIM_ANOMALY_PRESET": "anomaly_preset",
    "SIM_ANOMALY_DUPLICATE": "duplicate",
    "SIM_ANOMALY_OUT_OF_RANGE": "out_of_range",
    "SIM_ANOMALY_MISSING_FIELD": "missing_field",
    "SIM_ANOMALY_INVALID_JSON": "invalid_json",
    "SIM_ANOMALY_LATE": "late",
    "SIM_MUTE_SENSORS": "mute_sensors",
    "SIM_REFERENCES_DIR": "references_dir",
    "SIM_LOG_LEVEL": "log_level",
    "SIM_CLIENT_ID": "client_id",
    "KAFKA_BOOTSTRAP_SERVERS": "bootstrap_servers",
}

_FILE_KEYS = {
    "mode",
    "seed",
    "speed",
    "duration",
    "start_at",
    "sink",
    "output_path",
    "bootstrap_servers",
    "client_id",
    "weather_source",
    "weather_fixture",
    "force_rain",
    "events_per_hour",
    "references_dir",
    "log_level",
    "anomalies",
    "service_level_thresholds",
}

_ANOMALY_KEYS = {
    "duplicate",
    "out_of_range",
    "missing_field",
    "invalid_json",
    "late",
    "mute_sensors",
}


def _coerce_scalar(key: str, value: Any, base: SimulatorConfig) -> Any:
    """Coerce one raw value to the type expected for ``key``."""
    if value is None:
        return None
    if key == "mode":
        return str(value).lower()
    if key == "seed":
        return int(value)
    if key == "speed":
        return float(value)
    if key == "duration":
        return parse_duration(value if isinstance(value, int) else str(value))
    if key == "start_at":
        return parse_timestamp(str(value))
    if key == "sink":
        return str(value).lower()
    if key == "weather_source":
        return str(value).lower()
    if key == "force_rain":
        return parse_bool(value)
    if key == "events_per_hour":
        return float(value)
    if key == "mute_sensors":
        return int(value)
    if key in {"duplicate", "out_of_range", "missing_field", "invalid_json", "late"}:
        return float(value)
    if key in {"output_path", "weather_fixture", "references_dir"}:
        path = Path(str(value)).expanduser()
        return path if path.is_absolute() else (ROOT / path)
    if key in {"bootstrap_servers", "client_id", "log_level"}:
        return str(value)
    if key == "service_level_thresholds":
        return tuple(float(item) for item in value)
    raise ConfigError(f"unknown configuration key: {key}")


def _apply_mapping(
    base: SimulatorConfig, values: Mapping[str, Any], source: str
) -> SimulatorConfig:
    updates: dict[str, Any] = {}
    anomaly_updates: dict[str, Any] = {}
    for raw_key, raw_value in values.items():
        if raw_key in {"anomaly_preset", "anomalies_preset"}:
            preset = str(raw_value).lower()
            if preset not in ANOMALY_PRESETS:
                raise ConfigError(
                    f"unknown anomaly preset {preset!r} in {source}; "
                    f"expected one of {sorted(ANOMALY_PRESETS)}"
                )
            anomalies = ANOMALY_PRESETS[preset]
            updates["anomalies"] = anomalies
            continue
        if raw_key == "anomalies":
            if not isinstance(raw_value, Mapping):
                raise ConfigError(f"'anomalies' in {source} must be a mapping")
            preset = str(raw_value.get("preset", "")).lower()
            anomalies = ANOMALY_PRESETS.get(preset, base.anomalies)
            for key, value in raw_value.items():
                if key == "preset":
                    continue
                if key not in _ANOMALY_KEYS:
                    raise ConfigError(f"unknown anomaly key {key!r} in {source}")
                anomaly_updates[key] = _coerce_scalar(key, value, base)
            updates["anomalies"] = replace(anomalies, **anomaly_updates)
            continue
        if raw_key in _ANOMALY_KEYS:
            anomaly_updates[raw_key] = _coerce_scalar(raw_key, raw_value, base)
            continue
        if raw_key not in _FILE_KEYS:
            raise ConfigError(f"unknown configuration key {raw_key!r} in {source}")
        updates[raw_key] = _coerce_scalar(raw_key, raw_value, base)
    if anomaly_updates:
        updates["anomalies"] = replace(updates.get("anomalies", base.anomalies), **anomaly_updates)
    return replace(base, **updates)


def load_config_file(path: Path, base: SimulatorConfig) -> SimulatorConfig:
    """Merge a YAML configuration file over ``base``."""
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except OSError as exc:
        raise ConfigError(f"cannot read configuration file {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {path}: {exc}") from exc
    if not isinstance(document, Mapping):
        raise ConfigError(f"configuration file {path} must contain a mapping")
    return _apply_mapping(base, document, str(path))


def config_from_env(
    base: SimulatorConfig, environ: Mapping[str, str] | None = None
) -> SimulatorConfig:
    """Merge ``SIM_*`` environment variables over ``base``."""
    environment = os.environ if environ is None else environ
    values: dict[str, Any] = {}
    for name, key in _ENV_KEYS.items():
        if name in environment and environment[name] != "":
            values[key] = environment[name]
    return _apply_mapping(base, values, "environment") if values else base


def resolve_config(
    argv: Sequence[str] | None = None,
    environ: Mapping[str, str] | None = None,
) -> tuple[SimulatorConfig, int | None]:
    """Resolve the effective configuration and the optional stream verbosity."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    config = SimulatorConfig()
    if args.config is not None:
        config = load_config_file(Path(args.config), config)
    config = config_from_env(config, environ)
    overrides = {
        key: value
        for key, value in vars(args).items()
        if key not in {"config", "anomaly_preset", "verbose", "quiet"} and value is not None
    }
    if overrides:
        config = _apply_mapping(config, overrides, "command line")
    if args.anomaly_preset is not None:
        config = _apply_mapping(config, {"anomaly_preset": args.anomaly_preset}, "command line")
    config.validate()
    stream = None
    if args.verbose:
        stream = 1
    if args.quiet:
        stream = 0
    return config, stream


def _build_parser():
    import argparse

    parser = argparse.ArgumentParser(
        prog="python -m simulator",
        description="Generate simulated Lomé traffic, weather scenarios and events.",
    )
    parser.add_argument("--config", type=Path, help="YAML configuration file")
    parser.add_argument("--mode", choices=MODES, help="live (wall clock) or replay (past period)")
    parser.add_argument("--seed", type=int, help="deterministic random seed")
    parser.add_argument("--speed", type=float, help="time acceleration factor (60 = 1 min per s)")
    parser.add_argument("--duration", help="run duration: 90s, 30m, 2h or 1d")
    parser.add_argument("--start-at", dest="start_at", help="ISO 8601 UTC start (replay)")
    parser.add_argument("--sink", choices=SINKS, help="output: kafka, stdout or file")
    parser.add_argument("--output", dest="output_path", type=Path, help="NDJSON output directory")
    parser.add_argument("--bootstrap-servers", help="Kafka bootstrap servers")
    parser.add_argument("--client-id", help="Kafka client id")
    parser.add_argument(
        "--weather-source", choices=WEATHER_SOURCES, help="weather: kafka, fixture or none"
    )
    parser.add_argument("--weather-fixture", type=Path, help="Open-Meteo JSON fixture")
    parser.add_argument(
        "--force-rain",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="inject synthetic rain explicitly marked data_origin=simulated",
    )
    parser.add_argument("--events-per-hour", type=float, help="event arrival rate")
    parser.add_argument(
        "--anomalies",
        dest="anomaly_preset",
        choices=sorted(ANOMALY_PRESETS),
        help="anomaly injection preset",
    )
    parser.add_argument(
        "--anomaly-duplicate", dest="duplicate", type=float, help="duplicate message rate"
    )
    parser.add_argument(
        "--anomaly-out-of-range", dest="out_of_range", type=float, help="out-of-range value rate"
    )
    parser.add_argument(
        "--anomaly-missing-field", dest="missing_field", type=float, help="missing field rate"
    )
    parser.add_argument(
        "--anomaly-invalid-json", dest="invalid_json", type=float, help="invalid JSON rate"
    )
    parser.add_argument("--anomaly-late", dest="late", type=float, help="late message rate")
    parser.add_argument("--mute-sensors", type=int, help="number of sensors to silence")
    parser.add_argument("--references-dir", type=Path, help="reference CSV directory")
    parser.add_argument("--log-level", help="DEBUG, INFO, WARNING, ERROR")
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logs")
    parser.add_argument("-q", "--quiet", action="store_true", help="errors only")
    return parser
