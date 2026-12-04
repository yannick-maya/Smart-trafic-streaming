"""Weather inputs: real Open-Meteo data from Kafka or a committed fixture.

The simulator never invents weather silently. When no source is available the
model simply runs without a rain penalty and the absence is logged; synthetic
rain exists only through ``--force-rain``, which marks every sample
``data_origin=simulated``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

from simulator.config import SimulatorConfig
from simulator.messages import LOCATION_ID
from simulator.model import stable_rng

FIXTURE_ORIGIN = "real"
SYNTHETIC_PRECIPITATION_MM = 4.0


class WeatherError(RuntimeError):
    """Raised when a weather source cannot be initialised."""


@dataclass(frozen=True)
class WeatherSample:
    observed_at: datetime
    temperature_c: float
    relative_humidity_pct: int
    precipitation_mm: float
    wind_speed_kmh: float
    visibility_m: int | None
    data_origin: str

    @property
    def is_raining(self) -> bool:
        return self.precipitation_mm > 0.0


class WeatherProvider(Protocol):
    def at(self, ts: datetime) -> WeatherSample | None: ...

    def close(self) -> None: ...


class NullWeatherProvider:
    """No weather at all: the model runs without any rain penalty."""

    def at(self, ts: datetime) -> WeatherSample | None:
        return None

    def close(self) -> None:
        return None


class FixtureWeatherProvider:
    """Read hourly weather from a committed Open-Meteo JSON document."""

    def __init__(self, path: Path) -> None:
        self.path = path
        document = json.loads(path.read_text(encoding="utf-8"))
        hourly = document.get("hourly")
        if not isinstance(hourly, Mapping) or "time" not in hourly:
            raise WeatherError(f"weather fixture has no hourly block: {path}")
        meta = document.get("_meta", {})
        self.data_origin = str(meta.get("data_origin", FIXTURE_ORIGIN))
        self._samples: dict[datetime, WeatherSample] = {}
        visibility = hourly.get("visibility")
        for index, raw_time in enumerate(hourly["time"]):
            observed_at = _parse_naive_utc(str(raw_time))
            self._samples[observed_at] = WeatherSample(
                observed_at=observed_at,
                temperature_c=float(hourly["temperature_2m"][index]),
                relative_humidity_pct=round(float(hourly["relative_humidity_2m"][index])),
                precipitation_mm=float(hourly["precipitation"][index]),
                wind_speed_kmh=float(hourly["wind_speed_10m"][index]),
                visibility_m=None if visibility is None else int(visibility[index]),
                data_origin=self.data_origin,
            )
        if not self._samples:
            raise WeatherError(f"weather fixture is empty: {path}")
        self.first_hour = min(self._samples)
        self.last_hour = max(self._samples)

    def at(self, ts: datetime) -> WeatherSample | None:
        hour = ts.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        for offset in (0.0, -1.0, 1.0):
            candidate = hour + timedelta(hours=offset)
            if candidate in self._samples:
                return self._samples[candidate]
        return None

    def close(self) -> None:
        return None


class ForceRainProvider:
    """Wrap a provider and return synthetic rain for every window.

    The returned samples are explicitly ``data_origin=simulated`` so the lake,
    the warehouse and the dashboard can never mistake them for observations.
    """

    def __init__(self, base: WeatherProvider | None = None, seed: int = 0) -> None:
        self.base = base
        self.seed = seed

    def at(self, ts: datetime) -> WeatherSample:
        rng = stable_rng(self.seed, "force-rain", ts.strftime("%Y-%m-%dT%H:%M"))
        base = self.base.at(ts) if self.base is not None else None
        temperature = base.temperature_c if base is not None else 26.5
        humidity = base.relative_humidity_pct if base is not None else 92
        wind = base.wind_speed_kmh if base is not None else 14.0
        return WeatherSample(
            observed_at=ts.astimezone(UTC).replace(second=0, microsecond=0),
            temperature_c=round(temperature, 1),
            relative_humidity_pct=min(100, humidity + 6),
            precipitation_mm=round(SYNTHETIC_PRECIPITATION_MM + rng.uniform(-0.4, 0.4), 2),
            wind_speed_kmh=wind,
            visibility_m=4000,
            data_origin="simulated",
        )

    def close(self) -> None:
        if self.base is not None:
            self.base.close()


class KafkaWeatherProvider:
    """Read ``traffic.weather`` from Kafka and cache the latest sample per hour."""

    def __init__(
        self,
        bootstrap_servers: str,
        client_id: str,
        group_id: str = "lome-simulator-weather",
        logger: logging.Logger | None = None,
    ) -> None:
        try:
            from confluent_kafka import Consumer, KafkaError
        except ImportError as exc:  # pragma: no cover - dependency is pinned
            raise WeatherError("confluent-kafka is required for --weather-source kafka") from exc
        self._kafka_error = KafkaError
        self.logger = logger or logging.getLogger("simulator.weather")
        self._cache: dict[datetime, WeatherSample] = {}
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "client.id": f"{client_id}-weather",
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            }
        )
        self.consumer.subscribe(["traffic.weather"])
        self._warned = False
        self.received = 0

    def at(self, ts: datetime) -> WeatherSample | None:
        self._drain(budget_seconds=0.25)
        hour = ts.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        sample = self._cache.get(hour)
        if sample is None and not self._warned:
            self.logger.warning(
                "no real weather received yet on traffic.weather; "
                "running without rain modulation (never substituted silently)",
                extra={"fields": {"topic": "traffic.weather"}},
            )
            self._warned = True
        return sample

    def _drain(self, budget_seconds: float) -> None:
        import time

        deadline = time.monotonic() + budget_seconds
        while time.monotonic() < deadline:
            message = self.consumer.poll(0.05)
            if message is None:
                continue
            if message.error():
                if message.error().code() != self._kafka_error._PARTITION_EOF:
                    self.logger.debug(
                        "weather consumer error",
                        extra={"fields": {"error": str(message.error())}},
                    )
                continue
            sample = _parse_weather_message(message.value())
            if sample is not None:
                self._cache[sample.observed_at] = sample
                self.received += 1

    def close(self) -> None:
        self.consumer.close()


def _parse_weather_message(raw: bytes | None) -> WeatherSample | None:
    if raw is None:
        return None
    try:
        payload = json.loads(raw)
        observed_at = datetime.fromisoformat(
            str(payload["observed_at"]).replace("Z", "+00:00")
        ).astimezone(UTC)
        return WeatherSample(
            observed_at=observed_at.replace(minute=0, second=0, microsecond=0),
            temperature_c=float(payload["temperature_c"]),
            relative_humidity_pct=int(payload["relative_humidity_pct"]),
            precipitation_mm=float(payload["precipitation_mm"]),
            wind_speed_kmh=float(payload["wind_speed_kmh"]),
            visibility_m=payload.get("visibility_m"),
            data_origin=str(payload.get("data_origin", "real")),
        )
    except (KeyError, TypeError, ValueError):
        return None


def _parse_naive_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def build_weather_provider(config: SimulatorConfig, logger: logging.Logger) -> WeatherProvider:
    """Create the provider selected by the configuration."""
    if config.weather_source == "none":
        base: WeatherProvider = NullWeatherProvider()
    elif config.weather_source == "fixture":
        base = FixtureWeatherProvider(config.weather_fixture)
        if config.start_at is not None and not (
            base.first_hour <= config.start_at <= base.last_hour
        ):
            logger.warning(
                "simulation start is outside the weather fixture range",
                extra={
                    "fields": {
                        "start_at": config.start_at.isoformat(),
                        "fixture_first": base.first_hour.isoformat(),
                        "fixture_last": base.last_hour.isoformat(),
                    }
                },
            )
    else:
        base = KafkaWeatherProvider(config.bootstrap_servers, config.client_id, logger=logger)
    if config.force_rain:
        logger.warning(
            "--force-rain is active: synthetic precipitation marked data_origin=simulated",
            extra={"fields": {"data_origin": "simulated", "source": LOCATION_ID}},
        )
        return ForceRainProvider(base, seed=config.seed)
    return base


def sample_to_payload_fields(sample: WeatherSample) -> dict[str, Any]:
    return {
        "temperature_c": sample.temperature_c,
        "relative_humidity_pct": sample.relative_humidity_pct,
        "precipitation_mm": sample.precipitation_mm,
        "wind_speed_kmh": sample.wind_speed_kmh,
        "visibility_m": sample.visibility_m,
        "data_origin": sample.data_origin,
    }
