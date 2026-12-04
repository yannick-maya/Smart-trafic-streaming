"""Window-by-window orchestration of the simulator."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from simulator.anomalies import AnomalyInjector
from simulator.config import WINDOW, SimulatorConfig
from simulator.events import EventSchedule
from simulator.logging import log_event
from simulator.messages import (
    LOCATION_ID,
    TOPIC_EVENTS,
    TOPIC_FLOW,
    TOPIC_SPEED,
    TOPIC_WEATHER,
    Emission,
    event_payload,
    flow_payload,
    isoformat_z,
    make_event_id,
    speed_payload,
    weather_payload,
)
from simulator.model import (
    sensor_occupancy,
    sensor_speed,
    sensor_two_wheeler_share,
    simulate_troncon,
    split_sensor_vehicles,
    stable_rng,
)
from simulator.references import ReferenceNetwork
from simulator.schemas import ContractValidator
from simulator.weather import WeatherProvider


@dataclass
class RunStats:
    windows: int = 0
    messages: int = 0
    anomalies: int = 0
    events: int = 0
    weather_messages: int = 0
    rain_windows: int = 0
    weather_unavailable_windows: int = 0
    by_topic: dict[str, int] = field(default_factory=dict)
    started_at: str = ""
    finished_at: str = ""
    elapsed_seconds: float = 0.0

    def record(self, emission: Emission) -> None:
        self.messages += 1
        self.by_topic[emission.topic] = self.by_topic.get(emission.topic, 0) + 1
        if emission.anomaly is not None:
            self.anomalies += 1

    def as_dict(self) -> dict[str, Any]:
        return {
            "windows": self.windows,
            "messages": self.messages,
            "anomalies": self.anomalies,
            "events": self.events,
            "weather_messages": self.weather_messages,
            "rain_windows": self.rain_windows,
            "weather_unavailable_windows": self.weather_unavailable_windows,
            "by_topic": dict(sorted(self.by_topic.items())),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "elapsed_seconds": round(self.elapsed_seconds, 3),
        }


class SimulationEngine:
    """Turn reference data, weather and events into deterministic messages."""

    def __init__(
        self,
        config: SimulatorConfig,
        network: ReferenceNetwork,
        weather: WeatherProvider,
        schedule: EventSchedule,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.network = network
        self.weather = weather
        self.schedule = schedule
        self.logger = logger or logging.getLogger("simulator")
        self.validator = ContractValidator()
        muted = frozenset(
            sorted(sensor.sensor_id for sensor in network.sensors)[: config.anomalies.mute_sensors]
        )
        self.injector = AnomalyInjector(config.anomalies, config.seed, muted, self.logger)

    def generate(self, window_start: datetime) -> list[Emission]:
        """Generate every message for the window starting at ``window_start``."""
        window_start = window_start.astimezone(UTC)
        observed_at = window_start + WINDOW
        sample = self.weather.at(window_start)
        precipitation = sample.precipitation_mm if sample is not None else 0.0
        speed_impacts, demand_impacts = self.schedule.impact(window_start)
        emissions: list[Emission] = []

        if sample is not None and self.config.force_rain:
            payload = weather_payload(
                observed_at=window_start,
                temperature_c=sample.temperature_c,
                relative_humidity_pct=sample.relative_humidity_pct,
                precipitation_mm=sample.precipitation_mm,
                wind_speed_kmh=sample.wind_speed_kmh,
                visibility_m=sample.visibility_m,
                data_origin=sample.data_origin,
                event_id=make_event_id(self.config.seed, TOPIC_WEATHER, LOCATION_ID, window_start),
            )
            self.validator.validate(TOPIC_WEATHER, payload)
            emissions.extend(self.injector.apply(TOPIC_WEATHER, LOCATION_ID, payload))

        for troncon in sorted(self.network.troncons.values(), key=lambda item: item.troncon_id):
            state = simulate_troncon(
                troncon,
                observed_at=observed_at,
                seed=self.config.seed,
                thresholds=self.config.service_level_thresholds,
                precipitation_mm=precipitation,
                weather_available=sample is not None,
                speed_impacts=speed_impacts,
                demand_impacts=demand_impacts,
            )
            sensors = sorted(
                self.network.sensors_for(troncon.troncon_id),
                key=lambda item: item.sensor_id,
            )
            for index, sensor in enumerate(sensors):
                rng = stable_rng(
                    self.config.seed, "sensor", sensor.sensor_id, isoformat_z(observed_at)
                )
                vehicle_count = split_sensor_vehicles(
                    state.demand_vehicles, index, len(sensors), rng
                )
                flow = flow_payload(
                    troncon,
                    state,
                    sensor,
                    vehicle_count,
                    sensor_two_wheeler_share(state.two_wheeler_share, rng),
                    make_event_id(self.config.seed, TOPIC_FLOW, sensor.sensor_id, observed_at),
                )
                self.validator.validate(TOPIC_FLOW, flow)
                emissions.extend(self.injector.apply(TOPIC_FLOW, troncon.troncon_id, flow))

                speed = speed_payload(
                    troncon,
                    state,
                    sensor,
                    sensor_speed(state.speed_kmh, rng),
                    sensor_occupancy(state.occupancy_rate, rng),
                    make_event_id(self.config.seed, TOPIC_SPEED, sensor.sensor_id, observed_at),
                )
                self.validator.validate(TOPIC_SPEED, speed)
                emissions.extend(self.injector.apply(TOPIC_SPEED, troncon.troncon_id, speed))

        for event in self.schedule.started_between(window_start, observed_at):
            payload = event_payload(event)
            self.validator.validate(TOPIC_EVENTS, payload)
            emissions.extend(self.injector.apply(TOPIC_EVENTS, event.event_id, payload))

        return emissions

    def run(self, sink: Any) -> RunStats:
        """Emit the whole simulation through ``sink`` with time acceleration."""
        start = resolve_start(self.config)
        stats = RunStats(
            started_at=start.isoformat(),
            finished_at=(start + self.config.duration).isoformat(),
        )
        log_event(
            self.logger,
            logging.INFO,
            "simulation starting",
            **self.config.describe(),
            events_scheduled=len(self.schedule.events),
            troncons=len(self.network.troncons),
            sensors=len(self.network.sensors),
        )
        origin = time.monotonic()
        window_seconds = WINDOW.total_seconds()
        try:
            for index in range(self.config.windows):
                target = (index + 1) * window_seconds / self.config.speed
                remaining = origin + target - time.monotonic()
                if remaining > 0:
                    time.sleep(remaining)
                window_start = start + index * WINDOW
                emissions = self.generate(window_start)
                for emission in emissions:
                    sink.send(emission)
                    stats.record(emission)
                stats.windows += 1
                sample = self.weather.at(window_start)
                if sample is None:
                    stats.weather_unavailable_windows += 1
                elif sample.precipitation_mm > 0:
                    stats.rain_windows += 1
                if sample is not None and self.config.force_rain:
                    stats.weather_messages += sum(
                        1 for emission in emissions if emission.topic == TOPIC_WEATHER
                    )
                log_event(
                    self.logger,
                    logging.DEBUG,
                    "window emitted",
                    window_start=window_start.isoformat(),
                    messages=len(emissions),
                    active_events=self.schedule.active_count(window_start),
                )
                if (index + 1) % 12 == 0:
                    log_event(
                        self.logger,
                        logging.INFO,
                        "simulation progress",
                        windows_done=stats.windows,
                        windows_total=self.config.windows,
                        messages=stats.messages,
                    )
        finally:
            sink.close()
            self.weather.close()
        stats.elapsed_seconds = time.monotonic() - origin
        stats.events = sum(
            1
            for event in self.schedule.events
            if start <= event.started_at < start + self.config.duration
        )
        log_event(self.logger, logging.INFO, "simulation finished", **stats.as_dict())
        return stats


def resolve_start(config: SimulatorConfig) -> datetime:
    """Resolve and align the first window start on a five-minute boundary."""
    if config.start_at is not None:
        start = config.start_at
    elif config.mode == "replay":
        now = datetime.now(UTC)
        start = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    else:
        start = datetime.now(UTC)
    start = start.astimezone(UTC).replace(second=0, microsecond=0)
    return start - timedelta(minutes=start.minute % 5)
