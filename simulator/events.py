"""Simulated traffic events and their impact on neighbouring tronçons."""

from __future__ import annotations

import math
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta

from simulator.model import stable_rng
from simulator.references import ReferenceNetwork, haversine_m

EVENT_NAMESPACE = uuid.UUID("6f2c1f6a-9d7b-5a1e-8c3d-3b6f0c1e2d4a")

EVENT_TYPES = ("accident", "roadworks", "market", "procession")
EVENT_WEIGHTS = (0.34, 0.24, 0.24, 0.18)

DURATIONS_MINUTES = {
    "accident": (30, 75),
    "roadworks": (120, 480),
    "market": (150, 240),
    "procession": (45, 120),
}

SEVERITY_RANGES = {
    "accident": (2, 5),
    "roadworks": (1, 3),
    "market": (2, 3),
    "procession": (2, 4),
}

# Fraction of free-flow speed remaining at the epicentre, by severity.
SPEED_FACTOR = {
    "accident": {1: 0.82, 2: 0.72, 3: 0.58, 4: 0.45, 5: 0.32},
    "roadworks": {1: 0.92, 2: 0.82, 3: 0.70, 4: 0.60, 5: 0.50},
    "market": {1: 0.92, 2: 0.85, 3: 0.76, 4: 0.66, 5: 0.55},
    "procession": {1: 0.85, 2: 0.74, 3: 0.62, 4: 0.50, 5: 0.40},
}

DEMAND_FACTOR = {"accident": 0.88, "roadworks": 0.95, "market": 1.18, "procession": 0.92}
NEIGHBOUR_ATTENUATION = 0.4

DESCRIPTIONS = {
    "accident": "Scénario de démonstration : accident fictif.",
    "roadworks": "Scénario de démonstration : travaux fictifs.",
    "market": "Scénario de démonstration : affluence de marché fictive.",
    "procession": "Scénario de démonstration : cortège fictif.",
}

CLASS_WEIGHTS = {"trunk": 3.0, "primary": 2.5, "secondary": 1.5, "tertiary": 1.0}
MAX_EVENTS = 500


@dataclass(frozen=True)
class TrafficEvent:
    event_id: str
    event_type: str
    started_at: datetime
    ends_at: datetime
    affected_troncon_ids: tuple[str, ...]
    severity: int
    description: str

    def as_payload(self) -> dict[str, object]:
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "started_at": self.started_at.isoformat().replace("+00:00", "Z"),
            "ends_at": self.ends_at.isoformat().replace("+00:00", "Z"),
            "affected_troncon_ids": list(self.affected_troncon_ids),
            "severity": self.severity,
            "description": self.description,
            "data_origin": "simulated",
        }


class EventSchedule:
    """A deterministic event calendar plus the impact lookup used by the model."""

    def __init__(self, events: Iterable[TrafficEvent], network: ReferenceNetwork) -> None:
        self.events = tuple(sorted(events, key=lambda item: (item.started_at, item.event_id)))
        self.network = network

    @classmethod
    def generate(
        cls,
        network: ReferenceNetwork,
        start: datetime,
        end: datetime,
        events_per_hour: float,
        seed: int,
    ) -> EventSchedule:
        if events_per_hour <= 0 or end <= start:
            return cls((), network)
        rng = stable_rng(seed, "event-schedule")
        events: list[TrafficEvent] = []
        span_seconds = (end - start).total_seconds()
        # Guarantee one demonstration event early in the run.
        cursor = start + timedelta(seconds=span_seconds * rng.uniform(0.10, 0.35))
        while cursor < end and len(events) < MAX_EVENTS:
            events.append(_build_event(network, cursor, seed, len(events)))
            gap_hours = rng.expovariate(events_per_hour)
            if gap_hours <= 0:
                gap_hours = 0.25
            cursor = cursor + timedelta(hours=gap_hours)
        return cls(events, network)

    def started_between(
        self, window_start: datetime, window_end: datetime
    ) -> tuple[TrafficEvent, ...]:
        """Events whose start falls inside ``[window_start, window_end)``."""
        return tuple(
            event for event in self.events if window_start <= event.started_at < window_end
        )

    def impact(self, at: datetime) -> tuple[dict[str, float], dict[str, float]]:
        """Combine active events into per-tronçon speed and demand multipliers."""
        speed: dict[str, float] = {}
        demand: dict[str, float] = {}
        for event in self.events:
            if not event.started_at <= at < event.ends_at:
                continue
            primary = SPEED_FACTOR[event.event_type][event.severity]
            demand_factor = DEMAND_FACTOR[event.event_type]
            for index, troncon_id in enumerate(event.affected_troncon_ids):
                factor = primary if index == 0 else 1.0 - (1.0 - primary) * NEIGHBOUR_ATTENUATION
                speed[troncon_id] = min(speed.get(troncon_id, 1.0), factor)
                if index == 0:
                    candidate = demand_factor
                else:
                    candidate = 1.0 + (demand_factor - 1.0) * NEIGHBOUR_ATTENUATION
                demand[troncon_id] = _combine_demand(demand.get(troncon_id), candidate)
        return speed, demand

    def active_count(self, at: datetime) -> int:
        return sum(1 for event in self.events if event.started_at <= at < event.ends_at)


def _combine_demand(current: float | None, candidate: float) -> float:
    """Keep the strongest demand deviation when several events overlap."""
    if current is None:
        return candidate
    return candidate if abs(candidate - 1.0) > abs(current - 1.0) else current


def _build_event(
    network: ReferenceNetwork, started_at: datetime, seed: int, index: int
) -> TrafficEvent:
    rng = stable_rng(seed, "event", index, started_at.isoformat())
    event_type = rng.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    low, high = SEVERITY_RANGES[event_type]
    severity = rng.randint(low, high)
    low_minutes, high_minutes = DURATIONS_MINUTES[event_type]
    duration = timedelta(minutes=rng.randint(low_minutes, high_minutes))
    primary = _choose_troncon(network, event_type, rng)
    affected = [primary]
    neighbours = list(network.neighbours(primary, max_hops=1))
    if event_type in {"accident", "roadworks", "procession"} and neighbours:
        extra = min(len(neighbours), rng.randint(1, 2))
        affected.extend(rng.sample(neighbours, extra))
    return TrafficEvent(
        event_id=str(uuid.uuid5(EVENT_NAMESPACE, f"{seed}|{index}|{started_at.isoformat()}")),
        event_type=event_type,
        started_at=started_at,
        ends_at=started_at + duration,
        affected_troncon_ids=tuple(dict.fromkeys(affected)),
        severity=severity,
        description=DESCRIPTIONS[event_type],
    )


def _choose_troncon(network: ReferenceNetwork, event_type: str, rng) -> str:
    troncons = list(network.troncons.values())
    if event_type == "market":
        market = network.zone("marche")
        if market is not None:
            ranked = sorted(
                troncons,
                key=lambda item: haversine_m(
                    item.points[len(item.points) // 2], (market.latitude, market.longitude)
                ),
            )
            return rng.choice(ranked[: min(3, len(ranked))]).troncon_id
    weights = [
        CLASS_WEIGHTS.get(item.highway_class, 1.0) * math.sqrt(max(item.length_m, 1.0))
        for item in troncons
    ]
    return rng.choices(troncons, weights=weights, k=1)[0].troncon_id
