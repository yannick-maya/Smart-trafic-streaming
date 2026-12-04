"""Demand, speed and service-level model behind the simulated traffic.

The model is deliberately simple and documented rather than physically exact:
a weekday/weekend demand curve, a BPR-style speed/flow relationship, a rain
penalty and event penalties. Every simplification is stated in
``docs/data-sources.md`` and ``docs/kpis.md``.
"""

from __future__ import annotations

import hashlib
import math
import random
from dataclasses import dataclass
from datetime import datetime
from itertools import pairwise

from simulator.references import Troncon

# Rough saturation flows per five-minute window, in vehicles.
CAPACITY_5MIN: dict[str, float] = {
    "trunk": 150.0,
    "primary": 100.0,
    "secondary": 60.0,
    "tertiary": 35.0,
}

# Control points of the daily demand curve: (local hour, factor in [0, 1]).
DAILY_CURVE: tuple[tuple[float, float], ...] = (
    (0.0, 0.08),
    (4.0, 0.06),
    (5.0, 0.12),
    (6.0, 0.35),
    (7.0, 0.85),
    (8.0, 1.00),
    (9.0, 0.80),
    (11.0, 0.60),
    (13.0, 0.55),
    (15.0, 0.65),
    (17.0, 0.90),
    (18.0, 1.00),
    (19.0, 0.95),
    (19.5, 0.70),
    (21.0, 0.35),
    (22.0, 0.20),
    (24.0, 0.08),
)

WEEKEND_FACTORS = {5: 0.80, 6: 0.55}  # Saturday, Sunday

# BPR parameters; a = 0.9 and b = 4 are common demonstration values.
BPR_A = 0.9
BPR_B = 4.0

MIN_SPEED_KMH = 2.5


def stable_rng(seed: int, *parts: object) -> random.Random:
    """Return a reproducible RNG derived from the seed and stable identifiers."""
    material = "|".join(str(part) for part in (seed, *parts))
    digest = hashlib.blake2b(material.encode("utf-8"), digest_size=8).digest()
    return random.Random(int.from_bytes(digest, "big"))


def _interpolate(points: tuple[tuple[float, float], ...], x: float) -> float:
    for (x0, y0), (x1, y1) in pairwise(points):
        if x0 <= x <= x1:
            if x1 == x0:
                return y0
            return y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    return points[-1][1]


def local_hour(ts: datetime) -> float:
    """Hour of day used by the demand curve.

    Lomé uses ``Africa/Lome``, which is UTC+00:00 all year, so the UTC hour is
    the local hour. This is asserted by ``docs/data-sources.md``.
    """
    return ts.hour + ts.minute / 60.0


def weekday_factor(ts: datetime) -> float:
    return WEEKEND_FACTORS.get(ts.weekday(), 1.0)


def daily_factor(ts: datetime) -> float:
    """Demand multiplier in ``[0, 1]`` combining hour of day and weekday."""
    return _interpolate(DAILY_CURVE, local_hour(ts)) * weekday_factor(ts)


def axis_weight(seed: int, troncon_id: str) -> float:
    """Stable per-tronçon demand weight in ``[0.85, 1.15]``."""
    return 0.85 + 0.30 * stable_rng(seed, "axis-weight", troncon_id).random()


def service_level(ratio: float, thresholds: tuple[float, ...]) -> str:
    """Classify ``ratio = speed / free_flow_speed`` as A (fluent) to F (jammed)."""
    for letter, threshold in zip("ABCDE", thresholds, strict=True):
        if ratio > threshold:
            return letter
    return "F"


def rain_speed_factor(precipitation_mm: float) -> float:
    if precipitation_mm >= 4.0:
        return 0.68
    if precipitation_mm >= 1.0:
        return 0.78
    if precipitation_mm > 0.0:
        return 0.90
    return 1.0


def rain_capacity_factor(precipitation_mm: float) -> float:
    if precipitation_mm >= 4.0:
        return 0.80
    if precipitation_mm >= 1.0:
        return 0.86
    if precipitation_mm > 0.0:
        return 0.94
    return 1.0


def two_wheeler_share(demand_factor: float, precipitation_mm: float) -> float:
    """Two-wheeler share (moto-taxis) rises with daytime demand and drops in rain."""
    share = 0.28 + 0.36 * max(0.0, min(1.0, demand_factor))
    if precipitation_mm >= 1.0:
        share -= 0.10
    elif precipitation_mm > 0.0:
        share -= 0.05
    return max(0.12, min(0.80, share))


@dataclass(frozen=True)
class TrafficState:
    troncon_id: str
    observed_at: datetime
    demand_vehicles: float
    speed_kmh: float
    occupancy_rate: float
    two_wheeler_share: float
    service_level: str
    volume_capacity_ratio: float
    precipitation_mm: float
    weather_available: bool


def simulate_troncon(
    troncon: Troncon,
    observed_at: datetime,
    seed: int,
    thresholds: tuple[float, ...],
    precipitation_mm: float = 0.0,
    weather_available: bool = False,
    speed_impacts: dict[str, float] | None = None,
    demand_impacts: dict[str, float] | None = None,
) -> TrafficState:
    """Compute the five-minute state of one tronçon.

    ``observed_at`` is the *end* of the window; the demand curve is evaluated at
    that instant, matching the five-minute window in ``docs/kpis.md``.
    """
    demand_multiplier = daily_factor(observed_at)
    capacity = CAPACITY_5MIN.get(troncon.highway_class, 60.0)
    capacity *= rain_capacity_factor(precipitation_mm)
    event_demand = (demand_impacts or {}).get(troncon.troncon_id, 1.0)
    demand = capacity * demand_multiplier * axis_weight(seed, troncon.troncon_id)
    demand *= event_demand
    ratio = demand / capacity if capacity > 0 else 0.0

    speed = troncon.free_flow_speed_kmh / (1.0 + BPR_A * ratio**BPR_B)
    speed *= rain_speed_factor(precipitation_mm)
    speed *= (speed_impacts or {}).get(troncon.troncon_id, 1.0)
    speed = max(MIN_SPEED_KMH, min(troncon.speed_limit_kmh, speed))

    occupancy = 0.10 + 0.85 * min(ratio, 1.4) / 1.4
    occupancy = max(0.02, min(0.99, occupancy))

    speed_ratio = 0.0 if troncon.free_flow_speed_kmh == 0 else speed / troncon.free_flow_speed_kmh
    return TrafficState(
        troncon_id=troncon.troncon_id,
        observed_at=observed_at,
        demand_vehicles=demand,
        speed_kmh=speed,
        occupancy_rate=occupancy,
        two_wheeler_share=two_wheeler_share(demand_multiplier, precipitation_mm),
        service_level=service_level(speed_ratio, thresholds),
        volume_capacity_ratio=ratio,
        precipitation_mm=precipitation_mm,
        weather_available=weather_available,
    )


def split_sensor_vehicles(
    total: float, sensor_index: int, sensor_count: int, rng: random.Random
) -> int:
    """Split a tronçon flow across its sensors with a small deterministic variation."""
    if sensor_count <= 0:
        return 0
    share = 1.0 / sensor_count
    jitter = rng.gauss(1.0, 0.08)
    return max(0, round(total * share * jitter))


def sensor_speed(speed_kmh: float, rng: random.Random) -> float:
    """Per-sensor speed noise around the tronçon mean, clamped to the schema range."""
    value = speed_kmh * math.exp(rng.gauss(0.0, 0.03))
    return max(0.0, min(149.0, round(value, 1)))


def sensor_occupancy(occupancy: float, rng: random.Random) -> float:
    value = occupancy + rng.gauss(0.0, 0.02)
    return round(max(0.0, min(1.0, value)), 3)


def sensor_two_wheeler_share(share: float, rng: random.Random) -> float:
    value = share + rng.gauss(0.0, 0.02)
    return round(max(0.0, min(1.0, value)), 3)
