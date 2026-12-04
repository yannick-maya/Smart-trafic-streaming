"""Load the committed reference CSVs and derive the tronçon adjacency graph."""

from __future__ import annotations

import csv
import math
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path

WAY_ID_PATTERN = re.compile(r"osm-way-(\d+)")
EARTH_RADIUS_M = 6_371_008.8
# Two tronçons whose endpoints are closer than this are considered connected.
LINK_TOLERANCE_M = 150.0
MAX_GRAPH_HOPS = 3


class ReferenceError(ValueError):
    """Raised when the committed reference data is missing or inconsistent."""


@dataclass(frozen=True)
class Troncon:
    troncon_id: str
    axis_name: str
    highway_class: str
    length_m: float
    speed_limit_kmh: float
    free_flow_speed_kmh: float
    lanes: int | None
    points: tuple[tuple[float, float], ...]  # (latitude, longitude)

    @property
    def start(self) -> tuple[float, float]:
        return self.points[0]

    @property
    def end(self) -> tuple[float, float]:
        return self.points[-1]


@dataclass(frozen=True)
class Sensor:
    sensor_id: str
    troncon_id: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class Zone:
    zone_id: str
    zone_name: str
    zone_type: str
    latitude: float
    longitude: float
    data_origin: str


def haversine_m(first: tuple[float, float], second: tuple[float, float]) -> float:
    """Great-circle distance in metres for ``(latitude, longitude)`` pairs."""
    lat1, lon1 = map(math.radians, first)
    lat2, lon2 = map(math.radians, second)
    dlat, dlon = lat2 - lat1, lon2 - lon1
    h = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(h)))


def parse_wkt_linestring(wkt: str) -> tuple[tuple[float, float], ...]:
    """Parse ``LINESTRING (lon lat, ...)`` into ``(latitude, longitude)`` points."""
    prefix = "LINESTRING ("
    if not wkt.startswith(prefix) or not wkt.endswith(")"):
        raise ReferenceError(f"unsupported WKT geometry: {wkt[:40]!r}")
    points: list[tuple[float, float]] = []
    for pair in wkt[len(prefix) : -1].split(","):
        parts = pair.strip().split()
        if len(parts) != 2:
            raise ReferenceError(f"invalid WKT coordinate pair: {pair!r}")
        longitude, latitude = (float(part) for part in parts)
        points.append((latitude, longitude))
    if len(points) < 2:
        raise ReferenceError("a LINESTRING needs at least two points")
    return tuple(points)


def _read_csv(path: Path) -> list[dict[str, str]]:
    if not path.is_file():
        raise ReferenceError(
            f"missing {path}; run 'make references' to rebuild the committed reference data"
        )
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def _optional_int(value: str) -> int | None:
    value = (value or "").strip()
    return int(value) if value else None


class ReferenceNetwork:
    """Reference tronçons, sensors and zones plus a small adjacency graph."""

    def __init__(
        self,
        troncons: Mapping[str, Troncon],
        sensors: Iterable[Sensor],
        zones: Iterable[Zone],
    ) -> None:
        self.troncons = dict(troncons)
        self.sensors = tuple(sensors)
        self.zones = tuple(zones)
        self._sensors_by_troncon: dict[str, tuple[Sensor, ...]] = {}
        for sensor in self.sensors:
            self._sensors_by_troncon.setdefault(sensor.troncon_id, ())
            self._sensors_by_troncon[sensor.troncon_id] += (sensor,)
        unknown = sorted({sensor.troncon_id for sensor in self.sensors} - set(self.troncons))
        if unknown:
            raise ReferenceError(f"sensors reference unknown tronçons: {unknown[:5]}")
        if not self.troncons:
            raise ReferenceError("no tronçon found in the reference data")
        if not self.sensors:
            raise ReferenceError("no sensor found in the reference data")
        self._neighbours = self._build_graph()

    @classmethod
    def load(cls, directory: Path) -> ReferenceNetwork:
        troncons: dict[str, Troncon] = {}
        for row in _read_csv(directory / "troncons.csv"):
            troncon_id = row["troncon_id"]
            if not WAY_ID_PATTERN.fullmatch(troncon_id):
                raise ReferenceError(f"unexpected troncon_id: {troncon_id!r}")
            troncons[troncon_id] = Troncon(
                troncon_id=troncon_id,
                axis_name=row["axis_name"],
                highway_class=row["highway_class"],
                length_m=float(row["length_m"]),
                speed_limit_kmh=float(row["speed_limit_kmh"]),
                free_flow_speed_kmh=float(row["free_flow_speed_kmh"]),
                lanes=_optional_int(row.get("lanes", "")),
                points=parse_wkt_linestring(row["geometry_wkt"]),
            )
        sensors = tuple(
            Sensor(
                sensor_id=row["capteur_id"],
                troncon_id=row["troncon_id"],
                latitude=float(row["latitude"]),
                longitude=float(row["longitude"]),
            )
            for row in _read_csv(directory / "capteurs.csv")
        )
        zones = tuple(
            Zone(
                zone_id=row["zone_id"],
                zone_name=row["zone_name"],
                zone_type=row["zone_type"],
                latitude=float(row["latitude"]),
                longitude=float(row["longitude"]),
                data_origin=row["data_origin"],
            )
            for row in _read_csv(directory / "zones.csv")
        )
        return cls(troncons, sensors, zones)

    def sensors_for(self, troncon_id: str) -> tuple[Sensor, ...]:
        return self._sensors_by_troncon.get(troncon_id, ())

    def _build_graph(self) -> dict[str, tuple[str, ...]]:
        """Connect tronçons that share a named axis or touch at an endpoint."""
        by_name: dict[str, list[str]] = {}
        for troncon in self.troncons.values():
            by_name.setdefault(troncon.axis_name.casefold(), []).append(troncon.troncon_id)
        edges: dict[str, set[str]] = {key: set() for key in self.troncons}
        for group in by_name.values():
            for first in group:
                for second in group:
                    if first != second:
                        edges[first].add(second)
        items = sorted(self.troncons.values(), key=lambda item: item.troncon_id)
        for index, first in enumerate(items):
            for second in items[index + 1 :]:
                if (
                    haversine_m(first.start, second.start) <= LINK_TOLERANCE_M
                    or haversine_m(first.end, second.end) <= LINK_TOLERANCE_M
                    or haversine_m(first.start, second.end) <= LINK_TOLERANCE_M
                    or haversine_m(first.end, second.start) <= LINK_TOLERANCE_M
                ):
                    edges[first.troncon_id].add(second.troncon_id)
                    edges[second.troncon_id].add(first.troncon_id)
        return {key: tuple(sorted(value)) for key, value in edges.items()}

    def neighbours(self, troncon_id: str, max_hops: int = 1) -> dict[str, int]:
        """Return ``{troncon_id: hops}`` excluding the origin, up to ``max_hops``."""
        if troncon_id not in self.troncons:
            raise ReferenceError(f"unknown troncon_id: {troncon_id}")
        seen = {troncon_id: 0}
        frontier = [troncon_id]
        for hop in range(1, max_hops + 1):
            next_frontier: list[str] = []
            for current in frontier:
                for neighbour in self._neighbours.get(current, ()):
                    if neighbour not in seen:
                        seen[neighbour] = hop
                        next_frontier.append(neighbour)
            frontier = next_frontier
            if not frontier:
                break
        seen.pop(troncon_id, None)
        return seen

    def axis_names(self) -> tuple[str, ...]:
        return tuple(sorted({troncon.axis_name for troncon in self.troncons.values()}))

    def zone(self, zone_id: str) -> Zone | None:
        return next((zone for zone in self.zones if zone.zone_id == zone_id), None)
