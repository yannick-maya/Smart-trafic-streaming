"""Load the reference CSV files into the warehouse dimensions.

The CSV files under ``data/reference/`` are the committed, OSM-derived source of
truth (phase 2). They are upserted by natural key so the loader can run on every
``make migrate`` without duplicating rows. The load order respects foreign keys:
segments first, then sensors, then zones.

All three statements are sent in one transaction so a slow Docker/psql
round-trip is paid once instead of three times.
"""

from __future__ import annotations

import csv
from pathlib import Path

import db

ROOT = Path(__file__).resolve().parents[1]
REFERENCE_DIR = ROOT / "data" / "reference"


def _text(value: str | None) -> str:
    if value is None or value == "":
        return "NULL"
    return "'" + value.replace("'", "''") + "'"


def _number(value: str | None) -> str:
    if value is None or value.strip() == "":
        return "NULL"
    return repr(float(value))


def _read(name: str) -> list[dict[str, str]]:
    with (REFERENCE_DIR / name).open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _troncons_sql() -> tuple[str, int]:
    rows = _read("troncons.csv")
    values = [
        "("
        + ", ".join(
            [
                _text(row["troncon_id"]),
                _text(row["osm_way_ids"]),
                _text(row["axis_name"]),
                _text(row["highway_class"]),
                _number(row["lanes"]),
                _number(row["length_m"]),
                _number(row["speed_limit_kmh"]),
                _number(row["free_flow_speed_kmh"]),
                f"ST_GeomFromText({_text(row['geometry_wkt'])}, 4326)",
                _text(row["data_origin"]),
            ]
        )
        + ")"
        for row in rows
    ]
    sql = (
        "INSERT INTO dwh.dim_troncon (troncon_id, osm_way_ids, axis_name, highway_class, "
        "lanes, length_m, speed_limit_kmh, free_flow_speed_kmh, geom, data_origin)\nVALUES\n"
        + ",\n".join(values)
        + "\nON CONFLICT (troncon_id) DO UPDATE SET "
        "osm_way_ids = EXCLUDED.osm_way_ids, axis_name = EXCLUDED.axis_name, "
        "highway_class = EXCLUDED.highway_class, lanes = EXCLUDED.lanes, "
        "length_m = EXCLUDED.length_m, speed_limit_kmh = EXCLUDED.speed_limit_kmh, "
        "free_flow_speed_kmh = EXCLUDED.free_flow_speed_kmh, geom = EXCLUDED.geom, "
        "data_origin = EXCLUDED.data_origin, updated_at = now();"
    )
    return sql, len(rows)


def _capteurs_sql() -> tuple[str, int]:
    rows = _read("capteurs.csv")
    values = [
        "("
        + ", ".join(
            [
                _text(row["capteur_id"]),
                _text(row["troncon_id"]),
                _text(row["sensor_type"]),
                _number(row["latitude"]),
                _number(row["longitude"]),
                f"ST_SetSRID(ST_MakePoint({_number(row['longitude'])}, "
                f"{_number(row['latitude'])}), 4326)",
                _text(row["data_origin"]),
            ]
        )
        + ")"
        for row in rows
    ]
    sql = (
        "INSERT INTO dwh.dim_capteur (capteur_id, troncon_id, sensor_type, latitude, "
        "longitude, geom, data_origin)\nVALUES\n"
        + ",\n".join(values)
        + "\nON CONFLICT (capteur_id) DO UPDATE SET "
        "troncon_id = EXCLUDED.troncon_id, sensor_type = EXCLUDED.sensor_type, "
        "latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude, "
        "geom = EXCLUDED.geom, data_origin = EXCLUDED.data_origin, updated_at = now();"
    )
    return sql, len(rows)


def _zones_sql() -> tuple[str, int]:
    rows = _read("zones.csv")
    values = [
        "("
        + ", ".join(
            [
                _text(row["zone_id"]),
                _text(row["zone_name"]),
                _text(row["zone_type"]),
                _number(row["latitude"]),
                _number(row["longitude"]),
                f"ST_GeomFromText({_text(row['footprint_wkt'])}, 4326)"
                if row["footprint_wkt"]
                else "NULL",
                _text(row["footprint_method"]),
                _text(row["data_origin"]),
                _text(row["source_osm_id"]),
            ]
        )
        + ")"
        for row in rows
    ]
    sql = (
        "INSERT INTO dwh.dim_zone (zone_id, zone_name, zone_type, latitude, longitude, "
        "footprint, footprint_method, data_origin, source_osm_id)\nVALUES\n"
        + ",\n".join(values)
        + "\nON CONFLICT (zone_id) DO UPDATE SET "
        "zone_name = EXCLUDED.zone_name, zone_type = EXCLUDED.zone_type, "
        "latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude, "
        "footprint = EXCLUDED.footprint, footprint_method = EXCLUDED.footprint_method, "
        "data_origin = EXCLUDED.data_origin, source_osm_id = EXCLUDED.source_osm_id, "
        "updated_at = now();"
    )
    return sql, len(rows)


def load_all() -> dict[str, int]:
    counts: dict[str, int] = {}
    statements: list[str] = []
    for name, builder in (
        ("dim_troncon", _troncons_sql),
        ("dim_capteur", _capteurs_sql),
        ("dim_zone", _zones_sql),
    ):
        sql, count = builder()
        statements.append(sql)
        counts[name] = count
    db.run_sql("\n\n".join(statements), single_transaction=True)
    return counts


if __name__ == "__main__":
    for name, count in load_all().items():
        print(f"loaded {count:>4} rows into dwh.{name}")
