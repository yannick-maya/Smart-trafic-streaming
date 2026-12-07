"""Load the deterministic demo dataset used to validate the views offline.

``sql/testdata/seed_demo.sql`` seeds a simulated week of traffic facts and one
event. The hourly weather is loaded from the **real** committed Open-Meteo
fixture (``data/fixtures/weather/open-meteo-lome-2026-11-16.json``) and keeps
``data_origin = 'real'``; no synthetic weather is inserted.

Run ``python scripts/migrate.py`` first so the dimensions and time grid exist.
The seed is idempotent.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import backfill_weather
import db

ROOT = Path(__file__).resolve().parents[1]
SEED_FILE = ROOT / "sql" / "testdata" / "seed_demo.sql"
WEATHER_FIXTURE = ROOT / "data" / "fixtures" / "weather" / "open-meteo-lome-2026-11-16.json"
LOCATION_ID = "lome-centre"


def _meteo_condition(precipitation_mm: float) -> int:
    if precipitation_mm <= 0.1:
        return 0
    if precipitation_mm < 2.0:
        return 1
    if precipitation_mm < 7.5:
        return 2
    return 3


def load_fixture_weather() -> int:
    """Insert the real Open-Meteo fixture hours into ``dwh.fact_meteo_horaire``."""
    document = json.loads(WEATHER_FIXTURE.read_text(encoding="utf-8"))
    messages = list(backfill_weather.weather_messages(document, LOCATION_ID))
    if not messages:
        raise RuntimeError(f"weather fixture {WEATHER_FIXTURE} has no complete hour")

    values = [
        "("
        + ", ".join(
            [
                f"'{message['observed_at']}'::timestamptz",
                f"'{message['location_id']}'",
                repr(round(float(message["temperature_c"]), 2)),
                str(int(message["relative_humidity_pct"])),
                repr(round(float(message["precipitation_mm"]), 2)),
                repr(round(float(message["wind_speed_kmh"]), 2)),
                "NULL",
                str(_meteo_condition(float(message["precipitation_mm"]))),
                "true" if float(message["precipitation_mm"]) > 0 else "false",
                "'real'",
                "now()",
            ]
        )
        + ")"
        for message in messages
    ]
    sql = (
        "INSERT INTO dwh.fact_meteo_horaire (time_id, location_id, temperature_c, "
        "relative_humidity_pct, precipitation_mm, wind_speed_kmh, visibility_m, "
        "meteo_condition_id, is_rain, data_origin, updated_at)\nVALUES\n"
        + ",\n".join(values)
        + "\nON CONFLICT (time_id, location_id) DO UPDATE SET "
        "temperature_c = EXCLUDED.temperature_c, "
        "relative_humidity_pct = EXCLUDED.relative_humidity_pct, "
        "precipitation_mm = EXCLUDED.precipitation_mm, "
        "wind_speed_kmh = EXCLUDED.wind_speed_kmh, "
        "visibility_m = EXCLUDED.visibility_m, "
        "meteo_condition_id = EXCLUDED.meteo_condition_id, "
        "is_rain = EXCLUDED.is_rain, data_origin = EXCLUDED.data_origin, "
        "updated_at = now();"
    )
    db.run_sql(sql)
    return len(messages)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args(argv)

    db.load_env()
    db.wait_ready(timeout_seconds=args.timeout)
    db.run_sql_file(SEED_FILE, single_transaction=True)
    load_fixture_weather()

    summary = db.scalar(
        "SELECT format('fact_trafic_5min=%s fact_meteo_horaire=%s fact_evenement=%s', "
        "(SELECT count(*) FROM dwh.fact_trafic_5min), "
        "(SELECT count(*) FROM dwh.fact_meteo_horaire), "
        "(SELECT count(*) FROM dwh.fact_evenement));"
    )
    print(f"seeded demo data: {summary}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
