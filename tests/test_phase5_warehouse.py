"""Phase 5 checks for the PostGIS warehouse.

The static tests read the SQL files and documentation offline and run everywhere.
The integration tests exercise the live Compose PostgreSQL service and are
skipped automatically when it is not running.
"""

from __future__ import annotations

import os
import re
import socket
import subprocess
import sys
from pathlib import Path

import db
import explain_kpis
import pytest
from local_env import load_env_file

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / "sql" / "migrations"
VIEWS = ROOT / "sql" / "views"
SEED = ROOT / "sql" / "testdata" / "seed_demo.sql"
KPIS_DOC = ROOT / "docs" / "kpis.md"

REQUIRED_TABLES = (
    "dwh.dim_troncon",
    "dwh.dim_capteur",
    "dwh.dim_zone",
    "dwh.dim_temps",
    "dwh.dim_meteo",
    "dwh.dim_evenement_type",
    "dwh.fact_trafic_5min",
    "dwh.fact_evenement",
    "dwh.bridge_evenement_troncon",
    "dwh.fact_meteo_horaire",
    "staging.sensor_flow",
    "staging.sensor_speed",
    "staging.weather",
    "staging.events",
)


def _all_sql() -> str:
    return "\n".join(path.read_text(encoding="utf-8") for path in sorted(MIGRATIONS.glob("*.sql")))


def _postgres_ready() -> bool:
    """Check the exposed PostgreSQL port without invoking the Docker CLI.

    The Docker CLI can block for a long time when the engine or the data volume
    stalls; a bounded TCP probe keeps integration tests from hanging and simply
    skips them when the platform is not running.
    """
    load_env_file(ROOT / ".env")
    host = os.environ.get("POSTGRES_HOST", "127.0.0.1")
    port = int(os.environ.get("POSTGRES_PORT", "5433"))
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except OSError:
        return False


def _run(script: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(ROOT / "scripts" / script), *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=300,
    )


@pytest.fixture(scope="module")
def warehouse() -> None:
    if not _postgres_ready():
        pytest.skip("Postgres is not running; start it with `docker compose up -d postgres`")
    db.load_env()
    migrated = _run("migrate.py")
    assert migrated.returncode == 0, migrated.stderr
    # Seeding a full week is the slow part; reuse an existing demo dataset so
    # repeated `make test` runs stay fast on slow disks. `make db-seed` forces a
    # refresh when the generator changes.
    if int(db.scalar("SELECT count(*) FROM dwh.fact_trafic_5min;")) == 0:
        seeded = _run("seed_demo.py")
        assert seeded.returncode == 0, seeded.stderr


def _counts() -> dict[str, int]:
    tables = (
        "dwh.fact_trafic_5min",
        "dwh.fact_meteo_horaire",
        "dwh.fact_evenement",
        "dwh.dim_troncon",
        "dwh.dim_capteur",
        "dwh.dim_zone",
    )
    union = " UNION ALL ".join(
        f"SELECT '{table}' AS name, count(*) AS n FROM {table}" for table in tables
    )
    output = db.scalar(f"SELECT string_agg(name || '=' || n, ';' ORDER BY name) FROM ({union}) q;")
    return {name: int(value) for name, value in (part.split("=") for part in output.split(";"))}


def test_migrations_are_numbered_and_idempotent_sql() -> None:
    paths = sorted(MIGRATIONS.glob("*.sql"))
    prefixes = [int(path.name.split("_", 1)[0]) for path in paths]
    assert prefixes == list(range(1, len(paths) + 1))

    sql = _all_sql()
    for table in REQUIRED_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql, table

    # Progression tracking must be idempotent.
    assert "ON CONFLICT" in sql
    assert "CREATE SCHEMA IF NOT EXISTS staging" in sql
    assert "CREATE SCHEMA IF NOT EXISTS dwh" in sql
    assert "CREATE SCHEMA IF NOT EXISTS ops" in sql


def test_origin_and_geometry_requirements_are_enforced() -> None:
    sql = _all_sql()
    for table in (
        "dwh.fact_trafic_5min",
        "dwh.fact_meteo_horaire",
        "dwh.fact_evenement",
        "dwh.dim_troncon",
        "dwh.dim_capteur",
    ):
        block = sql[sql.index(f"CREATE TABLE IF NOT EXISTS {table}") :]
        block = block[: block.index(");")]
        assert "data_origin" in block
        assert "IN ('real', 'simulated')" in block

    assert "geometry(LineString, 4326)" in sql
    assert "USING gist (geom)" in sql
    assert "USING gist (footprint)" in sql
    assert "PRIMARY KEY (troncon_id, time_id)" in sql


def test_time_dimension_uses_five_minute_grain() -> None:
    sql = (MIGRATIONS / "005_seed_dim_temps.sql").read_text(encoding="utf-8")
    assert "interval '5 minutes'" in sql
    assert "is_peak_am" in sql and "is_peak_pm" in sql and "is_weekend" in sql
    assert "ON CONFLICT (time_id) DO NOTHING" in sql


def test_kpi_views_are_documented_and_named_consistently() -> None:
    documented = set(re.findall(r"dwh\.(v_[a-z0-9_]+)", KPIS_DOC.read_text(encoding="utf-8")))
    assert documented, "docs/kpis.md must reference the KPI views"
    view_files = {path.name for path in VIEWS.glob("*.sql")}
    for view in documented:
        assert any(view in name for name in view_files), f"{view} has no SQL file"


def test_service_level_thresholds_match_the_documentation() -> None:
    doc = KPIS_DOC.read_text(encoding="utf-8")
    for threshold in ("0,85", "0,67", "0,50", "0,40", "0,30"):
        assert threshold in doc
    seed_sql = SEED.read_text(encoding="utf-8")
    for threshold in ("0.85", "0.67", "0.50", "0.40", "0.30"):
        assert f"> {threshold}" in seed_sql
    assert "'simulated'" in seed_sql
    assert "ON CONFLICT (troncon_id, time_id) DO UPDATE" in seed_sql


@pytest.mark.integration
def test_migrate_and_seed_are_idempotent(warehouse: None) -> None:
    before = _counts()

    migrated = _run("migrate.py")
    assert migrated.returncode == 0, migrated.stderr
    assert "0 migration(s)" in migrated.stdout

    assert _counts() == before
    assert before["dwh.fact_meteo_horaire"] >= 24
    assert before["dwh.fact_evenement"] >= 1


@pytest.mark.integration
def test_views_are_coherent_with_the_demo_dataset(warehouse: None) -> None:
    overview = db.scalar(
        "SELECT format('%s|%s|%s|%s', "
        "(SELECT count(*) FROM dwh.dim_troncon), "
        "(SELECT count(*) FROM dwh.v_kpi_trafic_courant), "
        "(SELECT max(time_id) FROM dwh.fact_trafic_5min), "
        "(SELECT count(*) FROM dwh.v_kpi_trafic_courant "
        " WHERE service_level NOT IN ('A','B','C','D','E','F')));"
    )
    troncons, current, latest_fact, invalid_levels = overview.split("|")
    assert int(current) == int(troncons)
    assert latest_fact
    assert db.scalar("SELECT max(time_id) FROM dwh.v_kpi_trafic_courant;") == latest_fact
    assert invalid_levels == "0"

    expected_speed = db.scalar(
        "SELECT round(avg(avg_speed_kmh), 2) FROM dwh.fact_trafic_5min "
        "WHERE time_id = (SELECT max(time_id) FROM dwh.fact_trafic_5min);"
    )
    actual_speed = db.scalar(
        "SELECT avg_speed_kmh FROM dwh.v_kpi_reseau_5min ORDER BY time_id DESC LIMIT 1;"
    )
    assert actual_speed == expected_speed

    db.run_sql(
        "DO $$ BEGIN "
        "IF EXISTS (SELECT 1 FROM dwh.v_top_congestion WHERE service_level NOT IN ('D','E','F')) "
        "THEN RAISE EXCEPTION 'v_top_congestion contains a fluid segment'; END IF; "
        "IF NOT EXISTS (SELECT 1 FROM dwh.v_top_congestion WHERE congestion_rank = 1) "
        "THEN RAISE EXCEPTION 'v_top_congestion is empty'; END IF; "
        "END $$;"
    )


@pytest.mark.integration
def test_rain_impact_view_uses_real_weather(warehouse: None) -> None:
    total, real, rainy, impact = db.scalar(
        "SELECT format('%s|%s|%s|%s', "
        "(SELECT count(*) FROM dwh.fact_meteo_horaire), "
        "(SELECT count(*) FROM dwh.fact_meteo_horaire WHERE data_origin = 'real'), "
        "(SELECT count(*) FROM dwh.fact_meteo_horaire WHERE is_rain), "
        "(SELECT count(*) FROM dwh.v_impact_pluie WHERE rain_windows > 0));"
    ).split("|")
    assert total == real
    assert int(rainy) > 0
    assert int(impact) > 0


@pytest.mark.integration
def test_main_kpi_queries_use_the_time_index(warehouse: None) -> None:
    for label, query in explain_kpis.QUERIES:
        if label not in explain_kpis.INDEX_QUERIES:
            continue
        plan = explain_kpis.explain(query)
        assert "Seq Scan on fact_trafic_5min" not in plan, plan
        assert "idx_fact_trafic_time" in plan, plan
