"""Offline checks for the Phase 6 NiFi → PostgreSQL pipeline.

These tests read the committed flow, SQL and Compose files, so they run without
Docker or network access. The live end-to-end behaviour is covered by
``scripts/smoke_test.py`` (``make smoke``).
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import nifi_import

ROOT = Path(__file__).resolve().parents[1]
MIGRATION = ROOT / "sql" / "migrations" / "006_staging_to_dwh.sql"
FLOW_SNAPSHOT = ROOT / "nifi" / "flows" / "lome-smart-traffic.json"
COMPOSE = ROOT / "docker-compose.yml"
DOCKERFILE = ROOT / "nifi" / "Dockerfile"
ENV_EXAMPLE = ROOT / ".env.example"
SMOKE = ROOT / "scripts" / "smoke_test.py"


def test_staging_migration_is_idempotent_and_windowed() -> None:
    sql = MIGRATION.read_text(encoding="utf-8")

    assert "CREATE OR REPLACE FUNCTION dwh.load_all" in sql
    assert "CREATE OR REPLACE FUNCTION dwh.load_traffic_5min" in sql
    assert "CREATE OR REPLACE FUNCTION dwh.load_events" in sql
    assert "CREATE OR REPLACE FUNCTION dwh.load_weather_hourly" in sql

    # Facts are keyed by the five-minute window start; messages carry the end.
    assert "date_bin('5 minutes', observed_at" in sql
    assert "- interval '5 minutes'" in sql
    assert "ON CONFLICT (troncon_id, time_id) DO UPDATE" in sql
    assert "ON CONFLICT (event_id) DO UPDATE" in sql
    assert "ON CONFLICT (time_id, location_id) DO UPDATE" in sql

    # Late data is picked up from a tolerance window and tracked by a watermark.
    assert "p_lookback interval DEFAULT '6 hours'" in sql
    assert "ops.etl_watermark" in sql
    assert "ops.etl_run" in sql

    # Exact duplicates must not advance the arrival watermark.
    assert "IS DISTINCT FROM (to_jsonb(OLD) - 'ingested_at')" in sql
    # Events keep the text[] contract and are expanded with unnest.
    assert "unnest(e.affected_troncon_ids)" in sql
    assert "jsonb_array_elements_text" not in sql


def test_staging_contracts_cover_every_branch() -> None:
    branches = {branch["name"] for branch in nifi_import.BRANCHES}
    assert set(nifi_import.STAGING) == branches
    assert {item["table"] for item in nifi_import.STAGING.values()} == {
        "sensor_flow",
        "sensor_speed",
        "events",
        "weather",
    }

    # Events keep an array contract; the parameterized insert casts it to text[].
    event_fields = {
        field["name"]: field["type"] for field in nifi_import.STAGING["events"]["schema"]["fields"]
    }
    assert event_fields["affected_troncon_ids"] == {"type": "array", "items": "string"}


def test_flow_parameters_include_the_postgres_connection(monkeypatch) -> None:
    for key in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD", "NIFI_POSTGRES_JDBC_URL"):
        monkeypatch.delenv(key, raising=False)

    parameters, sensitive = nifi_import.build_parameters()
    assert parameters["postgres.jdbc.url"] == (
        "jdbc:postgresql://postgres:5432/traffic?stringtype=unspecified"
    )
    assert parameters["postgres.user"] == "traffic"
    assert "postgres.password" in sensitive


def test_flow_snapshot_stages_and_loads_like_the_database() -> None:
    definition = json.loads(FLOW_SNAPSHOT.read_text(encoding="utf-8"))
    processors = definition["flowContents"]["processors"]
    by_name = {processor["name"]: processor for processor in processors}

    for branch in ("flow", "speed", "weather"):
        staging = by_name[f"stage-{branch}"]
        assert staging["type"].endswith("PutDatabaseRecord")
        assert staging["properties"]["Statement Type"] == "UPSERT"
        assert staging["properties"]["Schema Name"] == "staging"
        assert staging["properties"]["Update Keys"] == "event_id"
        assert staging["properties"]["Record Reader"]

    # NiFi cannot bind a record array to text[]: events go through PutSQL.
    events = by_name["stage-events"]
    assert events["type"].endswith("PutSQL")
    assert "?::text[]" in events["properties"]["SQL Statement"]
    assert "ON CONFLICT (event_id) DO UPDATE" in events["properties"]["SQL Statement"]
    params = by_name["stage-events-params"]
    assert params["type"].endswith("UpdateAttribute")
    assert params["properties"]["sql.args.5.value"].startswith("${affected_troncon_ids")

    # Parameter attributes are produced by extract-events; wiring the insert
    # straight from validate-events would give PutSQL empty attributes.
    connections = {
        (
            connection["source"]["name"],
            connection["destination"]["name"],
            tuple(connection["selectedRelationships"]),
        )
        for connection in definition["flowContents"]["connections"]
    }
    assert ("extract-events", "stage-events-params", ("matched",)) in connections
    assert not any(
        source == "validate-events" and destination == "stage-events-params"
        for source, destination, _ in connections
    )

    loader = by_name["dwh-load"]
    assert loader["type"].endswith("ExecuteSQL")
    assert "dwh.load_all" in loader["properties"]["SQL Query"]

    service_names = {
        service["name"] for service in definition["flowContents"]["controllerServices"]
    }
    assert {"reader-flow", "reader-speed", "reader-weather"} <= service_names
    assert "reader-events" not in service_names
    assert "postgres-service" in service_names

    serialized = json.dumps(definition)
    assert "local-postgres-password-change-me" not in serialized


def test_nifi_disables_the_content_archive() -> None:
    compose = COMPOSE.read_text(encoding="utf-8")
    assert 'NIFI_CONTENT_REPOSITORY_ARCHIVE_ENABLED: "false"' in compose
    adr = (ROOT / "docs" / "adr" / "0011-nifi-content-archive.md").read_text(encoding="utf-8")
    assert "archive file size constraints" in adr


def test_nifi_image_pins_the_postgres_driver() -> None:
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    compose = COMPOSE.read_text(encoding="utf-8")
    env_example = ENV_EXAMPLE.read_text(encoding="utf-8")

    assert "FROM ${NIFI_BASE_IMAGE}" in dockerfile
    assert "postgresql-${POSTGRES_JDBC_VERSION}.jar" in dockerfile
    assert "sha256sum --check" in dockerfile
    assert re.search(r"POSTGRES_JDBC_SHA256=[0-9a-f]{64}", env_example)
    assert "context: ./nifi" in compose
    assert "NIFI_BASE_IMAGE" in compose


def test_smoke_test_uses_a_deterministic_offline_window() -> None:
    script = SMOKE.read_text(encoding="utf-8")
    # Outside the demo week: the run must not delete or shadow demo facts.
    assert "2026-11-19T00:00:00Z" in script
    assert "--weather-source" in script and "fixture" in script
    assert "dwh.fact_trafic_5min" in script
    assert "SENSORS_PER_TOPIC" in script and "duplicate" in script.lower()
    # The window is cleared first so the check proves a fresh live ingestion,
    # and removed again after a pass unless --keep is requested. Cleanup retries
    # until late in-flight writes settle, so the demo dataset never shifts.
    assert "reset_window()" in script
    assert "cleanup_window()" in script
    assert "--keep" in script
    assert "EXPECTED_EVENTS" in script
    assert "staging.events" in script
