"""Offline checks for the Phase 4 NiFi flow and weather backfill."""

from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path

import backfill_weather
import nifi_import
from jsonschema import Draft202012Validator
from local_env import load_env_file

ROOT = Path(__file__).resolve().parents[1]
WEATHER_FIXTURE = ROOT / "data" / "fixtures" / "weather" / "open-meteo-lome-2026-11-16.json"
WEATHER_SCHEMA = ROOT / "simulator" / "schemas" / "traffic.weather.schema.json"
FLOW_SNAPSHOT = ROOT / "nifi" / "flows" / "lome-smart-traffic.json"


def test_backfill_messages_match_weather_contract() -> None:
    document = json.loads(WEATHER_FIXTURE.read_text(encoding="utf-8"))
    messages = list(backfill_weather.weather_messages(document, "lome-centre"))

    assert len(messages) == 24
    assert messages[0]["observed_at"] == "2026-11-16T00:00:00Z"
    assert messages[12]["observed_at"] == "2026-11-16T12:00:00Z"
    assert {message["data_origin"] for message in messages} == {"real"}

    schema = json.loads(WEATHER_SCHEMA.read_text(encoding="utf-8"))
    validator = Draft202012Validator(schema)
    for message in messages:
        validator.validate(message)

    # Event ids are deterministic so a backfill can be replayed safely.
    repeated = list(backfill_weather.weather_messages(document, "lome-centre"))
    assert [m["event_id"] for m in messages] == [m["event_id"] for m in repeated]


def test_backfill_url_and_cache_are_deterministic(tmp_path: Path) -> None:
    url = backfill_weather.build_url(
        backfill_weather.DEFAULT_API_URL, date(2026, 11, 16), date(2026, 11, 17), 6.1319, 1.2228
    )
    assert "start_date=2026-11-16" in url
    assert "end_date=2026-11-17" in url
    assert "hourly=temperature_2m%2Crelative_humidity_2m" in url
    assert "timezone=UTC" in url

    first = backfill_weather.cache_path(
        tmp_path, date(2026, 11, 16), date(2026, 11, 16), 6.1319, 1.2228
    )
    second = backfill_weather.cache_path(
        tmp_path, date(2026, 11, 16), date(2026, 11, 16), 6.1319, 1.2228
    )
    assert first == second
    assert first.parent == tmp_path
    assert first.name.startswith("open-meteo-archive_2026-11-16_")


def test_parameter_context_uses_topics_and_sensitive_secrets(monkeypatch) -> None:
    for key in (
        "NIFI_KAFKA_BOOTSTRAP_SERVERS",
        "MINIO_RAW_BUCKET",
        "MINIO_QUARANTINE_BUCKET",
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
    ):
        monkeypatch.delenv(key, raising=False)

    parameters, sensitive = nifi_import.build_parameters()
    assert parameters["topic.flow"] == "traffic.sensor.flow"
    assert parameters["topic.speed"] == "traffic.sensor.speed"
    assert parameters["topic.events"] == "traffic.events"
    assert parameters["topic.weather"] == "traffic.weather"
    assert parameters["topic.dlq"] == "traffic.dlq"
    assert parameters["minio.raw.bucket"] == "traffic-raw"
    assert parameters["minio.quarantine.bucket"] == "traffic-quarantine"
    assert sensitive == {"minio.access.key", "minio.secret.key", "postgres.password"}
    assert "current=" in parameters["weather.api.url"]


def test_flow_snapshot_has_the_expected_shape() -> None:
    definition = json.loads(FLOW_SNAPSHOT.read_text(encoding="utf-8"))
    contents = definition["flowContents"]
    processors = contents["processors"]
    by_name = {processor["name"]: processor for processor in processors}

    for branch in ("flow", "speed", "events", "weather"):
        assert by_name[f"consume-{branch}"]["type"].endswith("ConsumeKafka")
        assert by_name[f"validate-{branch}"]["type"].endswith("ValidateJson")
        assert by_name[f"raw-put-{branch}"]["type"].endswith("PutS3Object")
        assert by_name[f"quarantine-build-{branch}"]["type"].endswith("AttributesToJSON")
        assert by_name[f"quarantine-publish-{branch}"]["type"].endswith("PublishKafka")

    assert by_name["weather-http"]["type"].endswith("InvokeHTTP")
    assert by_name["weather-schedule"]["type"].endswith("GenerateFlowFile")

    object_keys = [
        processor["properties"].get("Object Key", "")
        for processor in processors
        if processor["type"].endswith("PutS3Object")
    ]
    assert object_keys
    assert all("topic=${kafka.topic}/date=${date}/hour=${hour}" in key for key in object_keys)

    serialized = json.dumps(definition)
    assert "local-minio-password-change-me" not in serialized
    assert "local-nifi-password-change-me" not in serialized


def test_env_loader_does_not_override(monkeypatch, tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("LOME_TEST_VALUE=from-file\n# comment\n", encoding="utf-8")
    monkeypatch.delenv("LOME_TEST_VALUE", raising=False)
    load_env_file(env_file)
    assert os.environ["LOME_TEST_VALUE"] == "from-file"

    monkeypatch.setenv("LOME_TEST_VALUE", "from-shell")
    load_env_file(env_file)
    assert os.environ["LOME_TEST_VALUE"] == "from-shell"
