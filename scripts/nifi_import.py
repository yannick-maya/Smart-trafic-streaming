"""Build the Apache NiFi ingestion flow for the Lomé smart traffic platform.

The flow is generated from code so that it is reproducible and reviewable: the
JSON snapshot under ``nifi/flows/`` is produced by ``nifi_export.py`` and is
never edited by hand. Running this script is idempotent: the managed process
group and parameter context are rebuilt from scratch, which also makes a fresh
platform converge to the same state.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from local_env import load_env_file
from nifi_client import NiFiClient

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = ROOT / "simulator" / "schemas"
GROUP_NAME = "lome-smart-traffic"
PARAMETER_CONTEXT_NAME = "lome-smart-traffic"

# Continuous warehouse refresh cadence. Phase 6 asks for 1-5 minutes; one minute
# keeps the end-to-end latency close to the simulator's 5-minute windows while
# staying cheap (one set-based transaction per run, no staging rows = no work).
DWH_LOAD_SCHEDULE = "1 min"

# Processor, controller-service and flow labels are in English like the code.
TYPES = {
    "consume": "org.apache.nifi.kafka.processors.ConsumeKafka",
    "publish": "org.apache.nifi.kafka.processors.PublishKafka",
    "validate": "org.apache.nifi.processors.standard.ValidateJson",
    "evaluate": "org.apache.nifi.processors.standard.EvaluateJsonPath",
    "update": "org.apache.nifi.processors.attributes.UpdateAttribute",
    "extract": "org.apache.nifi.processors.standard.ExtractText",
    "replace": "org.apache.nifi.processors.standard.ReplaceText",
    "attributes_json": "org.apache.nifi.processors.standard.AttributesToJSON",
    "put_s3": "org.apache.nifi.processors.aws.s3.PutS3Object",
    "invoke_http": "org.apache.nifi.processors.standard.InvokeHTTP",
    "generate": "org.apache.nifi.processors.standard.GenerateFlowFile",
    "log": "org.apache.nifi.processors.standard.LogAttribute",
    "put_db": "org.apache.nifi.processors.standard.PutDatabaseRecord",
    "put_sql": "org.apache.nifi.processors.standard.PutSQL",
    "execute_sql": "org.apache.nifi.processors.standard.ExecuteSQL",
}
SERVICES = {
    "kafka": "org.apache.nifi.kafka.service.Kafka3ConnectionService",
    "aws": (
        "org.apache.nifi.processors.aws.credentials.provider.service."
        "AWSCredentialsProviderControllerService"
    ),
    "dbcp": "org.apache.nifi.dbcp.DBCPConnectionPool",
    "json_reader": "org.apache.nifi.json.JsonTreeReader",
}

BRANCHES = (
    {
        "name": "flow",
        "topic": "topic.flow",
        "schema": "traffic.sensor.flow.schema.json",
        "time_field": "observed_at",
        "data_origin": "simulated",
    },
    {
        "name": "speed",
        "topic": "topic.speed",
        "schema": "traffic.sensor.speed.schema.json",
        "time_field": "observed_at",
        "data_origin": "simulated",
    },
    {
        "name": "events",
        "topic": "topic.events",
        "schema": "traffic.events.schema.json",
        "time_field": "started_at",
        "data_origin": "simulated",
    },
    {
        "name": "weather",
        "topic": "topic.weather",
        "schema": "traffic.weather.schema.json",
        "time_field": "observed_at",
        "data_origin": "real",
        "filename": "${observed_at:replaceAll(':','')}.json",
    },
)

# Staging landing tables (phase 6) and the Avro schema each reader applies.
#
# UUIDs and timestamps stay `string` in the record schema on purpose. The DBCP
# connection URL sets `stringtype=unspecified`, so PostgreSQL infers the real
# parameter type from the target column and parses the ISO text itself. This is
# more robust than inferring the schema, which would guess `string` for every
# value and could not distinguish numeric columns.
STAGING = {
    "flow": {
        "table": "sensor_flow",
        "schema": {
            "type": "record",
            "name": "sensor_flow",
            "fields": [
                {"name": "event_id", "type": "string"},
                {"name": "observed_at", "type": "string"},
                {"name": "sensor_id", "type": "string"},
                {"name": "troncon_id", "type": "string"},
                {"name": "vehicle_count_5min", "type": "int"},
                {"name": "two_wheeler_share", "type": "double"},
                {"name": "data_origin", "type": "string"},
            ],
        },
    },
    "speed": {
        "table": "sensor_speed",
        "schema": {
            "type": "record",
            "name": "sensor_speed",
            "fields": [
                {"name": "event_id", "type": "string"},
                {"name": "observed_at", "type": "string"},
                {"name": "sensor_id", "type": "string"},
                {"name": "troncon_id", "type": "string"},
                {"name": "average_speed_kmh", "type": "double"},
                {"name": "occupancy_rate", "type": "double"},
                {"name": "service_level", "type": "string"},
                {"name": "data_origin", "type": "string"},
            ],
        },
    },
    "events": {
        "table": "events",
        "schema": {
            "type": "record",
            "name": "traffic_event",
            "fields": [
                {"name": "event_id", "type": "string"},
                {"name": "event_type", "type": "string"},
                {"name": "started_at", "type": "string"},
                {"name": "ends_at", "type": "string"},
                {"name": "affected_troncon_ids", "type": {"type": "array", "items": "string"}},
                {"name": "severity", "type": "int"},
                {"name": "description", "type": ["null", "string"], "default": None},
                {"name": "data_origin", "type": "string"},
            ],
        },
    },
    "weather": {
        "table": "weather",
        "schema": {
            "type": "record",
            "name": "weather_observation",
            "fields": [
                {"name": "event_id", "type": "string"},
                {"name": "observed_at", "type": "string"},
                {"name": "location_id", "type": "string"},
                {"name": "latitude", "type": "double"},
                {"name": "longitude", "type": "double"},
                {"name": "temperature_c", "type": "double"},
                {"name": "relative_humidity_pct", "type": "int"},
                {"name": "precipitation_mm", "type": "double"},
                {"name": "wind_speed_kmh", "type": "double"},
                {"name": "visibility_m", "type": ["null", "int"], "default": None},
                {"name": "data_origin", "type": "string"},
            ],
        },
    },
}

UTC_NOW = "${now():format('yyyy-MM-dd HH:mm:ss', 'UTC'):replace(' ','T'):append('Z')}"

# `PutDatabaseRecord` cannot bind a NiFi record array to a PostgreSQL `text[]`
# column: the record reader produces `Object[]`, which the JDBC driver tries to
# encode as an array of `java.lang.Object` and rejects. The events branch thus
# lands through a parameterized `PutSQL`; the array is passed as a PostgreSQL
# array literal (`{...}`) built from the validated JSON array attribute.
EVENTS_SQL = """INSERT INTO staging.events (
    event_id, event_type, started_at, ends_at, affected_troncon_ids,
    severity, description, data_origin
) VALUES (
    ?::uuid, ?, ?::timestamptz, ?::timestamptz, ?::text[], ?, ?, ?
) ON CONFLICT (event_id) DO UPDATE SET
    event_type = EXCLUDED.event_type,
    started_at = EXCLUDED.started_at,
    ends_at = EXCLUDED.ends_at,
    affected_troncon_ids = EXCLUDED.affected_troncon_ids,
    severity = EXCLUDED.severity,
    description = EXCLUDED.description,
    data_origin = EXCLUDED.data_origin"""


class FlowBuilder:
    """Create the whole flow through the NiFi REST API."""

    def __init__(self, client: NiFiClient, parameters: dict[str, str], sensitive: set[str]) -> None:
        self.client = client
        self.parameters = parameters
        self.sensitive = sensitive
        self.processor_types = client.processor_types()
        self.service_types = client.controller_service_types()
        self.group_id: str = ""
        self.ids: dict[str, str] = {}
        self.service_names: set[str] = set()
        self._context_id: str = ""

    # ------------------------------------------------------------------ reset
    def reset(self) -> None:
        root = self.client.root_group_id()
        existing = self.client.find_child_group(root, GROUP_NAME)
        if existing is not None:
            group_id = existing["id"]
            print(f"removing existing process group {group_id}")
            try:
                self.client.stop_process_group(group_id)
                self.client.wait_for_process_group_stopped(group_id)
            except Exception as exc:
                print(f"warning: could not stop process group cleanly: {exc}")
            for service in self.client.controller_services(group_id):
                if service["component"].get("state") == "ENABLED":
                    try:
                        self.client.set_controller_service_state(service["id"], "DISABLED")
                    except Exception as exc:
                        print(f"warning: could not disable {service['id']}: {exc}")
            self.client.drop_connection_queues(group_id)
            self.client.delete_process_group(group_id)

        context = self.client.find_parameter_context(PARAMETER_CONTEXT_NAME)
        if context is not None:
            self.client.delete(
                f"/nifi-api/parameter-contexts/{context['id']}",
                context["revision"]["version"],
            )

    # ------------------------------------------------------------------ build
    def build(self) -> None:
        self.reset()
        self._create_parameter_context()
        self._create_group()
        self._create_services()
        self._create_weather_producer()
        for index, branch in enumerate(BRANCHES):
            self._create_branch(branch, index)
        self._create_dwh_loader()
        self._create_log_sink()
        self._wire_log_failures()
        self._enable_services()
        self._check_processors()
        self.client.start_process_group(self.group_id)
        print(f"flow {GROUP_NAME!r} started ({self.group_id})")

    def _create_parameter_context(self) -> None:
        created = self.client.create_parameter_context(
            PARAMETER_CONTEXT_NAME,
            "Local paths and credentials for the Lomé ingestion flow",
            self.parameters,
            self.sensitive,
        )
        self._context_id = created["id"]

    def _create_group(self) -> None:
        created = self.client.create_process_group(
            self.client.root_group_id(), GROUP_NAME, 200, 200
        )
        self.group_id = created["id"]
        self.client.bind_parameter_context(self.group_id, self._context_id)
        print(f"created process group {GROUP_NAME!r} ({self.group_id})")

    def _create_services(self) -> None:
        self.ids["kafka-service"] = self._service(
            "kafka-service",
            SERVICES["kafka"],
            {
                "bootstrap.servers": "#{kafka.bootstrap.servers}",
            },
        )
        self.ids["aws-service"] = self._service(
            "aws-service",
            SERVICES["aws"],
            {
                "Access Key ID": "#{minio.access.key}",
                "Secret Access Key": "#{minio.secret.key}",
                "Use Default Credentials": "false",
            },
        )
        self.ids["postgres-service"] = self._service(
            "postgres-service",
            SERVICES["dbcp"],
            {
                "Database Connection URL": "#{postgres.jdbc.url}",
                "Database Driver Class Name": "org.postgresql.Driver",
                "Database User": "#{postgres.user}",
                "Password": "#{postgres.password}",
                "Max Total Connections": "8",
                "Max Wait Time": "10 secs",
                "Validation query": "SELECT 1",
            },
        )
        for branch in BRANCHES:
            name = branch["name"]
            if name == "events":
                # The events branch uses PutSQL (see EVENTS_SQL): no record
                # reader is needed for a parameterized insert.
                continue
            self.ids[f"reader-{name}"] = self._service(
                f"reader-{name}",
                SERVICES["json_reader"],
                {
                    "Schema Access Strategy": "schema-text-property",
                    "Schema Text": json.dumps(STAGING[name]["schema"]),
                },
            )

    def _service(self, name: str, type_name: str, properties: dict[str, str]) -> str:
        created = self.client.create_controller_service(
            self.group_id, type_name, self.service_types[type_name]["bundle"], name, properties
        )
        self.service_names.add(name)
        return created["id"]

    # --------------------------------------------------------------- processors
    def _processor(
        self,
        name: str,
        kind: str,
        x: float,
        y: float,
        properties: dict[str, str] | None = None,
        *,
        auto_terminated: list[str] | None = None,
        scheduling_period: str | None = None,
    ) -> str:
        type_name = TYPES[kind]
        created = self.client.create_processor(
            self.group_id,
            type_name,
            self.processor_types[type_name]["bundle"],
            name,
            x,
            y,
            properties=properties or {},
            auto_terminated=auto_terminated,
            scheduling_period=scheduling_period,
        )
        processor_id = created["id"]
        self.ids[name] = processor_id
        return processor_id

    def _connect(self, source: str, relationship: str, destination: str) -> None:
        self.client.create_connection(
            self.group_id, self.ids[source], self.ids[destination], [relationship]
        )

    def _connect_many(self, sources: list[tuple[str, str]], destination: str) -> None:
        for source, relationship in sources:
            self._connect(source, relationship, destination)

    # ------------------------------------------------------------------ producer
    def _create_weather_producer(self) -> None:
        self._processor(
            "weather-schedule",
            "generate",
            0,
            0,
            {"File Size": "0 B", "Data Format": "Text", "Custom Text": "poll"},
            auto_terminated=[],
            scheduling_period="15 min",
        )
        self._processor(
            "weather-http",
            "invoke_http",
            0,
            160,
            {
                "HTTP Method": "GET",
                "HTTP URL": "#{weather.api.url}",
                "Request Body Enabled": "false",
                "Request User-Agent": "lome-smart-traffic/1.0 (+education project)",
                "Response Generation Required": "true",
            },
            auto_terminated=["Original"],
        )
        self._processor(
            "weather-paths",
            "evaluate",
            0,
            320,
            {
                "Destination": "flowfile-attribute",
                "openmeteo_time": "$.current.time",
                "latitude": "$.latitude",
                "longitude": "$.longitude",
                "temperature_c": "$.current.temperature_2m",
                "relative_humidity_pct": "$.current.relative_humidity_2m",
                "precipitation_mm": "$.current.precipitation",
                "wind_speed_kmh": "$.current.wind_speed_10m",
            },
            auto_terminated=[],
        )
        self._processor(
            "weather-meta",
            "update",
            0,
            480,
            {
                "observed_at": "${openmeteo_time:append(':00Z')}",
                "event_id": "${UUID()}",
                "location_id": "#{weather.location.id}",
                "data_origin": "real",
                "mime.type": "application/json",
            },
        )
        self._processor(
            "weather-build",
            "replace",
            0,
            640,
            {
                "Replacement Strategy": "Regex Replace",
                "Search Value": "(?s)(^.*$)",
                "Replacement Value": (
                    '{"event_id":"${event_id}","observed_at":"${observed_at}",'
                    '"location_id":"${location_id}","latitude":${latitude},'
                    '"longitude":${longitude},"temperature_c":${temperature_c},'
                    '"relative_humidity_pct":${relative_humidity_pct},'
                    '"precipitation_mm":${precipitation_mm},'
                    '"wind_speed_kmh":${wind_speed_kmh},"data_origin":"${data_origin}"}'
                ),
                "Evaluation Mode": "Entire text",
                "Character Set": "UTF-8",
            },
            auto_terminated=["failure"],
        )
        self._processor(
            "weather-publish",
            "publish",
            0,
            800,
            {
                "Kafka Connection Service": self.ids["kafka-service"],
                "Topic Name": "#{topic.weather}",
                "Kafka Key": "${event_id}",
                "Transactions Enabled": "false",
                "acks": "all",
                "Failure Strategy": "Route to Failure",
            },
            auto_terminated=["success"],
        )

        self._connect("weather-schedule", "success", "weather-http")
        self._connect("weather-http", "Response", "weather-paths")
        self._connect("weather-paths", "matched", "weather-meta")
        self._connect("weather-meta", "success", "weather-build")
        self._connect("weather-build", "success", "weather-publish")

    # ------------------------------------------------------------------ branches
    def _create_branch(self, branch: dict[str, str], index: int) -> None:
        name = branch["name"]
        y = 1000 + index * 520
        schema_text = (SCHEMA_DIR / branch["schema"]).read_text(encoding="utf-8")
        time_field = branch["time_field"]

        self._processor(
            f"consume-{name}",
            "consume",
            0,
            y,
            {
                "Kafka Connection Service": self.ids["kafka-service"],
                "Group ID": f"{GROUP_NAME}-{name}",
                "Topic Format": "names",
                "Topics": f"#{{{branch['topic']}}}",
                "auto.offset.reset": "earliest",
                "Commit Offsets": "true",
                "Processing Strategy": "FLOW_FILE",
                "Output Strategy": "USE_VALUE",
            },
            auto_terminated=[],
        )
        self._processor(
            f"validate-{name}",
            "validate",
            0,
            y + 160,
            {
                "Schema Access Strategy": "SCHEMA_CONTENT_PROPERTY",
                "JSON Schema": schema_text,
                "JSON Schema Version": "DRAFT_2020_12",
            },
            auto_terminated=[],
        )
        extract_properties = {
            "Destination": "flowfile-attribute",
            "event_id": "$.event_id",
            time_field: f"$.{time_field}",
        }
        if name == "events":
            # Attributes consumed by the parameterized staging insert. JSON
            # return mode is required for `affected_troncon_ids`: in the
            # default scalar mode a JSON array makes EvaluateJsonPath fail.
            extract_properties.update(
                {
                    "Return Type": "json",
                    "event_type": "$.event_type",
                    "ends_at": "$.ends_at",
                    "affected_troncon_ids": "$.affected_troncon_ids",
                    "severity": "$.severity",
                    "description": "$.description",
                    "data_origin": "$.data_origin",
                }
            )
        self._processor(
            f"extract-{name}",
            "evaluate",
            0,
            y + 320,
            extract_properties,
            auto_terminated=["failure", "unmatched"],
        )
        # Validated messages fan out to the raw lake and to the warehouse
        # staging tables. The staging primary key (event_id) plus UPSERT gives
        # exact, restart-safe deduplication: replaying a seed updates the same
        # rows instead of appending duplicates.
        if name == "events":
            self._processor(
                "stage-events-params",
                "update",
                240,
                y + 320,
                {
                    "sql.args.1.type": "12",
                    "sql.args.1.value": "${event_id}",
                    "sql.args.2.type": "12",
                    "sql.args.2.value": "${event_type}",
                    "sql.args.3.type": "12",
                    "sql.args.3.value": "${started_at}",
                    "sql.args.4.type": "12",
                    "sql.args.4.value": "${ends_at}",
                    "sql.args.5.type": "12",
                    "sql.args.5.value": (
                        "${affected_troncon_ids:replace('[','{'):replace(']','}')}"
                    ),
                    "sql.args.6.type": "4",
                    "sql.args.6.value": "${severity}",
                    "sql.args.7.type": "12",
                    "sql.args.7.value": "${description}",
                    "sql.args.8.type": "12",
                    "sql.args.8.value": "${data_origin}",
                },
            )
            self._processor(
                "stage-events",
                "put_sql",
                240,
                y + 160,
                {
                    "JDBC Connection Pool": self.ids["postgres-service"],
                    "SQL Statement": EVENTS_SQL,
                    "Support Fragmented Transactions": "false",
                    "Batch Size": "100",
                    "Obtain Generated Keys": "false",
                },
                auto_terminated=["success"],
            )
        else:
            self._processor(
                f"stage-{name}",
                "put_db",
                240,
                y + 160,
                {
                    "Record Reader": self.ids[f"reader-{name}"],
                    "Database Type": "PostgreSQL",
                    "Statement Type": "UPSERT",
                    "Database Connection Pooling Service": self.ids["postgres-service"],
                    "Schema Name": "staging",
                    "Table Name": STAGING[name]["table"],
                    "Update Keys": "event_id",
                    "Translate Field Names": "true",
                    "Unmatched Field Behavior": "Ignore Unmatched Fields",
                    "Unmatched Column Behavior": "Ignore Unmatched Columns",
                    "Maximum Batch Size": "500",
                    "Rollback On Failure": "false",
                },
                auto_terminated=["success"],
            )
        self._processor(
            f"raw-meta-{name}",
            "update",
            0,
            y + 480,
            {
                "date": f"${{{time_field}:substring(0,10)}}",
                "hour": f"${{{time_field}:substring(11,13)}}",
                "filename": branch.get("filename", "${event_id}.json"),
            },
        )
        self._processor(
            f"raw-put-{name}",
            "put_s3",
            0,
            y + 640,
            self._put_properties("#{minio.raw.bucket}"),
            auto_terminated=["success"],
        )

        self._processor(
            f"quarantine-extract-{name}",
            "extract",
            520,
            y + 160,
            {
                "raw_payload": "(?s)(.*)",
                "Enable DOTALL Mode": "true",
                "Maximum Capture Group Length": "200000",
                "Include Capture Group 0": "false",
            },
            auto_terminated=[],
        )
        self._processor(
            f"quarantine-meta-{name}",
            "update",
            520,
            y + 320,
            {
                "rejected_at": UTC_NOW,
                "source_topic": "${kafka.topic}",
                "error_code": (
                    "${json.validation.errors:isEmpty():ifElse('invalid_json','schema_validation')}"
                ),
                "error_message": (
                    "${json.validation.errors:replaceNull('JSON could not be parsed'):"
                    "replaceAll('(?s)^(.{0,1900}).*$', '$1')}"
                ),
                "data_origin": branch["data_origin"],
                "date": "${now():format('yyyy-MM-dd', 'UTC')}",
                "hour": "${now():format('HH', 'UTC')}",
                "filename": "${uuid}.json",
            },
        )
        self._processor(
            f"quarantine-build-{name}",
            "attributes_json",
            520,
            y + 480,
            {
                "Attributes List": (
                    "rejected_at,source_topic,error_code,error_message,raw_payload,data_origin"
                ),
                "Destination": "flowfile-content",
                "Include Core Attributes": "false",
                "Null Value": "false",
                "Pretty Print": "false",
            },
            auto_terminated=["failure"],
        )
        self._processor(
            f"quarantine-publish-{name}",
            "publish",
            380,
            y + 640,
            {
                "Kafka Connection Service": self.ids["kafka-service"],
                "Topic Name": "#{topic.dlq}",
                "Kafka Key": "${source_topic}",
                "Transactions Enabled": "false",
                "acks": "all",
                "Failure Strategy": "Route to Failure",
            },
            auto_terminated=["success"],
        )
        self._processor(
            f"quarantine-put-{name}",
            "put_s3",
            660,
            y + 640,
            self._put_properties("#{minio.quarantine.bucket}"),
            auto_terminated=["success"],
        )

        self._connect(f"consume-{name}", "success", f"validate-{name}")
        if name == "events":
            # Parameter attributes come from extract-events (event_id, severity,
            # ...). Feeding PutSQL straight from validate-events would leave them
            # unset: the record reader parses content, but PutSQL reads attributes.
            self._connect(f"extract-{name}", "matched", "stage-events-params")
            self._connect("stage-events-params", "success", "stage-events")
            self._connect("stage-events", "retry", "stage-events")
        else:
            self._connect(f"validate-{name}", "valid", f"stage-{name}")
            self._connect(f"stage-{name}", "retry", f"stage-{name}")
        self._connect(f"validate-{name}", "valid", f"extract-{name}")
        self._connect(f"extract-{name}", "matched", f"raw-meta-{name}")
        self._connect(f"raw-meta-{name}", "success", f"raw-put-{name}")
        self._connect(f"validate-{name}", "invalid", f"quarantine-extract-{name}")
        self._connect(f"validate-{name}", "failure", f"quarantine-extract-{name}")
        self._connect(f"quarantine-extract-{name}", "matched", f"quarantine-meta-{name}")
        self._connect(f"quarantine-meta-{name}", "success", f"quarantine-build-{name}")
        self._connect(f"quarantine-build-{name}", "success", f"quarantine-publish-{name}")
        self._connect(f"quarantine-build-{name}", "success", f"quarantine-put-{name}")

    # --------------------------------------------------------------- warehouse
    def _create_dwh_loader(self) -> None:
        """Trigger the idempotent staging → dwh load once per minute.

        The star-schema load needs windowing and multi-row upserts, which a
        record-by-record PutDatabaseRecord cannot express. One set-based SQL
        function does the aggregation and the ON CONFLICT upserts (ADR 0009);
        NiFi only schedules it and logs failures.
        """
        self._processor(
            "dwh-load",
            "execute_sql",
            900,
            4200,
            {
                "Database Connection Pooling Service": self.ids["postgres-service"],
                "SQL Query": ("SELECT pipeline, rows_loaded FROM dwh.load_all(interval '6 hours')"),
                "Max Wait Time": "5 minutes",
            },
            auto_terminated=["success"],
            scheduling_period=DWH_LOAD_SCHEDULE,
        )

    def _put_properties(self, bucket: str) -> dict[str, str]:
        return {
            "Bucket": bucket,
            "Object Key": ("topic=${kafka.topic}/date=${date}/hour=${hour}/${filename}"),
            "Region": "#{minio.region}",
            "Endpoint Override URL": "#{minio.endpoint}",
            "AWS Credentials Provider Service": self.ids["aws-service"],
            "Use Path Style Access": "true",
            "Resource Transfer Source": "FLOWFILE_CONTENT",
            "Communications Timeout": "30 secs",
            "Use Chunked Encoding": "false",
        }

    # ------------------------------------------------------------------ logging
    def _create_log_sink(self) -> None:
        self._processor(
            "log-errors",
            "log",
            1100,
            0,
            {
                "Log Level": "error",
                "Log Payload": "false",
                "Log Prefix": "lome-smart-traffic",
            },
            auto_terminated=["success"],
        )

    def _wire_log_failures(self) -> None:
        failures: list[tuple[str, str]] = [
            ("weather-http", "Failure"),
            ("weather-http", "No Retry"),
            ("weather-http", "Retry"),
            ("weather-paths", "failure"),
            ("weather-paths", "unmatched"),
            ("weather-publish", "failure"),
        ]
        for branch in BRANCHES:
            name = branch["name"]
            failures.extend(
                [
                    (f"raw-put-{name}", "failure"),
                    (f"stage-{name}", "failure"),
                    (f"quarantine-publish-{name}", "failure"),
                    (f"quarantine-put-{name}", "failure"),
                    (f"quarantine-extract-{name}", "unmatched"),
                ]
            )
        failures.append(("dwh-load", "failure"))
        self._connect_many(failures, "log-errors")

    # ------------------------------------------------------------------ runtime
    def _enable_services(self) -> None:
        readers = [f"reader-{branch['name']}" for branch in BRANCHES if branch["name"] != "events"]
        for name in ("kafka-service", "aws-service", "postgres-service", *readers):
            service_id = self.ids[name]
            self.client.set_controller_service_state(service_id, "ENABLED")
            self.client.wait_for_controller_service_state(service_id, "ENABLED")
            entity = self.client.get(f"/nifi-api/controller-services/{service_id}")
            component = entity["component"]
            if component.get("validationStatus") != "VALID":
                raise RuntimeError(
                    f"controller service {name} is invalid: {component.get('validationErrors')}"
                )

    def _check_processors(self) -> None:
        invalid = []
        for name, processor_id in self.ids.items():
            if name in self.service_names:
                continue
            entity = self.client.get(f"/nifi-api/processors/{processor_id}")
            component = entity["component"]
            if component.get("validationStatus") == "INVALID":
                invalid.append((name, component.get("validationErrors")))
        if invalid:
            details = "; ".join(f"{name}: {errors}" for name, errors in invalid)
            raise RuntimeError(f"invalid processors: {details}")


def build_parameters() -> tuple[dict[str, str], set[str]]:
    latitude = os.environ.get("WEATHER_LATITUDE", "6.1319")
    longitude = os.environ.get("WEATHER_LONGITUDE", "1.2228")
    api_url = os.environ.get("WEATHER_API_URL") or (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={latitude}&longitude={longitude}"
        "&current=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"
        "&timezone=UTC"
    )
    database = os.environ.get("POSTGRES_DB", "traffic")
    # `stringtype=unspecified` lets PostgreSQL infer uuid/timestamptz/numeric
    # parameter types from the target columns instead of rejecting JDBC strings.
    jdbc_url = os.environ.get(
        "NIFI_POSTGRES_JDBC_URL",
        f"jdbc:postgresql://postgres:5432/{database}?stringtype=unspecified",
    )
    parameters = {
        "kafka.bootstrap.servers": os.environ.get("NIFI_KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        "topic.flow": "traffic.sensor.flow",
        "topic.speed": "traffic.sensor.speed",
        "topic.events": "traffic.events",
        "topic.weather": "traffic.weather",
        "topic.dlq": "traffic.dlq",
        "minio.endpoint": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        "minio.region": os.environ.get("MINIO_REGION", "us-east-1"),
        "minio.raw.bucket": os.environ.get("MINIO_RAW_BUCKET", "traffic-raw"),
        "minio.quarantine.bucket": os.environ.get("MINIO_QUARANTINE_BUCKET", "traffic-quarantine"),
        "minio.access.key": os.environ.get("MINIO_ROOT_USER", "localminio"),
        "minio.secret.key": os.environ.get("MINIO_ROOT_PASSWORD", "local-minio-password-change-me"),
        "weather.api.url": api_url,
        "weather.location.id": "lome-centre",
        "postgres.jdbc.url": jdbc_url,
        "postgres.user": os.environ.get("POSTGRES_USER", "traffic"),
        "postgres.password": os.environ.get(
            "POSTGRES_PASSWORD", "local-postgres-password-change-me"
        ),
    }
    return parameters, {"minio.access.key", "minio.secret.key", "postgres.password"}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--timeout",
        type=float,
        default=600.0,
        help="seconds to wait for the NiFi API (default: 600)",
    )
    parser.add_argument(
        "--no-start",
        action="store_true",
        help="build the flow but leave the process group stopped",
    )
    parser.add_argument(
        "--no-poll",
        action="store_true",
        help="do not trigger an initial weather poll",
    )
    args = parser.parse_args(argv)

    load_env_file(ROOT / ".env")
    client = NiFiClient()
    print(f"waiting for NiFi at {client.base_url}")
    client.wait_until_ready(timeout=args.timeout)

    parameters, sensitive = build_parameters()
    builder = FlowBuilder(client, parameters, sensitive)
    builder.build()
    if args.no_start:
        client.stop_process_group(builder.group_id)
    elif not args.no_poll:
        client.run_processor_once(builder.ids["weather-schedule"])
        print("triggered an initial Open-Meteo poll")
    return 0


if __name__ == "__main__":
    sys.exit(main())
