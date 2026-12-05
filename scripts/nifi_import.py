"""Build the Apache NiFi ingestion flow for the Lomé smart traffic platform.

The flow is generated from code so that it is reproducible and reviewable: the
JSON snapshot under ``nifi/flows/`` is produced by ``nifi_export.py`` and is
never edited by hand. Running this script is idempotent: the managed process
group and parameter context are rebuilt from scratch, which also makes a fresh
platform converge to the same state.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from local_env import load_env_file
from nifi_client import NiFiClient

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = ROOT / "simulator" / "schemas"
GROUP_NAME = "lome-smart-traffic"
PARAMETER_CONTEXT_NAME = "lome-smart-traffic"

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
}
SERVICES = {
    "kafka": "org.apache.nifi.kafka.service.Kafka3ConnectionService",
    "aws": (
        "org.apache.nifi.processors.aws.credentials.provider.service."
        "AWSCredentialsProviderControllerService"
    ),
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

UTC_NOW = "${now():format('yyyy-MM-dd HH:mm:ss', 'UTC'):replace(' ','T'):append('Z')}"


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

    def _service(self, name: str, type_name: str, properties: dict[str, str]) -> str:
        created = self.client.create_controller_service(
            self.group_id, type_name, self.service_types[type_name]["bundle"], name, properties
        )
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
        self._processor(
            f"extract-{name}",
            "evaluate",
            0,
            y + 320,
            {
                "Destination": "flowfile-attribute",
                "event_id": "$.event_id",
                time_field: f"$.{time_field}",
            },
            auto_terminated=["failure", "unmatched"],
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
        self._connect(f"validate-{name}", "valid", f"extract-{name}")
        self._connect(f"extract-{name}", "matched", f"raw-meta-{name}")
        self._connect(f"raw-meta-{name}", "success", f"raw-put-{name}")
        self._connect(f"validate-{name}", "invalid", f"quarantine-extract-{name}")
        self._connect(f"validate-{name}", "failure", f"quarantine-extract-{name}")
        self._connect(f"quarantine-extract-{name}", "matched", f"quarantine-meta-{name}")
        self._connect(f"quarantine-meta-{name}", "success", f"quarantine-build-{name}")
        self._connect(f"quarantine-build-{name}", "success", f"quarantine-publish-{name}")
        self._connect(f"quarantine-build-{name}", "success", f"quarantine-put-{name}")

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
                    (f"quarantine-publish-{name}", "failure"),
                    (f"quarantine-put-{name}", "failure"),
                    (f"quarantine-extract-{name}", "unmatched"),
                ]
            )
        self._connect_many(failures, "log-errors")

    # ------------------------------------------------------------------ runtime
    def _enable_services(self) -> None:
        for name in ("kafka-service", "aws-service"):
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
            if name in {"kafka-service", "aws-service"}:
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
    }
    return parameters, {"minio.access.key", "minio.secret.key"}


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
