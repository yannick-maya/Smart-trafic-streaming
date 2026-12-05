"""Backfill real Open-Meteo weather for a past period.

The archive endpoint is used for ``replay`` scenarios. Responses are cached on
disk (ignored by Git) so a test or a replay never depends on the network twice.
Messages follow ``simulator/schemas/traffic.weather.schema.json`` exactly and
carry ``data_origin=real``.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Iterator
from datetime import date
from pathlib import Path
from typing import Any

from local_env import load_env_file

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CACHE_DIR = ROOT / "data" / "cache" / "weather"
DEFAULT_API_URL = "https://archive-api.open-meteo.com/v1/archive"
HOURLY_FIELDS = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
)
USER_AGENT = "lome-smart-traffic/1.0 (+education project)"


def log(event: str, **fields: Any) -> None:
    print(json.dumps({"event": event, **fields}, separators=(",", ":")), file=sys.stderr)


def parse_day(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"expected YYYY-MM-DD, got {value!r}") from exc


def cache_path(cache_dir: Path, start: date, end: date, latitude: float, longitude: float) -> Path:
    name = f"open-meteo-archive_{start}_{end}_{latitude:.4f}_{longitude:.4f}.json"
    return cache_dir / name


def build_url(api_url: str, start: date, end: date, latitude: float, longitude: float) -> str:
    query = urllib.parse.urlencode(
        {
            "latitude": latitude,
            "longitude": longitude,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "hourly": ",".join(HOURLY_FIELDS),
            "timezone": "UTC",
        }
    )
    return f"{api_url}?{query}"


def fetch(url: str, *, attempts: int = 3, timeout: float = 30.0) -> dict[str, Any]:
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_error = exc
            if attempt < attempts:
                delay = 2**attempt
                log("retry", attempt=attempt, delay_seconds=delay, error=str(exc))
                time.sleep(delay)
    raise RuntimeError(f"Open-Meteo archive request failed: {last_error}") from last_error


def load_archive(
    api_url: str,
    cache_dir: Path,
    start: date,
    end: date,
    latitude: float,
    longitude: float,
    *,
    force_refresh: bool = False,
) -> dict[str, Any]:
    path = cache_path(cache_dir, start, end, latitude, longitude)
    if path.is_file() and not force_refresh:
        log("cache_hit", path=str(path))
        return json.loads(path.read_text(encoding="utf-8"))

    url = build_url(api_url, start, end, latitude, longitude)
    log("fetch", url=url)
    document = fetch(url)
    cache_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(document, ensure_ascii=False, sort_keys=True) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    log("cache_write", path=str(path))
    return document


def weather_messages(document: dict[str, Any], location_id: str) -> Iterator[dict[str, Any]]:
    hourly = document.get("hourly")
    if not isinstance(hourly, dict) or "time" not in hourly:
        raise ValueError("Open-Meteo archive response has no hourly block")
    times = hourly["time"]
    latitude = float(document["latitude"])
    longitude = float(document["longitude"])
    for index, raw_time in enumerate(times):
        values = {field: hourly.get(field, [None] * len(times))[index] for field in HOURLY_FIELDS}
        if any(value is None for value in values.values()):
            log("skip_incomplete_hour", time=raw_time)
            continue
        observed_at = f"{raw_time}:00Z"
        yield {
            "event_id": str(
                uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"lome-smart-traffic/weather/{location_id}/{observed_at}",
                )
            ),
            "observed_at": observed_at,
            "location_id": location_id,
            "latitude": latitude,
            "longitude": longitude,
            "temperature_c": float(values["temperature_2m"]),
            "relative_humidity_pct": round(float(values["relative_humidity_2m"])),
            "precipitation_mm": float(values["precipitation"]),
            "wind_speed_kmh": float(values["wind_speed_10m"]),
            "data_origin": "real",
        }


def write_file(messages: list[dict[str, Any]], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for message in messages:
            handle.write(json.dumps(message, ensure_ascii=False) + "\n")


def publish_kafka(messages: list[dict[str, Any]], bootstrap_servers: str, topic: str) -> None:
    try:
        from confluent_kafka import Producer
    except ImportError as exc:  # pragma: no cover - dependency is pinned
        raise SystemExit("confluent-kafka is required for --output kafka") from exc

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "lome-weather-backfill",
            "acks": "all",
            "enable.idempotence": True,
            "retries": 5,
            "message.timeout.ms": 15000,
        }
    )
    errors: list[str] = []

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            errors.append(str(error))

    for message in messages:
        producer.produce(
            topic,
            key=message["location_id"].encode("utf-8"),
            value=json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.poll(0)
    remaining = producer.flush(15.0)
    if remaining or errors:
        raise SystemExit(
            f"Kafka delivery incomplete: remaining={remaining}, first_error={errors[:1]}"
        )


def main(argv: list[str] | None = None) -> int:
    load_env_file(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=parse_day, required=True, help="first day (YYYY-MM-DD)")
    parser.add_argument("--end", type=parse_day, help="last day, defaults to --start")
    parser.add_argument("--location-id", default="lome-centre")
    parser.add_argument(
        "--latitude", type=float, default=float(os.environ.get("WEATHER_LATITUDE", "6.1319"))
    )
    parser.add_argument(
        "--longitude", type=float, default=float(os.environ.get("WEATHER_LONGITUDE", "1.2228"))
    )
    parser.add_argument("--api-url", default=DEFAULT_API_URL)
    parser.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR)
    parser.add_argument("--force-refresh", action="store_true")
    parser.add_argument("--output", choices=("file", "kafka", "stdout"), default="file")
    parser.add_argument(
        "--output-path",
        type=Path,
        help=(
            "NDJSON path for --output file "
            "(default: data/cache/weather/traffic.weather.<start>_<end>.ndjson)"
        ),
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_HOST_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--topic", default="traffic.weather")
    args = parser.parse_args(argv)

    end = args.end or args.start
    if end < args.start:
        raise SystemExit("--end must be on or after --start")

    document = load_archive(
        args.api_url,
        args.cache_dir,
        args.start,
        end,
        args.latitude,
        args.longitude,
        force_refresh=args.force_refresh,
    )
    messages = list(weather_messages(document, args.location_id))
    if not messages:
        raise SystemExit("Open-Meteo returned no complete hourly observation")
    log(
        "built",
        hours=len(messages),
        first=messages[0]["observed_at"],
        last=messages[-1]["observed_at"],
    )

    if args.output == "stdout":
        for message in messages:
            print(json.dumps(message, ensure_ascii=False, separators=(",", ":")))
    elif args.output == "kafka":
        publish_kafka(messages, args.bootstrap_servers, args.topic)
        log("published", topic=args.topic, messages=len(messages))
    else:
        path = args.output_path or (args.cache_dir / f"traffic.weather.{args.start}_{end}.ndjson")
        write_file(messages, path)
        log("written", path=str(path), messages=len(messages))
    return 0


if __name__ == "__main__":
    sys.exit(main())
