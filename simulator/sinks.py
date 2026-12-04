"""Sinks: Kafka (default), NDJSON files or stdout for local inspection."""

from __future__ import annotations

import json
import logging
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol, TextIO

from simulator.config import DEFAULT_OUTPUT_DIR, SimulatorConfig
from simulator.messages import Emission


class SinkError(RuntimeError):
    """Raised when a sink cannot write messages reliably."""


class Sink(Protocol):
    def send(self, emission: Emission) -> None: ...

    def close(self) -> None: ...


@dataclass
class StdoutSink:
    """Print ``topic<TAB>payload`` lines; useful to demo without Kafka."""

    stream: TextIO | None = None
    sent: int = 0

    def send(self, emission: Emission) -> None:
        stream = self.stream or sys.stdout
        stream.write(f"{emission.topic}\t{emission.payload}\n")
        stream.flush()
        self.sent += 1

    def close(self) -> None:
        return None


@dataclass
class FileSink:
    """Write one NDJSON file per topic for offline inspection or replay."""

    directory: Path = DEFAULT_OUTPUT_DIR
    sent: int = 0
    _handles: dict[str, TextIO] = field(default_factory=dict)

    def send(self, emission: Emission) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        handle = self._handles.get(emission.topic)
        if handle is None:
            handle = (self.directory / f"{emission.topic}.ndjson").open(
                "a", encoding="utf-8", newline="\n"
            )
            self._handles[emission.topic] = handle
        handle.write(emission.payload + "\n")
        self.sent += 1

    def close(self) -> None:
        for handle in self._handles.values():
            handle.close()
        self._handles.clear()


@dataclass
class KafkaSink:
    """Reliable Kafka producer: acks=all, idempotence, retries and flush."""

    bootstrap_servers: str
    client_id: str
    logger: logging.Logger | None = None
    sent: int = 0
    _errors: list[str] = field(default_factory=list)
    _producer: Any = None

    def __post_init__(self) -> None:
        try:
            from confluent_kafka import Producer
        except ImportError as exc:  # pragma: no cover - dependency is pinned
            raise SinkError("confluent-kafka is required for --sink kafka") from exc
        self._producer = Producer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "client.id": self.client_id,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "linger.ms": 20,
                "message.timeout.ms": 15000,
                "compression.type": "gzip",
            }
        )
        self._logger = self.logger or logging.getLogger("simulator.sink")

    def _on_delivery(self, error: Any, message: Any) -> None:
        if error is not None:
            self._errors.append(str(error))
            self._logger.error(
                "Kafka delivery failed",
                extra={"fields": {"error": str(error), "topic": message.topic()}},
            )

    def send(self, emission: Emission) -> None:
        try:
            self._produce(emission)
        except BufferError:
            self._producer.poll(1.0)
            self._produce(emission)
        self._producer.poll(0)
        self.sent += 1

    def _produce(self, emission: Emission) -> None:
        self._producer.produce(
            emission.topic,
            key=emission.key.encode("utf-8"),
            value=emission.payload.encode("utf-8"),
            on_delivery=self._on_delivery,
        )

    def close(self) -> None:
        remaining = self._producer.flush(15.0)
        if remaining:
            raise SinkError(f"{remaining} Kafka message(s) were not delivered before flush")
        if self._errors:
            raise SinkError(
                f"{len(self._errors)} Kafka delivery error(s); first: {self._errors[0]}"
            )


def build_sink(config: SimulatorConfig, logger: logging.Logger | None = None) -> Sink:
    if config.sink == "stdout":
        return StdoutSink()
    if config.sink == "file":
        return FileSink(config.output_path or DEFAULT_OUTPUT_DIR)
    return KafkaSink(config.bootstrap_servers, config.client_id, logger)


def summary_line(stats: dict[str, Any]) -> str:
    return json.dumps({"status": "ok", **stats}, ensure_ascii=False, separators=(",", ":"))
