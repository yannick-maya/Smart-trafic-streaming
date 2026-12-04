"""Command line entry point for ``python -m simulator``."""

from __future__ import annotations

import json
import logging
import sys
from collections.abc import Sequence

from simulator.config import ConfigError, resolve_config
from simulator.events import EventSchedule
from simulator.logging import configure_logging, log_event
from simulator.pipeline import SimulationEngine, resolve_start
from simulator.references import ReferenceError, ReferenceNetwork
from simulator.schemas import ContractError
from simulator.sinks import SinkError, build_sink, summary_line
from simulator.weather import WeatherError, build_weather_provider


def main(argv: Sequence[str] | None = None) -> int:
    try:
        config, verbosity = resolve_config(argv)
    except ConfigError as exc:
        print(json.dumps({"status": "error", "message": str(exc)}), file=sys.stderr)
        return 2

    level = "DEBUG" if verbosity == 1 else "ERROR" if verbosity == 0 else config.log_level
    logger = configure_logging(level)

    try:
        network = ReferenceNetwork.load(config.references_dir)
        weather = build_weather_provider(config, logger)
        start = resolve_start(config)
        schedule = EventSchedule.generate(
            network,
            start,
            start + config.duration,
            config.events_per_hour,
            config.seed,
        )
        engine = SimulationEngine(config, network, weather, schedule, logger)
        sink = build_sink(config, logger)
        stats = engine.run(sink)
    except KeyboardInterrupt:
        log_event(logger, logging.WARNING, "simulation stopped by user")
        return 130
    except (ConfigError, ReferenceError, WeatherError, ContractError, SinkError, OSError) as exc:
        log_event(logger, logging.ERROR, "simulation failed", error=str(exc))
        print(json.dumps({"status": "error", "message": str(exc)}), file=sys.stderr)
        return 1

    print(
        summary_line(
            {
                **stats.as_dict(),
                "mode": config.mode,
                "seed": config.seed,
                "sink": config.sink,
                "source": "simulated",
            }
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
