"""End-to-end smoke test for the phase 6 pipeline.

The test clears the fixed replay window (traffic and events only), replays a
deterministic simulator window (fixed seed, committed weather fixture, no
external API), lets the running NiFi flow validate and land the messages in MinIO
and the PostgreSQL staging tables, waits for the scheduled ``dwh.load_all`` timer
to aggregate the five-minute facts, and then replays the exact same window to
prove that staging/dwh stay duplicate-free. The replay window sits outside the
phase 5 demo week so it never shadows the demo dataset; a passing run deletes it
again unless ``--keep`` is given.

It requires the Compose platform (Kafka, NiFi, MinIO, PostGIS) started with
``make up``, the flow imported with ``make nifi-import`` and migrations applied
with ``make migrate``. Run it with ``make smoke`` or::

    python scripts/smoke_test.py --keep

The simulator runs on the host to avoid rebuilding its image on every run; it
uses the same code and the same Kafka producer as the containerised profile.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

import db

ROOT = Path(__file__).resolve().parents[1]
# Outside the phase 5 demo week (which ends on 2026-11-18) so the smoke run never
# deletes or shadows the demo dataset that the warehouse view tests rely on.
START = "2026-11-19T00:00:00Z"
WINDOW_END = "2026-11-19T01:00:00Z"
DATE = "2026-11-19"
SEED = 424242
SENSORS_PER_TOPIC = 480  # 12 windows x 40 sensors
EXPECTED_FACTS = 240  # 12 windows x 20 tronçons
EXPECTED_EVENTS = 2  # --events-per-hour 2 over the 1 h replay window
TOPICS = ("traffic.sensor.flow", "traffic.sensor.speed")


class SmokeError(RuntimeError):
    """Raised when an end-to-end expectation is not met."""


def compose(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    process = subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if check and process.returncode != 0:
        raise SmokeError(
            f"docker compose {' '.join(args)} failed:\n"
            f"{process.stderr.strip()}\n{process.stdout.strip()}"
        )
    return process


def wait_for(
    description: str,
    predicate,
    timeout: float,
    interval: float = 3.0,
):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise SmokeError(f"timed out after {timeout:.0f}s waiting for {description} (last: {last!r})")


def staging_count(table: str) -> int:
    return int(
        db.scalar(
            "SELECT count(*) FROM staging."
            f"{table} WHERE observed_at > '{START}' AND observed_at <= '{WINDOW_END}';"
        )
    )


def staging_watermark(table: str) -> str:
    return db.scalar(
        "SELECT coalesce(max(ingested_at)::text, '') FROM staging."
        f"{table} WHERE observed_at > '{START}' AND observed_at <= '{WINDOW_END}';"
    )


def facts_count() -> int:
    return int(
        db.scalar(
            "SELECT count(*) FROM dwh.fact_trafic_5min "
            f"WHERE time_id >= '{START}' AND time_id < '{WINDOW_END}';"
        )
    )


def duplicate_facts() -> int:
    return int(
        db.scalar(
            "SELECT count(*) - count(DISTINCT (troncon_id, time_id)) FROM dwh.fact_trafic_5min;"
        )
    )


def events_count() -> int:
    return int(
        db.scalar(
            "SELECT count(*) FROM staging.events "
            f"WHERE started_at > '{START}' AND started_at <= '{WINDOW_END}';"
        )
    )


def fact_events_count() -> int:
    return int(
        db.scalar(
            "SELECT count(*) FROM dwh.fact_evenement "
            f"WHERE started_at > '{START}' AND started_at <= '{WINDOW_END}';"
        )
    )


def bridge_count() -> int:
    return int(
        db.scalar(
            "SELECT count(*) FROM dwh.bridge_evenement_troncon b "
            "JOIN dwh.fact_evenement e USING (event_id) "
            f"WHERE e.started_at > '{START}' AND e.started_at <= '{WINDOW_END}';"
        )
    )


def minio_object_count(bucket: str, topic: str) -> int:
    db.load_env()
    user = os.environ.get("MINIO_ROOT_USER", "localminio")
    password = os.environ.get("MINIO_ROOT_PASSWORD", "local-minio-password-change-me")
    compose(
        "exec",
        "-T",
        "minio",
        "mc",
        "alias",
        "set",
        "local",
        "http://localhost:9000",
        user,
        password,
        "--api",
        "S3v4",
        check=False,
    )
    prefix = f"local/{bucket}/topic={topic}/date={DATE}/"
    process = compose("exec", "-T", "minio", "mc", "ls", "--recursive", prefix, check=False)
    if process.returncode != 0:
        return 0
    return len([line for line in process.stdout.splitlines() if line.strip()])


def run_simulator() -> None:
    command = [
        sys.executable,
        "-m",
        "simulator",
        "--mode",
        "replay",
        "--start-at",
        START,
        "--weather-source",
        "fixture",
        "--duration",
        "1h",
        "--speed",
        "1200",
        "--events-per-hour",
        "2",
        "--seed",
        str(SEED),
        "--sink",
        "kafka",
        "--bootstrap-servers",
        os.environ.get("KAFKA_HOST_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "--log-level",
        "WARNING",
    ]
    print("$ " + " ".join(command[:-2]))
    process = subprocess.run(
        command,
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if process.returncode != 0:
        raise SmokeError(f"simulator failed:\n{process.stderr.strip()}\n{process.stdout.strip()}")


def consumer_lag(group: str) -> int:
    process = compose(
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        "kafka:29092",
        "--describe",
        "--group",
        group,
        check=False,
    )
    if process.returncode != 0:
        return -1
    # Columns: GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
    total = 0
    for line in process.stdout.splitlines():
        parts = line.split()
        if len(parts) < 6 or parts[0] != group:
            continue
        try:
            total += int(parts[5])
        except ValueError:  # offline consumer: lag is '-'
            continue
    return total


def wait_for_drain(groups: list[str], timeout: float = 300.0) -> None:
    last: dict[str, int] = {}

    def drained() -> bool:
        nonlocal last
        last = {group: consumer_lag(group) for group in groups}
        if any(lag < 0 for lag in last.values()):
            # The group may not exist yet on a brand-new flow; keep polling.
            return False
        return all(lag == 0 for lag in last.values())

    try:
        wait_for("Kafka consumer lag to reach zero", drained, timeout)
    except SmokeError as exc:
        raise SmokeError(f"{exc}; lags={last}") from None


def reset_window() -> None:
    """Remove the deterministic replay window before ingesting.

    The smoke test must prove that the live path writes the window, even when a
    previous run already populated it. Only that fixed demo window is touched,
    so the regular demo dataset is left intact.
    """
    sql = "\n".join(
        [
            (
                "DELETE FROM staging.sensor_flow "
                f"WHERE observed_at > '{START}' AND observed_at <= '{WINDOW_END}';"
            ),
            (
                "DELETE FROM staging.sensor_speed "
                f"WHERE observed_at > '{START}' AND observed_at <= '{WINDOW_END}';"
            ),
            (
                "DELETE FROM staging.events "
                f"WHERE started_at > '{START}' AND started_at <= '{WINDOW_END}';"
            ),
            (
                "DELETE FROM dwh.fact_trafic_5min "
                f"WHERE time_id >= '{START}' AND time_id < '{WINDOW_END}';"
            ),
            (
                "DELETE FROM dwh.fact_evenement "
                f"WHERE started_at > '{START}' AND started_at <= '{WINDOW_END}';"
            ),
        ]
    )
    db.run_sql(sql, single_transaction=True)


def cleanup_window(settle: float = 3.0, attempts: int = 10) -> None:
    """Delete the replay window and prove that nothing lands afterwards.

    NiFi keeps writing a few FlowFiles after the Kafka lag reaches zero, and the
    scheduled loader may commit a batch it read just before the delete. Deleting
    in a loop (and re-checking after a short settle) makes the cleanup
    deterministic instead of leaving stray staging rows or five-minute facts
    behind, which would shift the warehouse's "current" window.
    """

    def leftover() -> int:
        return (
            staging_count("sensor_flow")
            + staging_count("sensor_speed")
            + events_count()
            + facts_count()
            + fact_events_count()
        )

    last = leftover()
    zero_streak = 0
    for _ in range(attempts):
        reset_window()
        time.sleep(settle)
        last = leftover()
        zero_streak = zero_streak + 1 if last == 0 else 0
        if zero_streak >= 2:
            return
    raise SmokeError(f"could not clean up the replay window (leftover rows: {last})")


def check_platform() -> None:
    try:
        db.wait_ready()
        has_loader = db.scalar("SELECT to_regprocedure('dwh.load_all(interval)') IS NOT NULL;")
    except RuntimeError as exc:  # pragma: no cover - operator guidance
        raise SmokeError("cannot query PostgreSQL; run `make up` first") from exc
    if has_loader != "t":
        raise SmokeError("dwh.load_all is missing; run `make migrate` first")
    process = compose("ps", "--status", "running", "--services", "nifi", "minio", "kafka")
    missing = {"nifi", "minio", "kafka"} - set(process.stdout.split())
    if missing:
        raise SmokeError(f"services not running: {', '.join(sorted(missing))}; run `make up`")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--timeout",
        type=float,
        default=600.0,
        help="global wait budget per step (default 600 s, for slow Docker disks)",
    )
    parser.add_argument(
        "--skip-replay",
        action="store_true",
        help="only run the first ingestion (skip the duplicate-free replay check)",
    )
    parser.add_argument(
        "--keep",
        action="store_true",
        help="keep the replay window data (default: delete it after a passing run)",
    )
    args = parser.parse_args(argv)

    print(f"phase 6 smoke test: window {START} .. {WINDOW_END}, seed {SEED}")
    check_platform()
    print("clearing the deterministic window to prove the live path ...")
    reset_window()
    run_simulator()

    wait_for(
        "staging rows for the replay window",
        lambda: (
            staging_count("sensor_flow") >= SENSORS_PER_TOPIC
            and staging_count("sensor_speed") >= SENSORS_PER_TOPIC
        ),
        args.timeout,
    )
    wait_for(
        "dwh facts from the scheduled NiFi load",
        lambda: facts_count() >= EXPECTED_FACTS,
        args.timeout,
    )
    wait_for(
        "staging events and the matching warehouse facts",
        lambda: events_count() >= EXPECTED_EVENTS and fact_events_count() >= EXPECTED_EVENTS,
        args.timeout,
    )

    groups = [f"lome-smart-traffic-{name}" for name in ("flow", "speed", "events")]
    wait_for_drain(groups)

    flow_count = staging_count("sensor_flow")
    speed_count = staging_count("sensor_speed")
    fact_count = facts_count()
    event_count = events_count()
    fact_event_count = fact_events_count()
    bridge_rows = bridge_count()
    flow_mark = staging_watermark("sensor_flow")
    speed_mark = staging_watermark("sensor_speed")
    raw_flow = minio_object_count("traffic-raw", "traffic.sensor.flow")
    raw_speed = minio_object_count("traffic-raw", "traffic.sensor.speed")

    print(
        f"first pass: staging flow={flow_count} speed={speed_count} events={event_count} "
        f"facts={fact_count} event_facts={fact_event_count} raw flow={raw_flow} speed={raw_speed}"
    )
    if flow_count != SENSORS_PER_TOPIC or speed_count != SENSORS_PER_TOPIC:
        raise SmokeError(
            f"expected {SENSORS_PER_TOPIC} staging rows per topic, "
            f"got flow={flow_count} speed={speed_count}"
        )
    if fact_count != EXPECTED_FACTS:
        raise SmokeError(f"expected {EXPECTED_FACTS} facts, got {fact_count}")
    if event_count != EXPECTED_EVENTS:
        raise SmokeError(f"expected {EXPECTED_EVENTS} staged events, got {event_count}")
    if fact_event_count != EXPECTED_EVENTS or bridge_rows < EXPECTED_EVENTS:
        raise SmokeError(
            f"expected {EXPECTED_EVENTS} event facts with impact rows, "
            f"got facts={fact_event_count} bridge={bridge_rows}"
        )
    if raw_flow < SENSORS_PER_TOPIC or raw_speed < SENSORS_PER_TOPIC:
        raise SmokeError(f"expected raw objects in MinIO, got flow={raw_flow} speed={raw_speed}")
    if duplicate_facts() != 0:
        raise SmokeError("duplicate (troncon_id, time_id) facts found")

    if args.skip_replay:
        print("PASS (replay check skipped)")
        if not args.keep:
            print("cleaning up the replay window (use --keep to inspect it) ...")
            cleanup_window()
        return 0

    print("replaying the same seed to verify idempotent staging and facts ...")
    run_simulator()
    wait_for_drain(groups)
    time.sleep(5)

    again_flow = staging_count("sensor_flow")
    again_speed = staging_count("sensor_speed")
    again_facts = facts_count()
    again_events = events_count()
    again_fact_events = fact_events_count()
    again_bridge = bridge_count()
    again_flow_mark = staging_watermark("sensor_flow")
    again_speed_mark = staging_watermark("sensor_speed")
    print(
        f"second pass: staging flow={again_flow} speed={again_speed} events={again_events} "
        f"facts={again_facts} event_facts={again_fact_events}"
    )
    if (again_flow, again_speed, again_facts, again_events, again_fact_events) != (
        flow_count,
        speed_count,
        fact_count,
        event_count,
        fact_event_count,
    ):
        raise SmokeError("replaying the same seed created new staging or fact rows")
    if again_bridge != bridge_rows:
        raise SmokeError("replaying the same seed duplicated event impact rows")
    if (again_flow_mark, again_speed_mark) != (flow_mark, speed_mark):
        raise SmokeError("exact duplicates advanced the staging ingestion watermark")
    if duplicate_facts() != 0:
        raise SmokeError("duplicate (troncon_id, time_id) facts found after replay")

    if args.keep:
        print(f"PASS: pipeline is idempotent; window kept at {START} .. {WINDOW_END}")
    else:
        print("PASS: simulator -> Kafka -> NiFi -> MinIO/staging -> dwh is idempotent")
        print("cleaning up the replay window (use --keep to inspect it) ...")
        cleanup_window()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SmokeError as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        sys.exit(1)
