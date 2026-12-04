"""Traffic event scheduling and the propagation of their impact."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from simulator.events import (
    DURATIONS_MINUTES,
    EVENT_TYPES,
    SPEED_FACTOR,
    EventSchedule,
    TrafficEvent,
)
from simulator.schemas import ContractValidator

START = datetime(2026, 11, 16, 6, 0, tzinfo=UTC)


def test_schedule_is_bounded_and_contract_valid(network) -> None:
    schedule = EventSchedule.generate(network, START, START + timedelta(hours=2), 2.0, 42)
    assert schedule.events
    validator = ContractValidator()
    for event in schedule.events:
        assert START <= event.started_at < START + timedelta(hours=2)
        assert event.ends_at > event.started_at
        assert event.event_type in EVENT_TYPES
        assert 1 <= event.severity <= 5
        assert set(event.affected_troncon_ids) <= set(network.troncons)
        assert len(set(event.affected_troncon_ids)) == len(event.affected_troncon_ids)
        validator.validate("traffic.events", event.as_payload())


def test_schedule_is_reproducible(network) -> None:
    first = EventSchedule.generate(network, START, START + timedelta(hours=3), 2.0, 7)
    second = EventSchedule.generate(network, START, START + timedelta(hours=3), 2.0, 7)
    assert [event.event_id for event in first.events] == [event.event_id for event in second.events]
    assert [event.started_at for event in first.events] == [
        event.started_at for event in second.events
    ]


def test_zero_rate_disables_events(network) -> None:
    schedule = EventSchedule.generate(network, START, START + timedelta(hours=2), 0.0, 42)
    assert schedule.events == ()
    assert schedule.impact(START) == ({}, {})


def test_impact_decays_on_neighbours(network) -> None:
    primary = next(
        troncon_id
        for troncon_id in sorted(network.troncons)
        if network.neighbours(troncon_id, max_hops=1)
    )
    neighbour = next(iter(network.neighbours(primary, max_hops=1)))
    event = TrafficEvent(
        event_id="00000000-0000-5000-8000-000000000000",
        event_type="accident",
        started_at=START,
        ends_at=START + timedelta(minutes=45),
        affected_troncon_ids=(primary, neighbour),
        severity=4,
        description="test",
    )
    schedule = EventSchedule((event,), network)
    speed, demand = schedule.impact(START + timedelta(minutes=10))
    expected_primary = SPEED_FACTOR["accident"][4]
    assert speed[primary] == expected_primary
    assert expected_primary < speed[neighbour] < 1.0
    assert demand[primary] < 1.0  # an accident also keeps some vehicles away
    assert demand[primary] < demand[neighbour] <= 1.0


def test_impact_expires_at_end(network) -> None:
    troncon = sorted(network.troncons)[0]
    event = TrafficEvent(
        event_id="00000000-0000-5000-8000-000000000001",
        event_type="roadworks",
        started_at=START,
        ends_at=START + timedelta(hours=1),
        affected_troncon_ids=(troncon,),
        severity=2,
        description="test",
    )
    schedule = EventSchedule((event,), network)
    assert schedule.impact(START + timedelta(minutes=30))[0]
    assert schedule.impact(START + timedelta(hours=1)) == ({}, {})
    assert schedule.active_count(START + timedelta(minutes=30)) == 1
    assert schedule.active_count(START + timedelta(hours=2)) == 0


def test_event_durations_are_documented() -> None:
    assert set(DURATIONS_MINUTES) == set(EVENT_TYPES)
    for low, high in DURATIONS_MINUTES.values():
        assert 0 < low <= high
