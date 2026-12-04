"""Reference data and adjacency graph checks."""

from __future__ import annotations

from simulator.references import ReferenceNetwork, haversine_m


def test_reference_counts_and_sensor_links(network: ReferenceNetwork) -> None:
    assert 15 <= len(network.troncons) <= 25
    assert 30 <= len(network.sensors) <= 60
    for sensor in network.sensors:
        assert sensor.troncon_id in network.troncons
    for troncon_id in network.troncons:
        sensors = network.sensors_for(troncon_id)
        assert len(sensors) >= 1
        for sensor in sensors:
            assert sensor.sensor_id.startswith("sensor-")


def test_short_troncons_are_excluded(network: ReferenceNetwork) -> None:
    # Vigilance point resolved in phase 3: junction stubs polluted the aggregates.
    assert all(troncon.length_m >= 200.0 for troncon in network.troncons.values())
    assert all(troncon.axis_name for troncon in network.troncons.values())
    assert not any(name.startswith("Sans nom OSM") for name in network.axis_names())


def test_adjacency_is_symmetric_and_bounded(network: ReferenceNetwork) -> None:
    for troncon_id in network.troncons:
        for neighbour, hops in network.neighbours(troncon_id, max_hops=2).items():
            assert hops in {1, 2}
            assert troncon_id in network.neighbours(neighbour, max_hops=2)
            assert troncon_id not in network.neighbours(troncon_id)


def test_endpoint_adjacency_is_geographically_plausible(network: ReferenceNetwork) -> None:
    connected = 0
    for troncon_id in network.troncons:
        troncon = network.troncons[troncon_id]
        for neighbour in network.neighbours(troncon_id, max_hops=1):
            other = network.troncons[neighbour]
            endpoints = [
                haversine_m(troncon.start, other.start),
                haversine_m(troncon.start, other.end),
                haversine_m(troncon.end, other.start),
                haversine_m(troncon.end, other.end),
            ]
            same_axis = troncon.axis_name.casefold() == other.axis_name.casefold()
            assert same_axis or min(endpoints) <= 150.0
            connected += 1
    assert connected > 0


def test_zone_lookup(network: ReferenceNetwork) -> None:
    assert len(network.zones) == 6
    market = network.zone("marche")
    assert market is not None
    assert market.data_origin == "real"
    assert network.zone("does-not-exist") is None
