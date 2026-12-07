-- 003 — Star-schema facts.
--
-- All facts keep data_origin so the dashboard can show the provenance of every
-- value (real OSM/weather vs simulated traffic). Facts are keyed by natural
-- keys so they can be upserted idempotently when the simulator is replayed.

-- Traffic measured/aggregated per segment and 5-minute window.
CREATE TABLE IF NOT EXISTS dwh.fact_trafic_5min (
    troncon_id        text NOT NULL REFERENCES dwh.dim_troncon (troncon_id),
    time_id           timestamptz NOT NULL REFERENCES dwh.dim_temps (time_id),
    flow_veh_5min     integer NOT NULL CHECK (flow_veh_5min >= 0),
    avg_speed_kmh     numeric(6, 2) NOT NULL CHECK (avg_speed_kmh >= 0),
    occupancy_rate    numeric(5, 4) NOT NULL CHECK (occupancy_rate BETWEEN 0 AND 1),
    two_wheeler_share numeric(5, 4) CHECK (two_wheeler_share BETWEEN 0 AND 1),
    free_flow_speed_kmh numeric(6, 2) NOT NULL CHECK (free_flow_speed_kmh > 0),
    speed_ratio       numeric(5, 4) NOT NULL CHECK (speed_ratio BETWEEN 0 AND 1),
    congestion_index  numeric(5, 4) NOT NULL CHECK (congestion_index BETWEEN 0 AND 1),
    service_level     text NOT NULL CHECK (service_level IN ('A', 'B', 'C', 'D', 'E', 'F')),
    sensor_count      integer NOT NULL CHECK (sensor_count >= 0),
    data_origin       text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (troncon_id, time_id)
);

COMMENT ON TABLE dwh.fact_trafic_5min IS
    'Grain tronçon × fenêtre de 5 min (time_id = début UTC). Vitesse pondérée par le débit, cf. docs/kpis.md.';

CREATE INDEX IF NOT EXISTS idx_fact_trafic_time
    ON dwh.fact_trafic_5min (time_id DESC);
CREATE INDEX IF NOT EXISTS idx_fact_trafic_troncon_time
    ON dwh.fact_trafic_5min (troncon_id, time_id DESC);
CREATE INDEX IF NOT EXISTS idx_fact_trafic_service
    ON dwh.fact_trafic_5min (service_level, time_id DESC);

-- Traffic events with their computed impact window.
CREATE TABLE IF NOT EXISTS dwh.fact_evenement (
    event_id     uuid PRIMARY KEY,
    event_type   text NOT NULL REFERENCES dwh.dim_evenement_type (event_type),
    started_at   timestamptz NOT NULL,
    ends_at      timestamptz NOT NULL,
    severity     smallint NOT NULL CHECK (severity BETWEEN 1 AND 5),
    description  text,
    data_origin  text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    loaded_at    timestamptz NOT NULL DEFAULT now(),
    CHECK (ends_at > started_at)
);

COMMENT ON TABLE dwh.fact_evenement IS
    'Événements de circulation simulés; event_id provient du message Kafka (rejeu idempotent).';

CREATE INDEX IF NOT EXISTS idx_fact_evenement_started
    ON dwh.fact_evenement (started_at DESC);
CREATE INDEX IF NOT EXISTS idx_fact_evenement_type
    ON dwh.fact_evenement (event_type);

-- Bridge: one event can affect several segments.
CREATE TABLE IF NOT EXISTS dwh.bridge_evenement_troncon (
    event_id   uuid NOT NULL REFERENCES dwh.fact_evenement (event_id) ON DELETE CASCADE,
    troncon_id text NOT NULL REFERENCES dwh.dim_troncon (troncon_id),
    PRIMARY KEY (event_id, troncon_id)
);

COMMENT ON TABLE dwh.bridge_evenement_troncon IS
    'Association événement → tronçons impactés (affected_troncon_ids du message).';

CREATE INDEX IF NOT EXISTS idx_bridge_evenement_troncon
    ON dwh.bridge_evenement_troncon (troncon_id);

-- Hourly weather fact linked to the condition regime dimension.
CREATE TABLE IF NOT EXISTS dwh.fact_meteo_horaire (
    time_id              timestamptz NOT NULL REFERENCES dwh.dim_temps (time_id),
    location_id          text NOT NULL,
    temperature_c        numeric(5, 2) NOT NULL,
    relative_humidity_pct smallint NOT NULL CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm     numeric(6, 2) NOT NULL CHECK (precipitation_mm >= 0),
    wind_speed_kmh       numeric(6, 2) NOT NULL CHECK (wind_speed_kmh >= 0),
    visibility_m         integer CHECK (visibility_m >= 0),
    meteo_condition_id   smallint NOT NULL REFERENCES dwh.dim_meteo (meteo_condition_id),
    is_rain              boolean NOT NULL,
    data_origin          text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (time_id, location_id)
);

COMMENT ON TABLE dwh.fact_meteo_horaire IS
    'Météo horaire réelle (Open-Meteo, data_origin = real); is_rain = precipitation_mm > 0.';

CREATE INDEX IF NOT EXISTS idx_fact_meteo_time
    ON dwh.fact_meteo_horaire (time_id DESC);
CREATE INDEX IF NOT EXISTS idx_fact_meteo_location
    ON dwh.fact_meteo_horaire (location_id, time_id DESC);
CREATE INDEX IF NOT EXISTS idx_fact_meteo_rain
    ON dwh.fact_meteo_horaire (is_rain, time_id DESC);
