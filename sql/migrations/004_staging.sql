-- 004 — Landing (staging) tables.
--
-- They mirror the validated Kafka contracts one-to-one and are written by NiFi
-- in phase 6 (PutDatabaseRecord). Loading into dwh is a separate, idempotent
-- step; staging keeps the raw, per-event rows so late or duplicate messages can
-- be reconciled before they reach the star schema.

CREATE TABLE IF NOT EXISTS staging.sensor_flow (
    event_id           uuid PRIMARY KEY,
    observed_at        timestamptz NOT NULL,
    sensor_id          text NOT NULL,
    troncon_id         text NOT NULL,
    vehicle_count_5min integer NOT NULL CHECK (vehicle_count_5min >= 0),
    two_wheeler_share  numeric(5, 4) NOT NULL CHECK (two_wheeler_share BETWEEN 0 AND 1),
    data_origin        text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    ingested_at        timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.sensor_speed (
    event_id         uuid PRIMARY KEY,
    observed_at      timestamptz NOT NULL,
    sensor_id        text NOT NULL,
    troncon_id       text NOT NULL,
    average_speed_kmh numeric(6, 2) NOT NULL CHECK (average_speed_kmh >= 0),
    occupancy_rate   numeric(5, 4) NOT NULL CHECK (occupancy_rate BETWEEN 0 AND 1),
    service_level    char(1) NOT NULL CHECK (service_level IN ('A', 'B', 'C', 'D', 'E', 'F')),
    data_origin      text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    ingested_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.weather (
    event_id            uuid PRIMARY KEY,
    observed_at         timestamptz NOT NULL,
    location_id         text NOT NULL,
    latitude            double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude           double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    temperature_c       numeric(5, 2) NOT NULL,
    relative_humidity_pct smallint NOT NULL CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm    numeric(6, 2) NOT NULL CHECK (precipitation_mm >= 0),
    wind_speed_kmh      numeric(6, 2) NOT NULL CHECK (wind_speed_kmh >= 0),
    visibility_m        integer CHECK (visibility_m >= 0),
    data_origin         text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    ingested_at         timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.events (
    event_id             uuid PRIMARY KEY,
    event_type           text NOT NULL CHECK (
                         event_type IN ('accident', 'roadworks', 'market', 'procession')),
    started_at           timestamptz NOT NULL,
    ends_at              timestamptz NOT NULL,
    affected_troncon_ids text[] NOT NULL,
    severity             smallint NOT NULL CHECK (severity BETWEEN 1 AND 5),
    description          text,
    data_origin          text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    ingested_at          timestamptz NOT NULL DEFAULT now(),
    CHECK (ends_at > started_at)
);

CREATE INDEX IF NOT EXISTS idx_staging_flow_observed
    ON staging.sensor_flow (observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_staging_flow_troncon
    ON staging.sensor_flow (troncon_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_staging_speed_observed
    ON staging.sensor_speed (observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_staging_speed_troncon
    ON staging.sensor_speed (troncon_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_staging_weather_observed
    ON staging.weather (observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_staging_events_started
    ON staging.events (started_at DESC);

COMMENT ON TABLE staging.sensor_flow IS 'Atterrissage des messages traffic.sensor.flow validés.';
COMMENT ON TABLE staging.sensor_speed IS 'Atterrissage des messages traffic.sensor.speed validés.';
COMMENT ON TABLE staging.weather IS 'Atterrissage des messages traffic.weather validés (météo réelle).';
COMMENT ON TABLE staging.events IS 'Atterrissage des messages traffic.events validés.';
