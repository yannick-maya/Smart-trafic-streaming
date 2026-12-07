-- 002 — Star-schema dimensions.
--
-- Natural keys are the identifiers used across Kafka, the data lake and the
-- reference CSV files, so facts can be reloaded idempotently without surrogate
-- key lookups. Geometries are EPSG:4326 (WGS 84) with GiST indexes for the
-- congestion map and spatial joins.
--
-- Idempotent: CREATE ... IF NOT EXISTS everywhere; safe to replay.

-- Road network segments derived from OpenStreetMap.
CREATE TABLE IF NOT EXISTS dwh.dim_troncon (
    troncon_id          text PRIMARY KEY,
    osm_way_ids         text NOT NULL,
    axis_name           text NOT NULL,
    highway_class       text NOT NULL,
    lanes               smallint,
    length_m            numeric(10, 2) NOT NULL CHECK (length_m > 0),
    speed_limit_kmh     numeric(6, 2) CHECK (speed_limit_kmh > 0),
    free_flow_speed_kmh numeric(6, 2) NOT NULL CHECK (free_flow_speed_kmh > 0),
    geom                geometry(LineString, 4326) NOT NULL,
    data_origin         text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    updated_at          timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE dwh.dim_troncon IS
    'Tronçons routiers dérivés d''OSM (réel) ; free_flow_speed_kmh est une estimation de phase 2.';

CREATE INDEX IF NOT EXISTS idx_dim_troncon_geom
    ON dwh.dim_troncon USING gist (geom);
CREATE INDEX IF NOT EXISTS idx_dim_troncon_axis
    ON dwh.dim_troncon (axis_name);
CREATE INDEX IF NOT EXISTS idx_dim_troncon_class
    ON dwh.dim_troncon (highway_class);

-- Fictional traffic sensors attached to a segment.
CREATE TABLE IF NOT EXISTS dwh.dim_capteur (
    capteur_id      text PRIMARY KEY,
    troncon_id      text NOT NULL
                    REFERENCES dwh.dim_troncon (troncon_id)
                    ON UPDATE CASCADE ON DELETE RESTRICT,
    sensor_type     text NOT NULL,
    latitude        double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude       double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    geom            geometry(Point, 4326) NOT NULL,
    data_origin     text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE dwh.dim_capteur IS
    'Capteurs fictifs (data_origin = simulated) positionnés sur les tronçons.';

CREATE INDEX IF NOT EXISTS idx_dim_capteur_troncon
    ON dwh.dim_capteur (troncon_id);
CREATE INDEX IF NOT EXISTS idx_dim_capteur_geom
    ON dwh.dim_capteur USING gist (geom);

-- Zones of interest (centre, port, airport, market, border, periphery).
CREATE TABLE IF NOT EXISTS dwh.dim_zone (
    zone_id             text PRIMARY KEY,
    zone_name           text NOT NULL,
    zone_type           text NOT NULL,
    latitude            double precision CHECK (latitude BETWEEN -90 AND 90),
    longitude           double precision CHECK (longitude BETWEEN -180 AND 180),
    footprint           geometry(Polygon, 4326),
    footprint_method    text,
    data_origin         text NOT NULL CHECK (data_origin IN ('real', 'simulated')),
    source_osm_id       text,
    updated_at          timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE dwh.dim_zone IS
    'Emprises de zones documentées; certaines sont analytiques (data_origin = simulated).';

CREATE INDEX IF NOT EXISTS idx_dim_zone_footprint
    ON dwh.dim_zone USING gist (footprint);
CREATE INDEX IF NOT EXISTS idx_dim_zone_type
    ON dwh.dim_zone (zone_type);

-- Time dimension at the 5-minute grain used by the traffic facts.
CREATE TABLE IF NOT EXISTS dwh.dim_temps (
    time_id         timestamptz PRIMARY KEY,
    date_id         date NOT NULL,
    hour            smallint NOT NULL CHECK (hour BETWEEN 0 AND 23),
    minute          smallint NOT NULL CHECK (minute BETWEEN 0 AND 59 AND minute % 5 = 0),
    day_of_week     smallint NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    day_name        text NOT NULL,
    is_weekend      boolean NOT NULL,
    is_peak_am      boolean NOT NULL,
    is_peak_pm      boolean NOT NULL,
    is_peak         boolean NOT NULL,
    is_daytime      boolean NOT NULL
);

COMMENT ON TABLE dwh.dim_temps IS
    'Grain 5 minutes en UTC (time_id = début de fenêtre). Pointes : 07:00-09:00 et 17:00-19:30.';

CREATE INDEX IF NOT EXISTS idx_dim_temps_date
    ON dwh.dim_temps (date_id);
CREATE INDEX IF NOT EXISTS idx_dim_temps_hour
    ON dwh.dim_temps (hour);
CREATE INDEX IF NOT EXISTS idx_dim_temps_weekend
    ON dwh.dim_temps (is_weekend);
CREATE INDEX IF NOT EXISTS idx_dim_temps_peak
    ON dwh.dim_temps (is_peak);

-- Weather-condition regime (precipitation intensity bucket).
CREATE TABLE IF NOT EXISTS dwh.dim_meteo (
    meteo_condition_id  smallint PRIMARY KEY,
    precipitation_class text NOT NULL UNIQUE CHECK (
                        precipitation_class IN ('none', 'light', 'moderate', 'heavy')),
    label_fr            text NOT NULL,
    min_mm              numeric(6, 2) NOT NULL CHECK (min_mm >= 0),
    max_mm              numeric(6, 2),
    description         text NOT NULL,
    CHECK (max_mm IS NULL OR max_mm >= min_mm)
);

COMMENT ON TABLE dwh.dim_meteo IS
    'Classes d''intensité de pluie utilisées pour l''impact météo; les mesures sont dans fact_meteo_horaire.';

-- Simulated event type lookup.
CREATE TABLE IF NOT EXISTS dwh.dim_evenement_type (
    event_type      text PRIMARY KEY,
    label_fr        text NOT NULL,
    default_severity smallint CHECK (default_severity BETWEEN 1 AND 5),
    description     text
);

COMMENT ON TABLE dwh.dim_evenement_type IS
    'Types d''événements de circulation simulés (accident, travaux, marché, cortège).';

INSERT INTO dwh.dim_evenement_type (event_type, label_fr, default_severity, description) VALUES
    ('accident',   'Accident',       3, 'Collision ou panne bloquant partiellement la chaussée.'),
    ('roadworks',  'Travaux',        2, 'Chantier réduisant la capacité de l''axe.'),
    ('market',     'Marché',         2, 'Marché ou rassemblement commercial générant du stationnement.'),
    ('procession', 'Cortège',        3, 'Cortège ou manifestation perturbant la circulation.')
ON CONFLICT (event_type) DO UPDATE
    SET label_fr = EXCLUDED.label_fr,
        default_severity = EXCLUDED.default_severity,
        description = EXCLUDED.description;

INSERT INTO dwh.dim_meteo (
    meteo_condition_id, precipitation_class, label_fr, min_mm, max_mm, description
) VALUES
    (0, 'none',     'Sec',        0.0, 0.1,  'Aucune précipitation significative.'),
    (1, 'light',    'Pluie faible', 0.1, 2.0, 'Précipitations faibles.'),
    (2, 'moderate', 'Pluie modérée', 2.0, 7.5, 'Précipitations modérées.'),
    (3, 'heavy',    'Forte pluie', 7.5, NULL, 'Précipitations intenses.')
ON CONFLICT (meteo_condition_id) DO UPDATE
    SET precipitation_class = EXCLUDED.precipitation_class,
        label_fr = EXCLUDED.label_fr,
        min_mm = EXCLUDED.min_mm,
        max_mm = EXCLUDED.max_mm,
        description = EXCLUDED.description;
