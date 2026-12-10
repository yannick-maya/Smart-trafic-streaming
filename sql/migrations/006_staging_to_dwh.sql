-- 006 — Operational configuration and idempotent staging → dwh loaders.
--
-- Phase 6 uses NiFi for ingestion, validation, deduplication (UPSERT on the
-- staging natural keys) and landing. The five-minute aggregation itself runs as
-- one set-based SQL transaction so late rows, duplicates and replays converge
-- to the same star-schema facts. NiFi triggers `dwh.load_all()` on a timer
-- (see ADR 0009); `make dwh-load` runs the same function for tests and manual
-- recovery.
--
-- Loaders are idempotent: they upsert facts on natural keys and only recompute
-- windows touched by staging rows ingested since the previous successful run
-- (with a configurable lookback for late corrections).

-- Service-level thresholds are configuration, not code: the dashboard and the
-- loaders must agree on the same A–F boundaries (docs/kpis.md).
CREATE TABLE IF NOT EXISTS ops.kpi_threshold (
    service_level   char(1) PRIMARY KEY CHECK (service_level IN ('A', 'B', 'C', 'D', 'E', 'F')),
    min_speed_ratio numeric(5, 4) NOT NULL CHECK (min_speed_ratio BETWEEN 0 AND 1),
    label_fr        text NOT NULL,
    description     text NOT NULL
);

COMMENT ON TABLE ops.kpi_threshold IS
    'Seuils A–F sur le ratio vitesse / vitesse libre; A = ratio > min_speed_ratio.';

INSERT INTO ops.kpi_threshold (service_level, min_speed_ratio, label_fr, description) VALUES
    ('A', 0.85, 'Fluide',           'Écoulement libre, ratio strictement supérieur à 0,85.'),
    ('B', 0.67, 'Dense',            'Circulation dense mais fluide, ratio supérieur à 0,67.'),
    ('C', 0.50, 'Ralentie',         'Ralentissements perceptibles, ratio supérieur à 0,50.'),
    ('D', 0.40, 'Congestionnée',    'Congestion, ratio supérieur à 0,40.'),
    ('E', 0.30, 'Très congestionnée', 'Forte congestion, ratio supérieur à 0,30.'),
    ('F', 0.00, 'Saturée',          'Saturation ou arrêt, ratio inférieur ou égal à 0,30.')
ON CONFLICT (service_level) DO UPDATE
    SET min_speed_ratio = EXCLUDED.min_speed_ratio,
        label_fr = EXCLUDED.label_fr,
        description = EXCLUDED.description;

-- Per-pipeline ingestion watermark. `last_ingested_at` is the newest staging
-- `ingested_at` covered by a successful load; the next run starts there.
CREATE TABLE IF NOT EXISTS ops.etl_watermark (
    pipeline         text PRIMARY KEY,
    last_ingested_at timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE ops.etl_watermark IS
    'Curseur de chargement par pipeline (staging → dwh), mis à jour après succès.';

-- Small audit trail used by the pipeline-health dashboard and by `make dwh-load`.
CREATE TABLE IF NOT EXISTS ops.etl_run (
    run_id         bigserial PRIMARY KEY,
    pipeline       text NOT NULL,
    started_at     timestamptz NOT NULL,
    finished_at    timestamptz NOT NULL DEFAULT now(),
    rows_loaded    bigint NOT NULL CHECK (rows_loaded >= 0),
    status         text NOT NULL CHECK (status IN ('success', 'error')),
    error_message  text
);

COMMENT ON TABLE ops.etl_run IS
    'Historique des chargements staging → dwh (volumes et erreurs).';

CREATE INDEX IF NOT EXISTS idx_etl_run_pipeline_time
    ON ops.etl_run (pipeline, finished_at DESC);

-- Staging keeps the last arrival time so corrected/replayed rows are picked up
-- by the loaders even when their business payload changes.
CREATE OR REPLACE FUNCTION ops.touch_ingested_at()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    -- Only advance the arrival time when the business payload really changed.
    -- An exact duplicate (same deterministic event_id and values) keeps the
    -- previous watermark so the loader does not recompute its window.
    IF (to_jsonb(NEW) - 'ingested_at') IS DISTINCT FROM (to_jsonb(OLD) - 'ingested_at') THEN
        NEW.ingested_at := now();
    ELSE
        NEW.ingested_at := OLD.ingested_at;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_sensor_flow_touch ON staging.sensor_flow;
CREATE TRIGGER trg_sensor_flow_touch
    BEFORE UPDATE ON staging.sensor_flow
    FOR EACH ROW EXECUTE FUNCTION ops.touch_ingested_at();

DROP TRIGGER IF EXISTS trg_sensor_speed_touch ON staging.sensor_speed;
CREATE TRIGGER trg_sensor_speed_touch
    BEFORE UPDATE ON staging.sensor_speed
    FOR EACH ROW EXECUTE FUNCTION ops.touch_ingested_at();

DROP TRIGGER IF EXISTS trg_weather_touch ON staging.weather;
CREATE TRIGGER trg_weather_touch
    BEFORE UPDATE ON staging.weather
    FOR EACH ROW EXECUTE FUNCTION ops.touch_ingested_at();

DROP TRIGGER IF EXISTS trg_events_touch ON staging.events;
CREATE TRIGGER trg_events_touch
    BEFORE UPDATE ON staging.events
    FOR EACH ROW EXECUTE FUNCTION ops.touch_ingested_at();

-- NiFi lands flow/speed/weather through PutDatabaseRecord (UPSERT). The events
-- branch uses a parameterized PutSQL because the record reader cannot bind a
-- Java array to `text[]`; the loader still reads a plain `text[]` column.

-- Fill the 5-minute time dimension for a bounded range. The loaders call this
-- before inserting facts so a replay outside the pre-seeded 2025–2026 grid does
-- not fail on the dim_temps foreign key.
CREATE OR REPLACE FUNCTION dwh.ensure_dim_temps(p_from timestamptz, p_to timestamptz)
RETURNS void
LANGUAGE sql
AS $$
    INSERT INTO dwh.dim_temps (
        time_id, date_id, hour, minute, day_of_week, day_name,
        is_weekend, is_peak_am, is_peak_pm, is_peak, is_daytime
    )
    WITH grid AS (
        SELECT
            ts,
            EXTRACT(hour FROM ts AT TIME ZONE 'UTC')::int   AS h,
            EXTRACT(minute FROM ts AT TIME ZONE 'UTC')::int AS m,
            EXTRACT(isodow FROM ts AT TIME ZONE 'UTC')::int AS dow
        FROM generate_series(
            date_bin('5 minutes', p_from, '2000-01-01 00:00:00+00'),
            date_bin('5 minutes', p_to, '2000-01-01 00:00:00+00'),
            interval '5 minutes'
        ) AS ts
    )
    SELECT
        ts                                                            AS time_id,
        (ts AT TIME ZONE 'UTC')::date                                 AS date_id,
        h::smallint                                                   AS hour,
        m::smallint                                                   AS minute,
        dow::smallint                                                 AS day_of_week,
        trim(to_char(ts AT TIME ZONE 'UTC', 'Day'))                   AS day_name,
        dow IN (6, 7)                                                 AS is_weekend,
        (h BETWEEN 7 AND 8)                                           AS is_peak_am,
        (h IN (17, 18) OR (h = 19 AND m < 30))                        AS is_peak_pm,
        ((h BETWEEN 7 AND 8) OR h IN (17, 18) OR (h = 19 AND m < 30)) AS is_peak,
        (h BETWEEN 6 AND 18)                                          AS is_daytime
    FROM grid
    ON CONFLICT (time_id) DO NOTHING;
$$;

COMMENT ON FUNCTION dwh.ensure_dim_temps(timestamptz, timestamptz) IS
    'Complète dim_temps sur une plage alignée sur 5 minutes, sans écraser l’existant.';

-- Traffic loader -------------------------------------------------------------
--
-- Messages carry `observed_at` = end of the 5-minute window (simulator
-- contract), while facts use `time_id` = start of the window. Candidate
-- windows are selected from recently ingested staging rows, then re-aggregated
-- from all staging rows of those windows so a late speed message can still use
-- the flow values that arrived earlier.
CREATE OR REPLACE FUNCTION dwh.load_traffic_5min(p_lookback interval DEFAULT '6 hours')
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_started timestamptz := clock_timestamp();
    v_since   timestamptz;
    v_until   timestamptz;
    v_from    timestamptz;
    v_to      timestamptz;
    v_rows    bigint := 0;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('dwh.load_traffic_5min'));

    SELECT last_ingested_at INTO v_since
    FROM ops.etl_watermark
    WHERE pipeline = 'traffic_5min';
    v_since := coalesce(v_since, '-infinity'::timestamptz);

    SELECT max(ingested_at) INTO v_until
    FROM (
        SELECT ingested_at FROM staging.sensor_flow
        UNION ALL
        SELECT ingested_at FROM staging.sensor_speed
    ) recent;

    IF v_until IS NULL OR v_until <= v_since THEN
        RETURN 0;
    END IF;

    SELECT min(window_start) - interval '5 minutes', max(window_start) - interval '5 minutes'
    INTO v_from, v_to
    FROM (
        SELECT date_bin('5 minutes', observed_at, '2000-01-01 00:00:00+00') AS window_start
        FROM staging.sensor_flow
        WHERE ingested_at > v_since - p_lookback AND ingested_at <= v_until
        UNION ALL
        SELECT date_bin('5 minutes', observed_at, '2000-01-01 00:00:00+00') AS window_start
        FROM staging.sensor_speed
        WHERE ingested_at > v_since - p_lookback AND ingested_at <= v_until
    ) recent_windows;

    PERFORM dwh.ensure_dim_temps(v_from, v_to);

    WITH candidate AS (
        SELECT DISTINCT
            troncon_id,
            date_bin('5 minutes', observed_at, '2000-01-01 00:00:00+00')
                - interval '5 minutes' AS time_id
        FROM (
            SELECT troncon_id, observed_at, ingested_at
            FROM staging.sensor_flow
            UNION ALL
            SELECT troncon_id, observed_at, ingested_at
            FROM staging.sensor_speed
        ) recent
        WHERE ingested_at > v_since - p_lookback AND ingested_at <= v_until
    ),
    flow_windows AS (
        SELECT
            f.troncon_id,
            c.time_id,
            sum(f.vehicle_count_5min)::int AS flow_veh_5min,
            CASE
                WHEN sum(f.vehicle_count_5min) > 0
                THEN sum(f.vehicle_count_5min * f.two_wheeler_share)
                     / sum(f.vehicle_count_5min)
                ELSE avg(f.two_wheeler_share)
            END AS two_wheeler_share,
            max(f.data_origin) AS data_origin
        FROM staging.sensor_flow f
        JOIN candidate c
          ON c.troncon_id = f.troncon_id
         AND c.time_id = date_bin('5 minutes', f.observed_at, '2000-01-01 00:00:00+00')
                        - interval '5 minutes'
        GROUP BY f.troncon_id, c.time_id
    ),
    speed_windows AS (
        SELECT
            s.troncon_id,
            c.time_id,
            sum(s.average_speed_kmh * coalesce(f.vehicle_count_5min, 1))
                / sum(coalesce(f.vehicle_count_5min, 1)) AS avg_speed_kmh,
            sum(s.occupancy_rate * coalesce(f.vehicle_count_5min, 1))
                / sum(coalesce(f.vehicle_count_5min, 1)) AS occupancy_rate,
            count(*)::int AS sensor_count,
            max(s.data_origin) AS data_origin
        FROM staging.sensor_speed s
        JOIN candidate c
          ON c.troncon_id = s.troncon_id
         AND c.time_id = date_bin('5 minutes', s.observed_at, '2000-01-01 00:00:00+00')
                        - interval '5 minutes'
        LEFT JOIN staging.sensor_flow f
          ON f.sensor_id = s.sensor_id
         AND f.observed_at = s.observed_at
        GROUP BY s.troncon_id, c.time_id
    ),
    combined AS (
        SELECT
            coalesce(fl.troncon_id, sp.troncon_id) AS troncon_id,
            coalesce(fl.time_id, sp.time_id)       AS time_id,
            coalesce(fl.flow_veh_5min, 0)          AS flow_veh_5min,
            sp.avg_speed_kmh,
            sp.occupancy_rate,
            fl.two_wheeler_share,
            coalesce(fl.data_origin, sp.data_origin, 'simulated') AS data_origin,
            coalesce(sp.sensor_count, 0)           AS sensor_count
        FROM flow_windows fl
        FULL OUTER JOIN speed_windows sp
          ON fl.troncon_id = sp.troncon_id
         AND fl.time_id = sp.time_id
        WHERE sp.avg_speed_kmh IS NOT NULL
    ),
    enriched AS (
        SELECT
            c.*,
            t.free_flow_speed_kmh,
            least(1.0, greatest(0.0, c.avg_speed_kmh / t.free_flow_speed_kmh)) AS speed_ratio
        FROM combined c
        JOIN dwh.dim_troncon t ON t.troncon_id = c.troncon_id
    ),
    classified AS (
        SELECT
            e.*,
            coalesce(lvl.service_level, 'F') AS service_level
        FROM enriched e
        LEFT JOIN LATERAL (
            SELECT k.service_level
            FROM ops.kpi_threshold k
            WHERE e.speed_ratio > k.min_speed_ratio
            ORDER BY k.min_speed_ratio DESC
            LIMIT 1
        ) lvl ON true
    )
    INSERT INTO dwh.fact_trafic_5min (
        troncon_id, time_id, flow_veh_5min, avg_speed_kmh, occupancy_rate,
        two_wheeler_share, free_flow_speed_kmh, speed_ratio, congestion_index,
        service_level, sensor_count, data_origin, updated_at
    )
    SELECT
        troncon_id,
        time_id,
        flow_veh_5min,
        round(avg_speed_kmh, 2),
        round(occupancy_rate, 4),
        round(two_wheeler_share, 4),
        free_flow_speed_kmh,
        round(speed_ratio, 4),
        round(1.0 - speed_ratio, 4),
        service_level,
        sensor_count,
        data_origin,
        now()
    FROM classified
    ON CONFLICT (troncon_id, time_id) DO UPDATE SET
        flow_veh_5min = EXCLUDED.flow_veh_5min,
        avg_speed_kmh = EXCLUDED.avg_speed_kmh,
        occupancy_rate = EXCLUDED.occupancy_rate,
        two_wheeler_share = EXCLUDED.two_wheeler_share,
        free_flow_speed_kmh = EXCLUDED.free_flow_speed_kmh,
        speed_ratio = EXCLUDED.speed_ratio,
        congestion_index = EXCLUDED.congestion_index,
        service_level = EXCLUDED.service_level,
        sensor_count = EXCLUDED.sensor_count,
        data_origin = EXCLUDED.data_origin,
        updated_at = now();

    GET DIAGNOSTICS v_rows = ROW_COUNT;

    INSERT INTO ops.etl_watermark (pipeline, last_ingested_at, updated_at)
    VALUES ('traffic_5min', v_until, now())
    ON CONFLICT (pipeline) DO UPDATE
        SET last_ingested_at = EXCLUDED.last_ingested_at,
            updated_at = now();

    INSERT INTO ops.etl_run (pipeline, started_at, finished_at, rows_loaded, status)
    VALUES ('traffic_5min', v_started, now(), v_rows, 'success');

    RETURN v_rows;
END;
$$;

COMMENT ON FUNCTION dwh.load_traffic_5min(interval) IS
    'Agrège staging.sensor_flow/sensor_speed vers fact_trafic_5min (upsert idempotent).';

-- Event loader ---------------------------------------------------------------
CREATE OR REPLACE FUNCTION dwh.load_events(p_lookback interval DEFAULT '6 hours')
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_started timestamptz := clock_timestamp();
    v_since   timestamptz;
    v_until   timestamptz;
    v_rows    bigint := 0;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('dwh.load_events'));

    SELECT last_ingested_at INTO v_since
    FROM ops.etl_watermark
    WHERE pipeline = 'events';
    v_since := coalesce(v_since, '-infinity'::timestamptz);

    SELECT max(ingested_at) INTO v_until FROM staging.events;

    IF v_until IS NULL OR v_until <= v_since THEN
        RETURN 0;
    END IF;

    -- Replace the impact bridge for every event in the reprocessed window.
    DELETE FROM dwh.bridge_evenement_troncon b
    USING staging.events e
    WHERE b.event_id = e.event_id
      AND e.ingested_at > v_since - p_lookback
      AND e.ingested_at <= v_until;

    INSERT INTO dwh.fact_evenement (
        event_id, event_type, started_at, ends_at, severity, description,
        data_origin, loaded_at
    )
    SELECT
        e.event_id,
        e.event_type,
        e.started_at,
        e.ends_at,
        e.severity,
        e.description,
        e.data_origin,
        now()
    FROM staging.events e
    WHERE e.ingested_at > v_since - p_lookback
      AND e.ingested_at <= v_until
    ON CONFLICT (event_id) DO UPDATE SET
        event_type = EXCLUDED.event_type,
        started_at = EXCLUDED.started_at,
        ends_at = EXCLUDED.ends_at,
        severity = EXCLUDED.severity,
        description = EXCLUDED.description,
        data_origin = EXCLUDED.data_origin,
        loaded_at = now();

    GET DIAGNOSTICS v_rows = ROW_COUNT;

    INSERT INTO dwh.bridge_evenement_troncon (event_id, troncon_id)
    SELECT e.event_id, impacted.troncon_id
    FROM staging.events e
    CROSS JOIN LATERAL unnest(e.affected_troncon_ids) AS impacted(troncon_id)
    JOIN dwh.dim_troncon t ON t.troncon_id = impacted.troncon_id
    WHERE e.ingested_at > v_since - p_lookback
      AND e.ingested_at <= v_until
    ON CONFLICT (event_id, troncon_id) DO NOTHING;

    INSERT INTO ops.etl_watermark (pipeline, last_ingested_at, updated_at)
    VALUES ('events', v_until, now())
    ON CONFLICT (pipeline) DO UPDATE
        SET last_ingested_at = EXCLUDED.last_ingested_at,
            updated_at = now();

    INSERT INTO ops.etl_run (pipeline, started_at, finished_at, rows_loaded, status)
    VALUES ('events', v_started, now(), v_rows, 'success');

    RETURN v_rows;
END;
$$;

COMMENT ON FUNCTION dwh.load_events(interval) IS
    'Charge staging.events vers fact_evenement et bridge_evenement_troncon.';

-- Hourly weather loader ------------------------------------------------------
CREATE OR REPLACE FUNCTION dwh.load_weather_hourly(p_lookback interval DEFAULT '6 hours')
RETURNS bigint
LANGUAGE plpgsql
AS $$
DECLARE
    v_started timestamptz := clock_timestamp();
    v_since   timestamptz;
    v_until   timestamptz;
    v_from    timestamptz;
    v_to      timestamptz;
    v_rows    bigint := 0;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtext('dwh.load_weather_hourly'));

    SELECT last_ingested_at INTO v_since
    FROM ops.etl_watermark
    WHERE pipeline = 'weather_hourly';
    v_since := coalesce(v_since, '-infinity'::timestamptz);

    SELECT max(ingested_at) INTO v_until FROM staging.weather;

    IF v_until IS NULL OR v_until <= v_since - p_lookback THEN
        RETURN 0;
    END IF;

    SELECT min(date_trunc('hour', observed_at)), max(date_trunc('hour', observed_at))
    INTO v_from, v_to
    FROM staging.weather
    WHERE ingested_at > v_since - p_lookback AND ingested_at <= v_until;

    PERFORM dwh.ensure_dim_temps(v_from, v_to);

    WITH changed AS (
        SELECT DISTINCT ON (date_trunc('hour', observed_at), location_id) *
        FROM staging.weather
        WHERE ingested_at > v_since - p_lookback
          AND ingested_at <= v_until
        ORDER BY date_trunc('hour', observed_at), location_id, ingested_at DESC
    )
    INSERT INTO dwh.fact_meteo_horaire (
        time_id, location_id, temperature_c, relative_humidity_pct,
        precipitation_mm, wind_speed_kmh, visibility_m, meteo_condition_id,
        is_rain, data_origin, updated_at
    )
    SELECT
        date_trunc('hour', c.observed_at),
        c.location_id,
        c.temperature_c,
        c.relative_humidity_pct,
        c.precipitation_mm,
        c.wind_speed_kmh,
        c.visibility_m,
        (
            SELECT m.meteo_condition_id
            FROM dwh.dim_meteo m
            WHERE c.precipitation_mm >= m.min_mm
              AND (m.max_mm IS NULL OR c.precipitation_mm < m.max_mm)
            ORDER BY m.min_mm DESC
            LIMIT 1
        ),
        c.precipitation_mm > 0,
        c.data_origin,
        now()
    FROM changed c
    ON CONFLICT (time_id, location_id) DO UPDATE SET
        temperature_c = EXCLUDED.temperature_c,
        relative_humidity_pct = EXCLUDED.relative_humidity_pct,
        precipitation_mm = EXCLUDED.precipitation_mm,
        wind_speed_kmh = EXCLUDED.wind_speed_kmh,
        visibility_m = EXCLUDED.visibility_m,
        meteo_condition_id = EXCLUDED.meteo_condition_id,
        is_rain = EXCLUDED.is_rain,
        data_origin = EXCLUDED.data_origin,
        updated_at = now();

    GET DIAGNOSTICS v_rows = ROW_COUNT;

    INSERT INTO ops.etl_watermark (pipeline, last_ingested_at, updated_at)
    VALUES ('weather_hourly', v_until, now())
    ON CONFLICT (pipeline) DO UPDATE
        SET last_ingested_at = EXCLUDED.last_ingested_at,
            updated_at = now();

    INSERT INTO ops.etl_run (pipeline, started_at, finished_at, rows_loaded, status)
    VALUES ('weather_hourly', v_started, now(), v_rows, 'success');

    RETURN v_rows;
END;
$$;

COMMENT ON FUNCTION dwh.load_weather_hourly(interval) IS
    'Charge staging.weather vers fact_meteo_horaire (grain horaire, météo réelle).';

-- Single entry point triggered by NiFi and by `make dwh-load`.
CREATE OR REPLACE FUNCTION dwh.load_all(p_lookback interval DEFAULT '6 hours')
RETURNS TABLE (pipeline text, rows_loaded bigint)
LANGUAGE plpgsql
AS $$
DECLARE
    v_traffic bigint;
    v_events  bigint;
    v_weather bigint;
BEGIN
    v_traffic := dwh.load_traffic_5min(p_lookback);
    v_events  := dwh.load_events(p_lookback);
    v_weather := dwh.load_weather_hourly(p_lookback);
    RETURN QUERY
        SELECT * FROM (VALUES
            ('traffic_5min'::text, v_traffic),
            ('events'::text, v_events),
            ('weather_hourly'::text, v_weather)
        ) AS loaded(pipeline, rows_loaded);
END;
$$;

COMMENT ON FUNCTION dwh.load_all(interval) IS
    'Charge les trois pipelines staging → dwh dans une seule transaction.';
