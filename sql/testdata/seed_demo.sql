-- Deterministic demonstration dataset for the warehouse views.
--
-- It lets the KPI views and EXPLAIN checks run without Kafka/NiFi, which keeps
-- phase-5 verification reproducible offline. Traffic facts and events are
-- clearly simulated (data_origin = 'simulated'). Weather is NOT seeded here:
-- scripts/seed_demo.py loads the real committed Open-Meteo fixture
-- (2026-11-16, data_origin = 'real'), so the rain-impact view uses genuine
-- observations.
--
-- Coverage: 2026-11-11 00:00 .. 2026-11-17 18:00 UTC, ending on the evening
-- peak so the "current" views show a congested network. A daily profile drives
-- the speed ratio (morning/evening peaks around 0.46, daytime ~0.70, night
-- ~0.93) plus deterministic per-segment jitter. Rain on 2026-11-16 11:00-15:00
-- matches the real fixture and lowers the ratio by 0.20.
--
-- Prerequisite: `python scripts/migrate.py` (dimensions must be loaded).
-- Re-running is idempotent thanks to ON CONFLICT.

-- ----------------------------------------------------------------- traffic
WITH windows AS (
    SELECT
        gs AS time_id,
        EXTRACT(hour FROM gs AT TIME ZONE 'UTC')::int   AS h,
        EXTRACT(minute FROM gs AT TIME ZONE 'UTC')::int AS m
    FROM generate_series(
        '2026-11-11 00:00+00'::timestamptz,
        '2026-11-17 18:00+00'::timestamptz,
        interval '5 minutes'
    ) AS gs
),
profiles AS (
    SELECT
        time_id,
        CASE
            WHEN h BETWEEN 7 AND 8                              THEN 0.48
            WHEN h IN (17, 18) OR (h = 19 AND m < 30)           THEN 0.46
            WHEN h BETWEEN 9 AND 16                             THEN 0.70
            WHEN h BETWEEN 19 AND 21                            THEN 0.68
            ELSE 0.93
        END::numeric AS base_ratio,
        (time_id >= '2026-11-16 11:00+00'::timestamptz
         AND time_id < '2026-11-16 15:00+00'::timestamptz)      AS rain
    FROM windows
),
base AS (
    SELECT
        t.troncon_id,
        p.time_id,
        p.rain,
        greatest(0.08::numeric, least(0.98::numeric,
            p.base_ratio
            - CASE WHEN p.rain THEN 0.20 ELSE 0.0 END
            + (hashtext(t.troncon_id || p.time_id::text) % 13)::numeric / 100.0
        )) AS ratio,
        t.free_flow_speed_kmh,
        coalesce(t.lanes, 1) AS lanes
    FROM profiles p
    CROSS JOIN dwh.dim_troncon t
),
metrics AS (
    SELECT
        b.*,
        b.ratio * b.free_flow_speed_kmh AS speed,
        greatest(0, round((20 + 80 * b.ratio) * b.lanes))::int AS flow,
        least(0.98::numeric, greatest(0.05::numeric,
            0.85 - 0.6 * b.ratio + CASE WHEN b.rain THEN 0.08 ELSE 0.0 END
        )) AS occupancy,
        least(0.90::numeric, greatest(0.30::numeric,
            0.50 + (abs(hashtext('tw' || b.troncon_id || b.time_id::text)) % 20)::numeric / 100.0
        )) AS two_wheeler_share
    FROM base b
)
INSERT INTO dwh.fact_trafic_5min (
    troncon_id, time_id, flow_veh_5min, avg_speed_kmh, occupancy_rate,
    two_wheeler_share, free_flow_speed_kmh, speed_ratio, congestion_index,
    service_level, sensor_count, data_origin, updated_at
)
SELECT
    troncon_id,
    time_id,
    flow,
    round(speed, 2),
    round(occupancy, 4),
    round(two_wheeler_share, 4),
    round(free_flow_speed_kmh, 2),
    round(ratio, 4),
    round(1 - ratio, 4),
    CASE
        WHEN ratio > 0.85 THEN 'A'
        WHEN ratio > 0.67 THEN 'B'
        WHEN ratio > 0.50 THEN 'C'
        WHEN ratio > 0.40 THEN 'D'
        WHEN ratio > 0.30 THEN 'E'
        ELSE 'F'
    END,
    2,
    'simulated',
    now()
FROM metrics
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

-- -------------------------------------------------------------------- event
INSERT INTO dwh.fact_evenement (
    event_id, event_type, started_at, ends_at, severity, description, data_origin, loaded_at
)
VALUES (
    '11111111-1111-4111-8111-111111111111'::uuid,
    'accident',
    '2026-11-16 07:10+00'::timestamptz,
    '2026-11-16 07:40+00'::timestamptz,
    3,
    'Scénario de démonstration; événement fictif.',
    'simulated',
    now()
)
ON CONFLICT (event_id) DO UPDATE SET
    event_type = EXCLUDED.event_type,
    started_at = EXCLUDED.started_at,
    ends_at = EXCLUDED.ends_at,
    severity = EXCLUDED.severity,
    description = EXCLUDED.description,
    data_origin = EXCLUDED.data_origin,
    loaded_at = now();

INSERT INTO dwh.bridge_evenement_troncon (event_id, troncon_id)
SELECT '11111111-1111-4111-8111-111111111111'::uuid, t.troncon_id
FROM dwh.dim_troncon t
WHERE t.axis_name = 'Boulevard du 13 Janvier'
ORDER BY t.troncon_id
LIMIT 1
ON CONFLICT DO NOTHING;
