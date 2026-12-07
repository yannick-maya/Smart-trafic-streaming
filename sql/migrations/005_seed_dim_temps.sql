-- 005 — Pre-populate the 5-minute time dimension.
--
-- Range: 2025-01-01 00:00 UTC .. 2026-12-31 23:55 UTC, which covers the
-- committed weather fixture (2026-11-16), the demo scenarios and the live
-- simulator window. Extend the range here if data outside it is ever loaded;
-- ON CONFLICT keeps re-runs idempotent.
--
-- Peak windows follow docs/kpis.md: morning 07:00-09:00, evening 17:00-19:30.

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
        '2025-01-01 00:00:00+00'::timestamptz,
        '2026-12-31 23:55:00+00'::timestamptz,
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
