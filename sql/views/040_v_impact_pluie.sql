-- Descriptive rain impact: mean speed in dry vs rainy windows, per road class.
-- Weather is joined at the hour of the traffic window for the Lome centre
-- station. This is an association, not a causal estimate (see docs/kpis.md).

CREATE OR REPLACE VIEW dwh.v_impact_pluie AS
WITH joined AS (
    SELECT
        t.highway_class,
        f.avg_speed_kmh,
        m.is_rain
    FROM dwh.fact_trafic_5min f
    JOIN dwh.dim_troncon t ON t.troncon_id = f.troncon_id
    JOIN dwh.fact_meteo_horaire m
      ON m.location_id = 'lome-centre'
     AND m.time_id = date_trunc('hour', f.time_id)
)
SELECT
    highway_class,
    round(avg(avg_speed_kmh) FILTER (WHERE NOT is_rain), 2) AS avg_speed_dry_kmh,
    round(avg(avg_speed_kmh) FILTER (WHERE is_rain), 2)      AS avg_speed_rain_kmh,
    round(
        avg(avg_speed_kmh) FILTER (WHERE NOT is_rain)
        - avg(avg_speed_kmh) FILTER (WHERE is_rain),
        2
    )                                                        AS speed_delta_kmh,
    count(*) FILTER (WHERE is_rain)                          AS rain_windows,
    count(*) FILTER (WHERE NOT is_rain)                      AS dry_windows
FROM joined
GROUP BY highway_class;

COMMENT ON VIEW dwh.v_impact_pluie IS
    'Écart de vitesse moyenne pluie/sec par classe de route (association descriptive).';
