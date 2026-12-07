-- Ranked congestion hotspots from the current per-segment KPI view. Only
-- segments currently in level D, E or F are listed, worst first.

CREATE OR REPLACE VIEW dwh.v_top_congestion AS
SELECT
    c.troncon_id,
    c.axis_name,
    c.highway_class,
    c.time_id,
    c.avg_speed_kmh,
    c.speed_ratio,
    c.congestion_index,
    c.service_level,
    c.flow_veh_5min,
    rank() OVER (ORDER BY c.congestion_index DESC, c.avg_speed_kmh ASC) AS congestion_rank
FROM dwh.v_kpi_trafic_courant c
WHERE c.service_level IN ('D', 'E', 'F');

COMMENT ON VIEW dwh.v_top_congestion IS
    'Tronçons actuellement en niveau D/E/F, classés par indice de congestion décroissant.';
