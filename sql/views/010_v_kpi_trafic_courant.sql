-- Current KPIs per segment: the latest 5-minute fact of every segment seen in
-- the recent window (default: 30 minutes) relative to the most recent fact in
-- the warehouse. Time is anchored on max(time_id) rather than now() so the view
-- also works on replayed/demo data that is not aligned with wall-clock time.
--
-- The scalar max() is served by idx_fact_trafic_time (backward index-only scan)
-- and the window filter by the same index, so the plan stays index-driven as
-- the fact table grows. See docs/kpis.md ("Fenêtre courante").

CREATE OR REPLACE VIEW dwh.v_kpi_trafic_courant AS
WITH latest AS (
    SELECT max(time_id) AS max_time
    FROM dwh.fact_trafic_5min
),
recent AS (
    SELECT f.*
    FROM dwh.fact_trafic_5min f
    CROSS JOIN latest l
    WHERE f.time_id > l.max_time - interval '30 minutes'
)
SELECT DISTINCT ON (f.troncon_id)
    f.troncon_id,
    t.axis_name,
    t.highway_class,
    f.time_id,
    f.flow_veh_5min,
    f.avg_speed_kmh,
    f.occupancy_rate,
    f.two_wheeler_share,
    f.free_flow_speed_kmh,
    f.speed_ratio,
    f.congestion_index,
    f.service_level,
    f.sensor_count,
    f.data_origin
FROM recent f
JOIN dwh.dim_troncon t ON t.troncon_id = f.troncon_id
ORDER BY f.troncon_id, f.time_id DESC;

COMMENT ON VIEW dwh.v_kpi_trafic_courant IS
    'Dernière fenêtre de 5 min par tronçon dans les 30 min précédant le dernier fait chargé.';
