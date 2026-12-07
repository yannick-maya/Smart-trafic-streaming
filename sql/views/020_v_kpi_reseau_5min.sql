-- Network-wide KPIs aggregated per 5-minute window. Used by the "current
-- traffic" dashboard panels (speed, flow, occupancy, count of E/F segments).

CREATE OR REPLACE VIEW dwh.v_kpi_reseau_5min AS
SELECT
    f.time_id,
    count(*)                                                  AS troncon_count,
    sum(f.flow_veh_5min)                                      AS total_flow_veh_5min,
    round(avg(f.avg_speed_kmh), 2)                            AS avg_speed_kmh,
    round(avg(f.occupancy_rate), 4)                           AS avg_occupancy_rate,
    round(avg(f.speed_ratio), 4)                              AS avg_speed_ratio,
    round(avg(f.congestion_index), 4)                         AS avg_congestion_index,
    count(*) FILTER (WHERE f.service_level IN ('E', 'F'))     AS troncons_ef,
    count(*) FILTER (WHERE f.service_level = 'F')             AS troncons_f,
    max(f.data_origin)                                        AS data_origin
FROM dwh.fact_trafic_5min f
GROUP BY f.time_id;

COMMENT ON VIEW dwh.v_kpi_reseau_5min IS
    'Agrégats réseau par fenêtre de 5 min : débit total, vitesse/vitesse libre moyens, nombre de tronçons E/F.';
