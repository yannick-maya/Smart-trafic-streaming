-- Service-level distribution per segment over all loaded windows. Shows how
-- often each segment sits in level A..F, useful to compare axes and periods.

CREATE OR REPLACE VIEW dwh.v_niveau_service_par_troncon AS
SELECT
    t.troncon_id,
    t.axis_name,
    t.highway_class,
    count(f.time_id)                                        AS windows,
    round(avg(f.speed_ratio), 4)                            AS avg_speed_ratio,
    round(avg(f.congestion_index), 4)                       AS avg_congestion_index,
    count(*) FILTER (WHERE f.service_level = 'A')           AS level_a,
    count(*) FILTER (WHERE f.service_level = 'B')           AS level_b,
    count(*) FILTER (WHERE f.service_level = 'C')           AS level_c,
    count(*) FILTER (WHERE f.service_level = 'D')           AS level_d,
    count(*) FILTER (WHERE f.service_level = 'E')           AS level_e,
    count(*) FILTER (WHERE f.service_level = 'F')           AS level_f
FROM dwh.dim_troncon t
LEFT JOIN dwh.fact_trafic_5min f ON f.troncon_id = t.troncon_id
GROUP BY t.troncon_id, t.axis_name, t.highway_class;

COMMENT ON VIEW dwh.v_niveau_service_par_troncon IS
    'Répartition des fenêtres par niveau de service A→F pour chaque tronçon.';
