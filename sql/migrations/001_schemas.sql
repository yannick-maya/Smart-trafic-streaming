-- 001 — Extensions and analytical schemas.
--
-- staging : landing tables fed by NiFi (phase 6) before dimensional loading.
-- dwh     : star schema (dimensions and facts) queried by Grafana and KPIs.
-- ops     : migration bookkeeping, pipeline monitoring and alerts (later phases).
--
-- The script is idempotent: it can be replayed on an existing database.

CREATE EXTENSION IF NOT EXISTS postgis;

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS ops;

COMMENT ON SCHEMA staging IS 'Données d''atterrissage issues de NiFi, avant transformation.';
COMMENT ON SCHEMA dwh IS 'Schéma en étoile (dimensions et faits) exposé aux KPIs et à Grafana.';
COMMENT ON SCHEMA ops IS 'Suivi des migrations, de la qualité et des alertes du pipeline.';
