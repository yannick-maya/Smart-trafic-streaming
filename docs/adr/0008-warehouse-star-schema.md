# ADR 0008 — Entrepôt PostGIS et modèle en étoile

## Statut
Accepté (phase 5).

## Contexte
La phase 5 doit exposer un entrepôt analytique local, interrogeable par Grafana
et par des contrôles SQL, sans dépendre d'un entrepôt cloud. Les faits
proviennent de deux sources de nature différente (trafic simulé, météo réelle)
et doivent rester traçables jusqu'au dashboard. Le grain métier du trafic est
fixé à 5 minutes par tronçon (docs/kpis.md).

## Décision
- **PostgreSQL + PostGIS** (image déjà en place) avec trois schémas :
  `staging` (atterrissage NiFi, phase 6), `dwh` (modèle analytique), `ops`
  (suivi des migrations, puis monitoring/alertes).
- **Clés naturelles** : `troncon_id`, `capteur_id`, `time_id` (timestamptz UTC
  de début de fenêtre), `event_id` (UUID du contrat Kafka). Elles rendent les
  upserts idempotents et évitent une résolution de surrogate keys lors du
  chargement.
- **Étoile** : `dim_troncon` (LineString EPSG:4326, GiST), `dim_capteur`
  (Point, FK tronçon), `dim_zone` (empreinte), `dim_temps` (grain 5 min,
  attributs pointe/week-end/jour), `dim_meteo` (régime de pluie),
  `dim_evenement_type` ; faits `fact_trafic_5min`, `fact_evenement` +
  `bridge_evenement_troncon`, `fact_meteo_horaire`.
- **Traçabilité** : colonne `data_origin` (`real`/`simulated`) sur toutes les
  dimensions/faits concernés. La météo de démonstration est chargée depuis la
  fixture Open-Meteo réelle, jamais synthétique.
- **Migrations idempotentes** : fichiers `sql/migrations/NNN_*.sql` appliqués une
  fois, enregistrés dans `ops.schema_migration` (nom + SHA-256). Une migration
  modifiée après application est refusée (on ajoute un nouveau fichier). Les vues
  (`sql/views/`) sont recréées à chaque exécution (`CREATE OR REPLACE`).
- **Chargement des dimensions** : `scripts/load_dimensions.py` upserte les CSV de
  `data/reference/` (ordre FK : tronçons → capteurs → zones).
- **Niveau de service** stocké dans le fait (`service_level` + `speed_ratio` +
  `congestion_index`) selon les seuils de `docs/kpis.md`, pour éviter de
  recalculer/dupliquer la règle dans chaque dashboard.

## Conséquences
- Rejeu/rechargement sans doublons (clé naturelle + `ON CONFLICT`).
- Les requêtes « courant » s'appuient sur `idx_fact_trafic_time` et une fenêtre
  relative à `max(time_id)` (déterministe en rejeu, pas dépendant de `now()`).
- Le séquentiel scan sur `dim_troncon` (20 lignes) est attendu et acceptable ;
  l'index GiST sert aux futures jointures spatiales/carte.
- La table de staging reçoit les lignes brutes en phase 6 ; la transformation
  vers `dwh` sera un chargement SQL idempotent séparé.
