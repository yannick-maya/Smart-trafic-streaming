# Dictionnaire de données

Les identifiants et noms de colonnes sont en anglais pour rester stables dans le code. Les CSV sont encodés en UTF-8, séparés par des virgules, avec une ligne d'en-tête.

## Référentiels

### `troncons.csv`

| Colonne | Type / unité | Description |
|---|---|---|
| `troncon_id` | texte | Clé stable `osm-way-<id>`; clé référencée par les capteurs. |
| `osm_way_ids` | texte | Identifiant OSM source; plusieurs IDs pourront être séparés par `;`. |
| `axis_name` | texte | `name`, puis `ref`, puis libellé OSM explicite si absent. |
| `highway_class` | enum | `trunk`, `primary`, `secondary` ou `tertiary`. |
| `lanes` | entier ou vide | Première valeur numérique du tag `lanes`. |
| `length_m` | décimal, mètres | Longueur de la polyligne calculée par somme de distances haversine. |
| `speed_limit_kmh` | décimal, km/h | Tag `maxspeed` converti si disponible; sinon valeur de démonstration par classe. |
| `free_flow_speed_kmh` | décimal, km/h | Estimation égale à 90 % de `speed_limit_kmh`, plafonnée à 80 km/h. |
| `geometry_wkt` | WKT `LINESTRING`, EPSG:4326 | Géométrie OSM; ordre des coordonnées WKT longitude puis latitude. |
| `data_origin` | `real` | Géométrie et attributs issus d'OpenStreetMap; vitesses limites manquantes sont des estimations et sont documentées. |

### `capteurs.csv`

| Colonne | Type / unité | Description |
|---|---|---|
| `capteur_id` | texte | Identifiant reproductible dérivé du way OSM et de la position. |
| `troncon_id` | texte, FK | Tronçon OSM auquel le capteur fictif est rattaché. |
| `sensor_type` | enum | `flow_speed`; mesure de démonstration débit/vitesse. |
| `latitude`, `longitude` | décimal, degrés | Positions interpolées à un tiers et deux tiers de la polyligne. |
| `data_origin` | `simulated` | Le capteur et ses mesures sont fictifs. |

### `zones.csv`

| Colonne | Type / unité | Description |
|---|---|---|
| `zone_id` | texte | Clé stable : `centre-ville`, `port`, `aeroport`, `marche`, `aflao`, `peripherie`. |
| `zone_name`, `zone_type` | texte | Libellé et catégorie analytique. |
| `latitude`, `longitude` | décimal, degrés | Centre OSM si trouvé, sinon centre conventionnel décrit dans `data-sources.md`. |
| `footprint_wkt` | WKT `POLYGON`, EPSG:4326 | Carré analytique centré sur le point de référence. |
| `footprint_method` | texte | `analytical_buffer_720m`; empreinte de démonstration, non administrative. |
| `data_origin` | `real` ou `simulated` | `real` si le centre vient d'un objet OSM; `simulated` pour les centres conventionnels. |
| `source_osm_id` | texte | `type/id` OSM, ou `documented-footprint` si le centre est conventionnel. |

## Messages Kafka

Chaque contrat est un JSON Schema Draft 2020-12 autonome dans `simulator/schemas/`. Les dates de messages sont des horodatages ISO 8601 UTC; les champs `data_origin` séparent les données observées des scénarios simulés.

| Topic | Grain | Champs métier |
|---|---|---|
| `traffic.sensor.flow` | capteur × fenêtre de 5 min | `vehicle_count_5min` (véhicules), `two_wheeler_share` (ratio 0–1). Origine `simulated`. |
| `traffic.sensor.speed` | capteur × fenêtre de 5 min | `average_speed_kmh` (km/h), `occupancy_rate` (ratio 0–1), `service_level` (A–F). Origine `simulated`. |
| `traffic.weather` | lieu × heure de valeur météo | température (°C), humidité (%), précipitations (mm), vent (km/h), visibilité (m, optionnelle). Origine `real`, sauf scénario `--force-rain` explicitement `simulated`; Forecast et réanalyse ne sont pas des mesures de station à Lomé. |
| `traffic.events` | événement simulé | type, début/fin UTC, tronçons affectés, sévérité de 1 à 5. Origine `simulated`. |
| `traffic.dlq` | message rejeté | topic source, code/raison, payload brut textuel, provenance propagée du message source. |

Tous les contrats détaillent champs requis, types, unités, énumérations, contraintes et exemples directement dans le schéma JSON.

## Simulateur

- Une fenêtre dure 5 minutes; `observed_at` porte la **fin** de fenêtre (par exemple une fenêtre 07:00–07:05 est datée `07:05:00Z`).
- Chaque capteur produit un message `traffic.sensor.flow` et un message `traffic.sensor.speed` par fenêtre. Deux capteurs fictifs sont placés par tronçon.
- Les événements sont émis sur `traffic.events` au début de la fenêtre où ils démarrent; leurs impacts s'appliquent aux fenêtres suivantes jusqu'à `ends_at`.
- `traffic.weather` n'est émis par le simulateur que sous `--force-rain`, pour rendre explicite une pluie synthétique. En fonctionnement normal, la météo réelle est lue depuis Kafka ou la fixture et n'est pas réémise.
- Les identifiants `event_id` sont des UUID v5 déterministes dérivés de la graine, du topic, de la clé et de `observed_at`. Rejouer la même graine avec le même `start_at` reproduit les mêmes identifiants.
- Les anomalies de test (doublons, valeurs hors plage, champ manquant, JSON invalide, retard, capteurs muets) ne changent pas les contrats : elles produisent volontairement des messages non conformes, rejetés par NiFi vers `traffic.dlq` et `traffic-quarantine`.

## Data lake brut (MinIO)

Le flux NiFi valide chaque message contre le schéma du topic avant de l'écrire. Les objets valides sont partitionnés par **horodatage métier** (`observed_at`, ou `started_at` pour les événements) et non par heure d'ingestion :

```
s3://traffic-raw/topic=<topic>/date=YYYY-MM-DD/hour=HH/<event_id>.json
```

- Le nom d'objet est l'`event_id` du message : un rejeu avec la même graine écrase le même objet au lieu de créer un doublon.
- La météo brute, récupérée par NiFi toutes les 15 minutes, utilise `observed_at` nettoyé comme nom d'objet (`2026-12-05T011500Z.json`) : deux appels qui observent la même heure ne produisent qu'un seul objet.
- Les rejets sont écrits dans un bucket distinct, partitionné par heure de rejet :

```
s3://traffic-quarantine/topic=<source_topic>/date=YYYY-MM-DD/hour=HH/<uuid>.json
```

Chaque objet de quarantaine a la forme du contrat `traffic.dlq` : `rejected_at`, `source_topic`, `error_code` (`invalid_json` ou `schema_validation`), `error_message` (détail du validateur ou erreur de parsing), `raw_payload` (texte d'origine) et `data_origin` propagé.

## Entrepôt (phase 5)

Les migrations SQL versionnées (`sql/migrations/001_*.sql` à `006_*.sql`) créent les schémas `staging`, `dwh` et `ops`, puis le schéma en étoile :

- **Dimensions** : `dwh.dim_troncon` (géométrie PostGIS `LineString,4326`, index GiST), `dwh.dim_capteur` (point fictif, FK vers tronçon), `dwh.dim_zone` (empreinte), `dwh.dim_temps` (grain 5 minutes, attributs `is_peak_am/pm`, `is_weekend`, `is_daytime`), `dwh.dim_meteo` (régime de pluie : sec/faible/modérée/forte) et `dwh.dim_evenement_type`.
- **Faits** : `dwh.fact_trafic_5min` (grain `troncon_id × time_id`, débit, vitesse moyenne, occupation, part deux-roues, ratio vitesse libre, indice de congestion, niveau de service A–F, `data_origin`), `dwh.fact_evenement` + `dwh.bridge_evenement_troncon`, `dwh.fact_meteo_horaire` (mesure horaire réelle, `is_rain`, FK vers `dim_meteo`).
- **Staging** : tables `staging.sensor_flow/sensor_speed/weather/events` mirroring des contrats Kafka pour l'atterrissage NiFi. Les trois premières sont écrites par `PutDatabaseRecord` en `UPSERT` sur `event_id` (clé primaire) ; la branche événements utilise un `PutSQL` paramétré avec cast `?::text[]`, le lecteur d'enregistrements ne sachant pas lier un tableau Java à `text[]`. Dans les deux cas, rejouer un message met à jour la même ligne au lieu d'en créer une seconde, et un trigger conserve `ingested_at` quand le payload métier est identique.
- **Origine des données** : les dimensions géographiques (`dim_troncon`, `dim_capteur`, `dim_zone`) et tous les faits portent `data_origin` (`real`/`simulated`). Les tables de référence techniques (`dim_temps`, `dim_meteo`, `dim_evenement_type`, `bridge_evenement_troncon`) n'en ont pas : elles décrivent des conventions ou des associations, pas des observations. La météo chargée par le seed de démonstration provient de la fixture Open-Meteo réelle (2026-11-16, 24 heures).

L'application est idempotente (`CREATE ... IF NOT EXISTS`, `ON CONFLICT ... DO UPDATE`, suivi des migrations dans `ops.schema_migration` avec somme SHA-256 ; une migration déjà appliquée n'est pas rejouée, une migration modifiée après coup est refusée) :

```sh
make migrate      # schémas + vues + dimensions de référence
make db-seed      # jeu de démonstration (trafic simulé 7 j, météo réelle 24 h)
make explain      # plans EXPLAIN (ANALYZE, BUFFERS) des vues KPI
```

## Chargement staging → entrepôt (phase 6)

Le passage du staging au modèle en étoile est une fonction SQL ensembliste par
pipeline, appelée toutes les minutes par NiFi (`ExecuteSQL`) et par
`make dwh-load` :

| Fonction | Source | Cible | Grain |
|---|---|---|---|
| `dwh.load_traffic_5min(interval)` | `staging.sensor_flow`, `staging.sensor_speed` | `dwh.fact_trafic_5min` | tronçon × début de fenêtre 5 min |
| `dwh.load_events(interval)` | `staging.events` | `dwh.fact_evenement`, `dwh.bridge_evenement_troncon` | événement × tronçon affecté |
| `dwh.load_weather_hourly(interval)` | `staging.weather` | `dwh.fact_meteo_horaire` | heure × lieu |
| `dwh.load_all(interval)` | les trois ci-dessus | — | transaction unique |

- **Horodatage** : `observed_at` dans les messages est la **fin** de la fenêtre
  de 5 minutes ; `dwh.fact_trafic_5min.time_id` est son **début**. La conversion
  (`date_bin(...) - interval '5 minutes'`) n'a lieu qu'une fois, dans le loader.
- **Doublons** : faits et événements sont upsertés sur leur clé naturelle
  (`troncon_id + time_id`, `event_id`). Rejouer une graine ne crée aucun doublon.
- **Données tardives** : `ops.etl_watermark` mémorise le dernier `ingested_at`
  traité par pipeline. Chaque passage recalcule les fenêtres touchées depuis ce
  curseur, élargies d'un `lookback` (6 h par défaut, paramétrable). Une donnée
  tardive dans cette tolérance corrige le fait par upsert ; au-delà, exécuter
  `make dwh-load ARGS="--lookback '48 hours'"` pour forcer un recalcul.
- **Audit** : `ops.etl_run` enregistre chaque passage (pipeline, début, fin,
  lignes chargées, statut). `ops.kpi_threshold` porte les seuils A–F utilisés
  par le classement du niveau de service.
