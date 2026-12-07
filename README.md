# Lome Smart Traffic

Plateforme locale de surveillance du trafic routier de Lomé, construite autour d'un pipeline de données en streaming.

> **Provenance :** réseau routier OpenStreetMap et météo Open-Meteo réels; trafic, capteurs et événements simulés. Aucune mesure publique de trafic à Lomé n'est revendiquée.

## Architecture cible

```mermaid
flowchart LR
    OSM[OpenStreetMap\nréseau réel] --> REF[Référentiels locaux]
    SIM[Simulateur Python\ntrafic simulé] --> K[Kafka KRaft]
    METEO[Open-Meteo\nmétéo réelle] -->|InvokeHTTP toutes les 15 min| N[Apache NiFi\nvalidation et routage]
    K --> N
    N -->|traffic.weather réel| K
    N -->|brut partitionné| S3[MinIO\ndata lake]
    N -->|rejets + raison| DLQ[traffic.dlq + quarantaine MinIO]
    N -.->|phase 6| PG[PostgreSQL + PostGIS\ndata warehouse]
    PG --> G[Grafana\ndashboards et alertes]
```

## Avancement

- [x] Phase 0 — initialisation et conventions
- [x] Phase 1 — infrastructure Docker Compose
- [x] Phase 2 — référentiels OSM et contrats de données
- [x] Phase 3 — simulateur de trafic
- [x] Phase 4 — ingestion NiFi et data lake
- [ ] Phase 5 — entrepôt PostGIS
- [ ] Phase 6 — transformation et chargement
- [ ] Phase 7 — qualité et observabilité
- [ ] Phase 8 — alertes
- [ ] Phase 9 — dashboards Grafana
- [ ] Phase 10 — tests, CI et durcissement
- [ ] Phase 11 — documentation portfolio
- [ ] Phase 12 — release

## Prérequis et démarrage

Installation requise :

- **Docker Desktop en cours d'exécution** avec Compose v2 (le démon doit être démarré, pas seulement installé).
- **Git**.
- **GNU Make** et un shell POSIX `sh`. Sous Windows, le plus simple est d'utiliser **WSL 2** ou **Git Bash** : `make` et `sh` ne sont pas fournis par une installation Windows native.
- **Python 3.11+** (le développement de la phase 3 utilise 3.14) pour lancer le simulateur et les tests hors Docker.

Toutes les données persistantes de ce projet sont stockées sous `.docker-data/` dans le checkout, donc sur le disque D: pour ce dépôt.

```sh
cp .env.example .env
make up
make bootstrap
make nifi-import
```

`make up` démarre Kafka, NiFi, MinIO, PostgreSQL/PostGIS et Grafana; Kafka UI est optionnel (`make tools`). `make bootstrap` crée les topics et buckets et vérifie PostGIS. `make nifi-import` construit et démarre le flux d'ingestion NiFi (idempotent). La pile utilise le port `localhost:5433` pour PostgreSQL afin d'éviter un conflit fréquent avec une instance locale sur 5432.

| Service | URL locale | Identifiants |
|---|---|---|
| NiFi | https://localhost:8443/nifi | valeurs `NIFI_USERNAME` / `NIFI_PASSWORD` de `.env` |
| MinIO API | http://localhost:9000 | valeurs MinIO de `.env` |
| MinIO Console | http://localhost:9001 | valeurs MinIO de `.env` |
| Grafana | http://localhost:3000 | valeurs Grafana de `.env` |
| Kafka UI | http://localhost:8080 | sans authentification, lancer `make tools` |
| Kafka | localhost:9092 | accès local de développement |
| PostgreSQL | localhost:5433 | valeurs PostgreSQL de `.env` |

## Simulateur de trafic

Le simulateur produit le trafic **simulé** et les événements, à raison d'une fenêtre de 5 minutes par tranche. Il lit les référentiels OSM commités et la météo réelle (topic `traffic.weather` ou fixture Open-Meteo) pour moduler les vitesses. Il ne invente jamais de météo par défaut.

```sh
make install                       # paquet editable + outils de développement
make sim-local ARGS="--sink stdout --duration 10m"
make sim                           # via Docker, profil Compose "sim"
make sim-replay                    # rejoue la journée réelle du 2026-11-16 (pluie)
python -m simulator --help         # toutes les options
```

Options principales :

```sh
python -m simulator --mode live|replay --seed 42 --speed 60 --duration 30m \
  --weather-source kafka|fixture|none --force-rain --sink kafka|file|stdout \
  --anomalies demo --start-at 2026-11-16T06:00:00Z
```

- `--speed 60` accélère le temps : une minute simulée par seconde réelle.
- `--seed` fixe la reproductibilité : à graine, `start_at` et configuration identiques, les messages et `event_id` sont identiques.
- `--weather-source kafka` (défaut) consomme la météo réelle; en l'absence de message, aucune pluie n'est appliquée et l'absence est journalisée. `fixture` utilise le JSON Open-Meteo commité; `none` désactive la météo.
- `--force-rain` est réservé aux démonstrations : chaque échantillon produit porte `data_origin=simulated`.
- `--anomalies demo` injecte des défauts contrôlés (doublons, hors plage, champ manquant, JSON invalide, message tardif, capteurs muets) pour tester la quarantaine et la qualité aux phases suivantes.

Les tests et le lint s'exécutent hors réseau :

```sh
make lint
make test
```

## Entrepôt PostGIS (phase 5)

Le modèle analytique est versionné dans `sql/migrations/` (schémas `staging`, `dwh`, `ops`) et appliqué de façon idempotente. Les dimensions sont chargées depuis les référentiels CSV commités ; les faits portent `data_origin` (`real`/`simulated`).

```sh
make migrate      # migrations + vues KPI + dimensions de référence
make db-seed      # trafic simulé (7 jours) + météo réelle (fixture Open-Meteo 2026-11-16)
make explain      # EXPLAIN (ANALYZE, BUFFERS) sur les vues KPI principales
```

Vues KPI (`sql/views/`) : `v_kpi_trafic_courant` (dernier état par tronçon, fenêtre relative au dernier fait chargé), `v_kpi_reseau_5min`, `v_niveau_service_par_troncon`, `v_impact_pluie` (pluie réelle vs vitesse), `v_top_congestion`. Le jeu de démonstration n'injecte aucune météo synthétique : la pluie provient de la fixture Open-Meteo réelle.

## Ingestion NiFi et data lake

Le flux est **généré par le code** (`scripts/nifi_import.py`) et versionné sous forme d'instantané JSON (`nifi/flows/lome-smart-traffic.json`, produit par `make nifi-export`). Le JSON n'est pas édité à la main : le code reste la source de vérité.

```sh
make nifi-import       # reconstruit et démarre le flux (idempotent, quelques minutes)
make nifi-export       # fige l'état courant dans nifi/flows/
make weather-backfill ARGS="--start 2026-11-16 --output file"
make weather-backfill ARGS="--start 2026-11-16 --output kafka"
```

- **Topics consommés** : `traffic.sensor.flow`, `traffic.sensor.speed`, `traffic.events`, `traffic.weather`.
- **Validation** : chaque message est validé contre le JSON Schema de `simulator/schemas/` (draft 2020-12). La météo est d'abord récupérée par `InvokeHTTP` toutes les 15 minutes, normalisée puis publiée sur `traffic.weather` avec `data_origin=real`; elle emprunte ensuite la même validation.
- **Data lake brut** : `s3://traffic-raw/topic=<topic>/date=YYYY-MM-DD/hour=HH/<event_id>.json`, partitionné par horodatage métier. Un rejeu avec le même `event_id` écrase le même objet.
- **Rejets** : enveloppe conforme à `traffic.dlq.schema.json` publiée sur `traffic.dlq` **et** stockée dans `s3://traffic-quarantine/topic=<source>/date=…/hour=…/<uuid>.json`, avec `error_code`, `error_message` et `raw_payload`.
- **Parameter Context** : topics, bootstrap Kafka interne, endpoint/buckets/région MinIO, identifiants (marqués *sensitive*) et URL Open-Meteo. Aucune valeur d'environnement n'est codée en dur dans le flux.
- **Météo indisponible** : les relations d'erreur d'`InvokeHTTP` sont journalisées au niveau *error* par `log-errors`; aucun repli silencieux vers une météo synthétique.
- **Reconstruction** : `make nifi-import` vide les files et l'état du process group géré avant de le recréer. C'est voulu en local; en production, on importerait l'instantané JSON et on migrerait le flux. Voir l'[ADR 0007](docs/adr/0007-nifi-ingestion-lake.md).

L'archive Open-Meteo utilisée par `weather-backfill` est mise en cache sous `data/cache/weather/` (ignoré par Git). Les tests n'appellent aucune API externe.

Vérification manuelle après `make sim` (profil `sim` ou simulateur local) :

```sh
docker compose exec -T minio mc ls -r local/traffic-raw
docker compose exec -T minio mc ls -r local/traffic-quarantine
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic traffic.dlq --max-messages 3
```

## Points de vigilance et plan de correction

Les points identifiés lors de la revue de fin de phase 2 sont suivis ici et corrigés dans une phase explicite.

| # | Point de vigilance | Impact | Correction prévue |
|---|---|---|---|
| 1 | `make lint` et `make test` étaient des stubs sans `pyproject.toml`, ruff, pytest ni CI. | Aucune vérification automatique du code. | **Corrigé en phase 3** : `pyproject.toml`, ruff, pytest, `make lint/test/format`, 73 tests. La CI GitHub Actions complète reste en phase 10. |
| 2 | `make` et `sh` absents d'un Windows natif; Docker Desktop doit être démarré. | `make up` échoue sans WSL/Git Bash ni démon Docker. | **Documenté en phase 3** (prérequis ci-dessus); le support Windows natif n'est pas un objectif. |
| 3 | Deux tronçons très courts (51 m et 79 m) et limites à 90 km/h avec vitesse libre plafonnée à 80 km/h. | Agrégats 5 min bruités; incohérence apparente limite/vitesse libre. | **Corrigé en phase 3** : seuil minimum de 200 m dans `build_references.py`; le plafond de vitesse libre à 80 km/h reste une hypothèse documentée. |
| 4 | `data/osm/.gitkeep` vestigial, `.dist/` partiellement ignoré, commentaires `.gitignore` mal encodés. | Bruit dans le dépôt. | **Corrigé en phase 3** : `.gitignore` réécrit, `.dockerignore` ajouté, répertoires vides nettoyés. |
| 5 | Couches d'exécution encore vides (NiFi, entrepôt, dashboards, alertes). | Pas encore de démonstration de bout en bout. | **Corrigé en phase 4 pour NiFi** : flux d'ingestion, data lake brut, DLQ et quarantaine, météo réelle. Entrepôt, dashboards et alertes : phases 5 à 9. |

## Données et licences

Le snapshot routier OSM est attribué « © OpenStreetMap contributors (ODbL) ». Les limites d'extraction, date, emprise et hypothèses figurent dans [les sources de données](docs/data-sources.md). La météo réelle utilise Open-Meteo; une journée réelle est commitée comme fixture, et ses conditions non commerciales et quotas sont documentés dans la même page. Les capteurs, mesures de trafic et événements sont toujours fictifs et portent `data_origin=simulated`.

Les référentiels se régénèrent hors réseau depuis le snapshot commité avec `make references`. Pour renouveler le snapshot, `make osm-fetch` lance une requête ponctuelle à Overpass; les tests n'appellent aucune API externe.

Voir le [dictionnaire de données](docs/data-dictionary.md), les [définitions des KPIs](docs/kpis.md) et les [sources, licences et limites](docs/data-sources.md).

## Structure

- `data/reference/osm/` : snapshot OSM réduit, versionné
- `data/reference/` : tronçons, capteurs et zones dérivés
- `data/fixtures/weather/` : météo Open-Meteo réelle commitée pour les tests et le replay
- `simulator/` : paquet Python du simulateur (CLI, modèle, météo, événements, anomalies, sinks)
- `simulator/schemas/` : contrats JSON Schema des topics Kafka
- `scripts/` : extraction OSM et génération hors ligne des référentiels
- `docs/` : architecture, sources, dictionnaire, KPIs et ADR

## Conventions

- Documentation en français; code, identifiants et commits en anglais.
- Commits Conventional Commits; une phase est livrée et poussée avant la suivante.
- Aucun secret, volume Docker ou donnée générée ne doit être versionné.
