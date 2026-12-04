# Lome Smart Traffic

Plateforme locale de surveillance du trafic routier de Lomé, construite autour d'un pipeline de données en streaming.

> **Provenance :** réseau routier OpenStreetMap et météo Open-Meteo réels; trafic, capteurs et événements simulés. Aucune mesure publique de trafic à Lomé n'est revendiquée.

## Architecture cible

```mermaid
flowchart LR
    OSM[OpenStreetMap\nréseau réel] --> REF[Référentiels locaux]
    METEO[Open-Meteo\nmétéo réelle] --> K[Kafka KRaft]
    SIM[Simulateur Python\ntrafic simulé] --> K
    K --> N[Apache NiFi\nvalidation et routage]
    N -->|brut| S3[MinIO\ndata lake]
    N -->|nettoyé| PG[PostgreSQL + PostGIS\ndata warehouse]
    N -->|rejets| DLQ[Quarantaine / DLQ]
    PG --> G[Grafana\ndashboards et alertes]
```

## Avancement

- [x] Phase 0 — initialisation et conventions
- [x] Phase 1 — infrastructure Docker Compose
- [x] Phase 2 — référentiels OSM et contrats de données
- [x] Phase 3 — simulateur de trafic
- [ ] Phase 4 — ingestion NiFi et data lake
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
```

`make up` démarre Kafka, NiFi, MinIO, PostgreSQL/PostGIS et Grafana; Kafka UI est optionnel (`make tools`). `make bootstrap` crée les topics et buckets et vérifie PostGIS. La pile utilise le port `localhost:5433` pour PostgreSQL afin d'éviter un conflit fréquent avec une instance locale sur 5432.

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

## Points de vigilance et plan de correction

Les points identifiés lors de la revue de fin de phase 2 sont suivis ici et corrigés dans une phase explicite.

| # | Point de vigilance | Impact | Correction prévue |
|---|---|---|---|
| 1 | `make lint` et `make test` étaient des stubs sans `pyproject.toml`, ruff, pytest ni CI. | Aucune vérification automatique du code. | **Corrigé en phase 3** : `pyproject.toml`, ruff, pytest, `make lint/test/format`, 68 tests. La CI GitHub Actions complète reste en phase 10. |
| 2 | `make` et `sh` absents d'un Windows natif; Docker Desktop doit être démarré. | `make up` échoue sans WSL/Git Bash ni démon Docker. | **Documenté en phase 3** (prérequis ci-dessus); le support Windows natif n'est pas un objectif. |
| 3 | Deux tronçons très courts (51 m et 79 m) et limites à 90 km/h avec vitesse libre plafonnée à 80 km/h. | Agrégats 5 min bruités; incohérence apparente limite/vitesse libre. | **Corrigé en phase 3** : seuil minimum de 200 m dans `build_references.py`; le plafond de vitesse libre à 80 km/h reste une hypothèse documentée. |
| 4 | `data/osm/.gitkeep` vestigial, `.dist/` partiellement ignoré, commentaires `.gitignore` mal encodés. | Bruit dans le dépôt. | **Corrigé en phase 3** : `.gitignore` réécrit, `.dockerignore` ajouté, répertoires vides nettoyés. |
| 5 | Couches d'exécution encore vides (NiFi, entrepôt, dashboards, alertes). | Pas encore de démonstration de bout en bout. | Phases 4 à 9, dans l'ordre du plan de projet. |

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
