# ADR 0007 — Flux d'ingestion NiFi, data lake brut et quarantaine

## Contexte

La phase 4 doit brancher les topics Kafka du simulateur (et la météo réelle
Open-Meteo) sur un data lake brut MinIO, avec validation des contrats, routage
des messages invalides vers une DLQ et une zone de quarantaine, et des flux
versionnés réimportables sur une plateforme vierge.

NiFi 2.7.2 expose une API REST complète mais aucune CLI d'import fiable pour
construire un flux complet. Éditer le JSON à la main serait fragile et
impossible à relire en revue. La plateforme locale doit rester reproductible :
`make up && make nifi-import && make sim` doit suffire.

## Décision

1. **Le code est la source de vérité.** `scripts/nifi_import.py` construit le
   process group `lome-smart-traffic` via l'API REST : parameter context,
   services de contrôle, processeurs, connexions, activation et démarrage.
   `scripts/nifi_export.py` produit un instantané JSON dans
   `nifi/flows/lome-smart-traffic.json` pour la revue et le secours. Le JSON
   n'est jamais édité à la main.
2. **Reconstruction idempotente.** Chaque exécution supprime le process group et
   le parameter context gérés, puis les recrée. Un environnement vierge converge
   donc exactement vers la définition du code ; aucun état manuel n'est requis.
3. **Parameter Context, pas de valeur en dur.** Les topics, le bootstrap Kafka
   interne, l'endpoint et les buckets MinIO, la région, les identifiants MinIO et
   l'URL Open-Meteo sont des paramètres. Les deux identifiants MinIO sont marqués
   *sensitive* (NiFi exige que la sensibilité du paramètre corresponde à celle
   de la propriété AWS).
4. **Validation par contrat.** Chaque branche consomme un topic puis passe par
   `ValidateJson` avec le schéma JSON Schema 2020-12 embarqué depuis
   `simulator/schemas/` au moment de la construction. Les schémas ne sont pas
   dupliqués à la main.
5. **Routage.** Relation `valid` : extraction de `event_id` et de l'horodatage,
   puis écriture brute dans `traffic-raw` sous
   `topic=<topic>/date=YYYY-MM-DD/hour=HH/<event_id>.json`. Relations `invalid`
   et `failure` : extraction du payload d'origine, construction d'une enveloppe
   conforme à `traffic.dlq.schema.json` par `AttributesToJSON` (stratégie
   `Escaped` par défaut, qui garantit l'échappement JSON, contrairement à un
   `ReplaceText` dont la sémantique de remplacement regex consomme les
   backslashes), publication sur `traffic.dlq` **et**
   écriture dans `traffic-quarantine` sous
   `topic=<source_topic>/date=…/hour=…/<uuid>.json`.
6. **Partitionnement par heure d'ingestion pour la quarantaine, par horodatage
   métier pour le brut.** Le brut est ainsi rejouable sans doublon d'objet
   (même `event_id` → même clé). La quarantaine conserve chaque rejet.
7. **Météo réelle.** Un `GenerateFlowFile` planifié toutes les 15 minutes
   déclenche `InvokeHTTP` vers Open-Meteo (paramètre `weather.api.url`). La
   réponse est aplatie en attributs (`EvaluateJsonPath`), reconstruite en JSON
   strict par `ReplaceText` (les nombres restent des nombres), marquée
   `data_origin=real`, puis publiée sur `traffic.weather`. Elle emprunte ensuite
   la branche de validation/stockage commune. En cas d'échec HTTP, les relations
   d'erreur vont vers `LogAttribute` en niveau *error* : aucun repli silencieux
   vers de la météo synthétique.
8. **Back-pressure et erreurs.** Les connexions utilisent les seuils NiFi par
   défaut (10 000 objets / 1 GB). Les échecs d'écriture S3 et de publication
   Kafka sont journalisés par `log-errors`; ils ne sont pas auto-terminés
   silencieusement.

## Conséquences

- **Positives** : flux revuable, diffable et reproductible ; aucun secret dans
  le JSON exporté ; une seule commande reconstruit tout ; les schémas restent
  alignés sur le simulateur.
- **Négatives** : la reconstruction détruit les files et l'état du process group
  à chaque `make nifi-import` (acceptable en local, à ne pas utiliser en
  production) ; l'export JSON n'est pas le mécanisme d'import principal ; la
  météo live peut prendre jusqu'à 15 minutes avant la première publication
  planifiée (l'import déclenche toutefois un premier appel immédiat).
- **Limites** : `ValidateJson` valide la structure mais pas la fraîcheur ni les
  doublons ; ces contrôles arrivent aux phases 6 et 7. Les échecs définitifs de
  `PublishKafka`/`PutS3Object` sont journalisés mais ne sont pas rejoués
  automatiquement.
