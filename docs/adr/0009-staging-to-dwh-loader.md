# ADR 0009 — Chargement staging → entrepôt par fonction SQL ensembliste

## Statut
Accepté (phase 6).

## Contexte

La phase 6 doit transformer les messages validés en faits du modèle en étoile :
normalisation des types et du fuseau, déduplication, jointure avec les
référentiels, agrégation par fenêtre de 5 minutes, puis chargement dans
`staging` et `dwh`. NiFi assure l'ingestion, la validation et l'atterrissage ;
il reste à décider **où** calculer l'agrégation et les upserts.

Un flux `PutDatabaseRecord` traite un enregistrement à la fois. Il sait écrire
une ligne de staging, mais pas :

- agréger plusieurs capteurs d'un même tronçon sur une fenêtre ;
- combiner un message de débit et un message de vitesse arrivés séparément ;
- recalculer une fenêtre déjà chargée lorsqu'une donnée tardive la corrige ;
- mettre à jour plusieurs tables (`dim_temps`, fait, pont) dans la même
  transaction.

Ces opérations sont naturellement ensemblistes et doivent rester atomiques et
idempotentes. Les exprimer avec des processeurs NiFi (SplitRecord, RouteOnAttribute,
UpdateAttribute, etc.) produirait un flux difficile à relire et à tester, pour un
résultat déjà disponible en SQL.

## Décision

1. **NiFi fait l'ingestion, la validation, la déduplication et l'atterrissage.**
   Chaque branche (`flow`, `speed`, `events`, `weather`) écrit les messages
   validés dans `staging.*`. Les branches `flow`, `speed` et `weather` utilisent
   `PutDatabaseRecord` en mode `UPSERT`, clé de mise à jour `event_id`. La branche
   `events` utilise `PutSQL` paramétré : le lecteur d'enregistrements produit un
   `Object[]` Java que le pilote JDBC ne sait pas encoder en `text[]` sans type
   explicite, alors qu'un littéral de tableau PostgreSQL (`{...}`) construit
   depuis l'attribut JSON validé passe par un cast `?::text[]` explicite. La clé
   primaire `event_id` du staging et l'upsert rendent le rejeu d'une même graine
   totalement idempotent dans les deux cas.
2. **Une fonction SQL par pipeline porte l'agrégation et l'upsert vers `dwh`.**
   `sql/migrations/006_staging_to_dwh.sql` définit :
   - `dwh.load_traffic_5min(interval)` : agrège `staging.sensor_flow` et
     `staging.sensor_speed` par tronçon et fenêtre de 5 minutes, joint
     `dim_troncon` pour le ratio vitesse / vitesse libre, classe le niveau de
     service avec `ops.kpi_threshold`, puis upserte `fact_trafic_5min` ;
   - `dwh.load_events(interval)` : upsert `fact_evenement` et remplace le pont
     `bridge_evenement_troncon` à partir de `affected_troncon_ids` (`text[]`) ;
   - `dwh.load_weather_hourly(interval)` : agrège la météo à l'heure, résout
     `dim_meteo` et upserte `fact_meteo_horaire` ;
   - `dwh.load_all(interval)` : appelle les trois loaders dans une transaction.
3. **NiFi déclenche le chargement, il ne le calcule pas.** Un processeur
   `ExecuteSQL` planifié toutes les minutes exécute
   `SELECT pipeline, rows_loaded FROM dwh.load_all(interval '6 hours')`. Un échec
   part vers `log-errors`. `make dwh-load` (`scripts/dwh_load.py`) exécute la même
   fonction pour les tests, le rattrapage manuel et le smoke test.
4. **Fenêtre de tolérance et curseur.** Chaque loader conserve dans
   `ops.etl_watermark` le dernier `ingested_at` traité. Un passage ne recalcule
   que les fenêtres touchées par des lignes ingérées depuis le curseur, élargies
   d'un `lookback` configurable (6 h par défaut). Les données tardives dans cette
   fenêtre corrigent donc les faits par upsert ; au-delà, un chargement manuel
   avec un `--lookback` plus large reste possible.
5. **Les doublons exacts n'avancent pas le curseur.** Le trigger
   `ops.touch_ingested_at()` compare le payload métier (`to_jsonb(NEW) -
   'ingested_at'`) : une réécriture identique conserve `ingested_at`, donc le
   loader ne recalcule pas la fenêtre. Une correction réelle avance le curseur.
6. **Grain temporel explicite.** Les messages portent `observed_at` = **fin** de
   fenêtre (contrat du simulateur) ; `fact_trafic_5min.time_id` = **début** de
   fenêtre. La conversion est faite une seule fois, dans le loader :
   `date_bin('5 minutes', observed_at, …) - interval '5 minutes'`.
7. **Seuils de niveau de service en configuration.** `ops.kpi_threshold`
   contient les bornes A–F (0,85 / 0,67 / 0,50 / 0,40 / 0,30), alignées sur
   `docs/kpis.md`. Le loader et les vues lisent la même table ; un changement de
   seuil ne demande pas de redéploiement.

## Conséquences

- **Positives** : une seule transaction par pipeline ; rejeu, données tardives et
  doublons convergent vers le même état ; la logique est testable en SQL pur
  (`make migrate && make dwh-load`) sans dépendre de NiFi ; le flux NiFi reste
  simple et lisible.
- **Négatives** : la logique métier vit dans une fonction PL/pgSQL, moins
  visible qu'un flux graphique ; toute évolution du grain ou des règles demande
  une nouvelle migration.
- **Limites** : le loader est planifié à la minute, donc la latence de bout en
  bout est au plus d'environ une minute après l'atterrissage. Le `lookback` doit
  être supérieur au retard maximal accepté ; une donnée plus ancienne exige un
  rechargement explicite.
