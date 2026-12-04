# ADR 0005 — Conception du simulateur de trafic

- Statut : accepté
- Date : 2026-12-04

## Contexte

Le projet doit produire un flux de trafic crédible à Lomé sans prétendre à des mesures réelles. Le simulateur alimente Kafka en messages conformes aux contrats de la phase 2, doit être reproductible pour les tests et les démonstrations, et doit rester honnête sur la provenance des données : réseau OSM et météo Open-Meteo réels, trafic et événements simulés.

Il faut aussi pouvoir démontrer le pipeline en rejouant une journée passée avec une météo réelle, tout en injectant des défauts contrôlés pour valider la quarantaine et les contrôles qualité des phases suivantes.

## Décision

- **Paquet Python installé** : `simulator/` est un paquet exécutable via `python -m simulator` (entrée `simulator.cli:main`). La configuration est résolue par ordre de priorité : valeurs par défaut, fichier YAML `--config`, variables `SIM_*`/`KAFKA_BOOTSTRAP_SERVERS`, puis arguments de ligne de commande. Toutes les valeurs sont validées avant le démarrage.
- **Grain de 5 minutes** : le simulateur produit une fenêtre par tranche de 5 minutes. `observed_at` est la **fin** de fenêtre, cohérent avec les exemples de contrats et le futur entrepôt. Lomé restant à UTC+00:00 toute l'année, l'heure UTC est l'heure locale.
- **Déterminisme** : chaque message dérive d'un générateur pseudo-aléatoire stable construit avec `blake2b(seed | identifiant | fenêtre)`. Deux exécutions avec la même graine produisent exactement les mêmes payloads et les mêmes `event_id` (UUID v5), ce qui rend les replays et les tests fiables.
- **Modèle de trafic** : courbe de demande horaire avec pointes 7 h–9 h et 17 h–19 h 30, creux nocturne, facteurs week-end, poids stable par tronçon, relation vitesse/débit de type BPR (`speed = free_flow / (1 + 0.9 (v/c)^4)`), pénalité de pluie sur la vitesse et la capacité, part de deux-roues variable. Les seuils de niveau de service A–F sont configurables et alignés sur `docs/kpis.md`.
- **Événements** : accidents, travaux, marchés et cortèges ont une durée, une sévérité et un tronçon principal; l'impact sur la vitesse et la demande décroît sur les tronçons voisins (graphe d'adjacence par nom d'axe et proximité des extrémités, tolérance 150 m).
- **Météo** : jamais générée par défaut. Trois sources sont disponibles : `kafka` (consommation de `traffic.weather`, absence journalisée et non remplacée), `fixture` (JSON Open-Meteo réel commité) et `none`. `--force-rain` enveloppe la source choisie et marque explicitement les échantillons `data_origin=simulated`.
- **Anomalies contrôlées** : doublons, valeurs hors plage, champ requis manquant, JSON tronqué, message retardé et capteurs muets sont injectés selon des taux par message ou un préréglage `demo`. L'injection est déterministe et journalisée pour que les tests de détection des phases 7 et 8 soient reproductibles.
- **Sorties** : `kafka` (producteur `confluent-kafka` avec `acks=all`, idempotence, retries, clé `troncon_id` et flush à l'arrêt), `file` (NDJSON par topic) ou `stdout`. Chaque payload est validé contre son JSON Schema avant émission; les 5 contrats sont embarqués dans le paquet.
- **Conteneurisation** : image `python:3.14.7-slim` avec utilisateur non-root, exposée comme service Compose sous le profil `sim`. Les référentiels et fixtures sont montés en lecture seule.

## Conséquences

- Un clone peut lancer la démonstration locale sans Kafka (`make sim-local ARGS="--sink stdout"`) ou dans Docker (`make sim`).
- La reproductibilité par graine est garantie au niveau des messages, pas de l'horloge murale : `start_at` doit être fixé pour comparer deux exécutions en mode replay.
- Le modèle reste volontairement simple et documenté. Ce n'est ni une microsimulation de carrefours ni un calibrage sur des comptages réels, qui n'existent pas publiquement pour Lomé.
- Les taux d'anomalies et le préréglage `demo` sont des outils de test; ils ne doivent pas être activés dans une démonstration présentée comme representative du fonctionnement nominal.
