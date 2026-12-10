# ADR 0011 — Archive du dépôt de contenu NiFi désactivé

## Statut
Accepté (phase 6).

## Contexte

La phase 6 fait transiter les messages validés par NiFi (ingestion, validation,
atterrissage `staging`, écriture MinIO). NiFi conserve par défaut le contenu des
FlowFiles traités dans une archive du dépôt de contenu, pour rejouer la
provenance dans l'interface.

Dans ce déploiement, `docker-compose.yml` monte `content_repository` depuis
`.docker-data/nifi/content`, un *bind mount* Docker Desktop. À la construction de
l'image NiFi et pendant les imports, l'espace libre du disque hôte est
ponctuellement bas ; NiFi calcule la capacité de l'archive au démarrage à partir
de l'espace libre observé à cet instant. Résultat observé lors du smoke test :

```text
Unable to write flowfile content to content repository container default due to
archive file size constraints; waiting for archive cleanup.
```

Les threads de traitement attendent alors le nettoyage de l'archive, les
consommateurs Kafka dépassent `max.poll.interval.ms`, quittent le groupe et le
retard de consommation ne redescend plus. Le pipeline se bloque alors que le
disque dispose de nouveau de plusieurs gigaoctets libres.

## Décision

Désactiver l'archive du dépôt de contenu pour la plateforme locale :

```yaml
NIFI_CONTENT_REPOSITORY_ARCHIVE_ENABLED: "false"
```

NiFi continue d'écrire le contenu des FlowFiles en cours de traitement et de
tenir à jour la provenance (événements, attributs, horodatages) ; seul le
contenu des FlowFiles déjà traités n'est plus conservé pour un rejeu visuel.

## Conséquences

- **Positives** : plus de blocage des écritures lié à la capacité d'archive
  calculée au démarrage ; le smoke test rejoué reste déterministe ; le dépôt de
  contenu ne grossit plus avec les messages déjà traités.
- **Négatives** : dans l'interface NiFi, le contenu d'un événement de provenance
  ancien peut être indisponible. Les attributs et les métadonnées restent
  visibles, ce qui suffit au diagnostic du flux.
- **Limites** : le lag peut toujours monter si le disque hôte est réellement
  plein ou si le montage ralentit fortement ; `docker compose ps` et les journaux
  NiFi restent les premiers points de contrôle (`docs/runbook.md`).
