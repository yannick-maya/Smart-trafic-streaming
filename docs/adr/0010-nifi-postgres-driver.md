# ADR 0010 — Image NiFi personnalisée avec pilote PostgreSQL épinglé

## Statut
Accepté (phase 6).

## Contexte

La phase 6 branche NiFi sur PostgreSQL/PostGIS via un service
`DBCPConnectionPool` (`PutDatabaseRecord`, `ExecuteSQL`). NiFi 2.7.2 ne livre pas
de pilote JDBC PostgreSQL dans `/opt/nifi/nifi-current/lib` : sans pilote, le
service de pool reste invalide et aucun flux ne peut écrire dans `staging`.

Plusieurs options existent :

1. installer le pilote à la main dans le conteneur — non reproductible, perdu à
   chaque recréation ;
2. monter le `.jar` depuis l'hôte — dépend d'un fichier local non versionné et
   de la plateforme de l'opérateur ;
3. construire une image dérivée qui embarque le pilote — reproductible, mais
   ajoute une étape de build ;
4. télécharger le pilote au démarrage — dépend du réseau à chaque lancement et
   introduit une surface d'attaque.

## Décision

Construire une image locale `lome-smart-traffic/nifi:2.7.2` à partir de
`nifi/Dockerfile`, basée sur l'image officielle épinglée `apache/nifi:2.7.2` :

- le pilote PostgreSQL JDBC **42.7.15** est téléchargé depuis Maven Central au
  build ;
- son empreinte **SHA-256** est vérifiée (`sha256sum --check --strict`) avant
  copie dans `lib/` ; le build échoue si le fichier ne correspond pas ;
- version et empreinte sont des arguments de build alimentés par `.env`
  (`POSTGRES_JDBC_VERSION`, `POSTGRES_JDBC_SHA256`), avec les mêmes valeurs par
  défaut dans `docker-compose.yml` et `.env.example` ;
- `docker-compose.yml` déclare `build.context: ./nifi` et `image: ${NIFI_IMAGE}`,
  et NiFi dépend désormais de l'état *healthy* de PostgreSQL.

L'URL JDBC interne au réseau Compose est
`jdbc:postgresql://postgres:5432/<db>?stringtype=unspecified`. Le paramètre
`stringtype=unspecified` laisse PostgreSQL inférer `uuid`, `timestamptz` et
`numeric` depuis les colonnes cibles, ce qui permet de garder ces champs en
`string` dans les schémas Avro de `PutDatabaseRecord` (plus robuste que
l'inférence de schéma, qui devinerait `string` partout).

## Conséquences

- **Positives** : `make up` construit et lance une image reproductible avec le
  pilote correct ; la version et l'intégrité du pilote sont vérifiables dans le
  dépôt ; aucun montage manuel ni téléchargement au démarrage.
- **Négatives** : le premier `make up` exige un accès réseau à Maven Central et
  un build d'image supplémentaire (quelques dizaines de secondes) ; mettre à jour
  le pilote demande de changer l'empreinte dans `.env.example`.
- **Limites** : l'empreinte est vérifiée à la construction, pas à l'exécution.
  Une image déjà construite n'est pas reconstruite tant que le contexte ou les
  arguments ne changent pas.
