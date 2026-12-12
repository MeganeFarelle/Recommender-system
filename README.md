# INF116 · Prototype de pipeline Big Data · cas Vélia

Vélia loue 40 000 vélos et trottinettes connectés. Chaque véhicule envoie sa position, sa batterie et son état chaque seconde quand il roule, toutes les 60 secondes à l’arrêt. Vous allez monter, couche par couche, le prototype qui ingère cette télémétrie, la stocke et l'affiche.

```
 Flotte simulée          Ingestion           Stockage            Exposition
 ┌────────────┐  JSON   ┌───────────┐       ┌───────────────┐    ┌──────────┐
 │ producteur │ ──────▶ │   Kafka   │ ────▶ │ Elasticsearch │ ─▶ │  Kibana  │
 └────────────┘  clé =  │ telemetrie│ index-│ velia-        │    │ tableau  │
                 véhicule│ 3 partit. │ eur   │ telemetrie    │    │ de bord  │
                        └─────┬─────┘       └───────▲───────┘    └──────────┘
                              │   option : Spark    │
                              └──▶ agrégats/minute ─┘  (velia-agregats)
```

## Prérequis

- Docker Desktop (ou Docker Engine) avec Docker Compose v2 : `docker compose version`
- 6 Go de mémoire allouée à Docker, 5 Go de disque libre
- Ports libres : 29092, 8080, 9200, 5601 (et 4040 pour l'option Spark)

## Les services

| Service | Rôle | Adresse |
|---|---|---|
| `kafka` | Broker Kafka en mode KRaft (sans ZooKeeper) | `localhost:29092` |
| `kafka-init` | Crée le topic `telemetrie` (3 partitions), puis s'arrête | |
| `kafka-ui` | Interface web pour voir topics, partitions, messages, groupes | http://localhost:8080 |
| `producteur` | Simule 300 véhicules dans 3 villes, 50 événements par seconde | |
| `elasticsearch` | Stockage et recherche des événements | http://localhost:9200 |
| `indexeur` | Consommateur Kafka qui écrit dans Elasticsearch, par lots | |
| `kibana` | Exploration et tableaux de bord | http://localhost:5601 |
| `kibana-init` | Crée les vues de données Kibana, puis s'arrête | |
| `spark` (option) | Agrégats par minute avec Spark Structured Streaming | http://localhost:4040 |

---

## Étape 1 · Démarrer Kafka (15 min)

```bash
docker compose up -d kafka kafka-init kafka-ui
docker compose logs kafka-init
```

Vous devez voir `Created topic telemetrie` puis la description des 3 partitions.

Ouvrez http://localhost:8080 : cluster `velia`, topic `telemetrie`, 3 partitions, 0 message.

**À observer**
1. Combien de partitions ? Que fixe ce nombre pour les consommateurs ?
2. Pourquoi le service `kafka` déclare-t-il deux adresses (`INTERNE` et `EXTERNE`) ?

## Étape 2 · Produire la télémétrie (20 min)

Complétez d'abord le `TODO 1` dans `producteur/producteur.py` : la clé du message.

```bash
docker compose up -d --build producteur
docker compose logs -f producteur        # Ctrl+C pour quitter
```

Lisez quelques messages directement dans Kafka :

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic telemetrie --from-beginning \
  --max-messages 5 --property print.key=true --property print.partition=true
```

Dans Kafka UI, ouvrez l'onglet **Messages** du topic.

**À observer**
1. Un même véhicule apparaît-il toujours dans la même partition ? Pourquoi ?
2. Que se passerait-il pour l'ordre des événements d'un véhicule sans clé ?
3. `TAUX_RETARD` fait arriver 2 % des événements 30 s à 3 min en retard. Quel champ garde l'heure réelle de la mesure ?

## Étape 3 · Démarrer le stockage et Kibana (15 min)

```bash
docker compose up -d elasticsearch kibana kibana-init
docker compose ps                         # attendre "healthy" (1 à 2 min)
curl http://localhost:9200/_cluster/health
```

Statut `green` ou `yellow` attendu. Kibana répond sur http://localhost:5601.

## Étape 4 · Indexer les événements (30 min)

Complétez les `TODO 2`, `TODO 3` et `TODO 4` dans `indexeur/indexeur.py` : le mapping, l'identifiant du document, le moment de la validation des offsets.

```bash
docker compose up -d --build indexeur
docker compose logs -f indexeur
curl http://localhost:9200/velia-telemetrie/_count
```

Le compteur doit augmenter. Dans Kafka UI, onglet **Consumers** : le groupe `velia-indexeur` et son retard (lag) par partition.

**Expériences**
1. Arrêtez l'indexeur 1 minute (`docker compose stop indexeur`), puis relancez-le. Le lag monte puis redescend : Kafka a gardé les messages.
2. Relancez l'indexeur avec un nouveau groupe de consommateurs : `GROUPE=velia-indexeur-2 docker compose up -d indexeur` (sous PowerShell : `$env:GROUPE="velia-indexeur-2"; docker compose up -d indexeur`). Il relit tout le topic depuis le début. Le nombre de documents double-t-il ? Pourquoi ?

## Étape 5 · Visualiser dans Kibana (40 min)

Vue de données déjà créée : **Vélia · télémétrie**.

1. **Discover** : filtrez `etat : "en_trajet"`, puis `retard_s > 30`.
2. **Maps** : ajoutez une couche *Documents* sur le champ `position`. Zoomez sur Lyon.
3. **Dashboard**, avec au moins :
   - le nombre d'événements par minute (histogramme sur `horodatage`) ;
   - la batterie moyenne par ville ;
   - la part des véhicules en trajet ;
   - les véhicules sous 15 % de batterie ;
   - la carte des positions.
4. Réglez le rafraîchissement automatique sur 10 secondes.

## Étape 6 · Option : traitement distribué avec Spark (30 min)

```bash
docker compose --profile spark up -d --build spark
docker compose logs -f spark              # le premier lancement télécharge le connecteur Kafka
```

Le job lit Kafka, regroupe par fenêtre d'une minute (temps de l'événement) et par ville, avec un watermark de 2 minutes, puis écrit dans l'index `velia-agregats`. Interface Spark : http://localhost:4040.

**À observer** : que deviennent les événements qui arrivent plus de 2 minutes après la fin de leur fenêtre ?

## Arrêter et nettoyer

```bash
docker compose --profile spark down        # arrête tout, garde les données
docker compose --profile spark down -v     # arrête tout et supprime les volumes
```

## En cas de problème

| Symptôme | Piste |
|---|---|
| Elasticsearch redémarre en boucle | Augmentez la mémoire de Docker (6 Go) |
| `port is already allocated` | Un autre programme utilise le port : arrêtez-le ou changez le port à gauche dans `ports:` |
| L'indexeur affiche `NoBrokersAvailable` ou se relance | Kafka démarre encore : attendez qu'il soit `healthy` |
| Kibana affiche « Kibana server is not ready yet » | Patientez 1 à 2 minutes |
| Aucune donnée dans Kibana | Élargissez la période en haut à droite (« Last 1 hour ») |

## Avertissement

Ce prototype tourne sur une seule machine, sans sécurité ni réplication. En production : plusieurs brokers Kafka avec un facteur de réplication de 3, un cluster Elasticsearch, l'authentification et le chiffrement activés.
