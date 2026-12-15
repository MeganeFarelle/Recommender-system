# INF116 — Cas B : recommandation de chaînes en direct

Adaptation du prototype Vélia pour une plateforme de directs inspirée de Twitch.

Dépôt privé de l’adaptation : https://github.com/MeganeFarelle/inf116-cas-b-recommandation

**Réalisation du cas B : Megane Farelle (MeggieOnTheStack).** Le code de départ pédagogique de Carl-Gauss Rugero est conservé dans ce dépôt. Les fichiers Vélia à la racine restent disponibles et leur README original figure en annexe, sans modification de son contenu.

> Le prototype utilise une API locale de **données entièrement fictives**. Il n'appelle pas Twitch. Aucune API de cours ni aucun identifiant d'accès n'a été fourni. Le connecteur HTTP proposé devra être adapté au contrat de la véritable API si l'intervenant en impose une.

## 1. Le besoin, avec un exemple continu

Une plateforme souhaite proposer à chaque spectateur jusqu'à dix chaînes actuellement en direct. Elle exploite ses habitudes de visionnage, l'activité récente du chat et la popularité du moment.

Notre exemple est `p001`, un pseudonyme fictif de spectatrice. Elle regarde souvent la programmation. Une chaîne française de programmation en direct a donc plus d'affinité avec son profil qu'une chaîne de cuisine. Le chat et l'audience apportent des signaux complémentaires. Une chaîne terminée ne doit pas figurer dans la réponse.

Les notions du cours deviennent concrètes :

| Notion | Application dans le prototype |
|---|---|
| Événement | Une mesure de visionnage, un compteur de chat ou un état de chaîne horodaté |
| Flux | La succession de ces événements |
| Ingestion | La collecte HTTP puis la publication dans Kafka |
| Traitement | La validation, l'indexation et le calcul des signaux de classement |
| Rejeu | Relire des événements déjà disponibles pour reconstruire les données |
| Idempotence | Répéter une livraison ne crée pas un deuxième document pour le même événement |
| Offset | La position de reprise d'un consommateur dans une partition Kafka |

## 2. Périmètre et hypothèses

### Ce qui fonctionne dans cette version

- Une source HTTP locale avec pagination par curseur, catalogue courant et pause de la simulation.
- Un historique fictif réparti sur 365 jours, avec 20 événements par jour au premier démarrage, soit 7 300 événements historiques. Ce petit échantillon annuel permet un TP local.
- Une flotte de 100 pseudonymes de spectateurs, un catalogue de 20 chaînes et une cible de 20 événements par seconde pour toute la simulation continue.
- Trois topics Kafka de trois partitions chacun.
- Une collecte qui n'avance son curseur qu'après les confirmations Kafka.
- Une indexation avec identifiant stable, traitement des doublons et validation des offsets après écriture.
- Un tableau de bord Kibana de cinq visualisations natives modifiables.
- Une API qui retourne jusqu'à dix recommandations expliquées par leurs signaux.
- Des tests unitaires et un scénario réel de panne, de reprise et de rejeu.

### Ce que ces chiffres ne prouvent pas

Les cibles de conception de la première présentation, telles que 5 000 événements/s, p95 inférieur à 500 ms, disponibilité de 99,9 % et budget de 6 000 €/mois, ne sont pas démontrées par ce TP. Le débit réel de la simulation dépend du poste. Ce projet ne reproduit pas un an d'activité réelle à grande échelle et ne fournit pas un modèle d'IA entraîné.

## 3. Architecture

```mermaid
flowchart LR
    A[API source locale, historique et flux] --> B[Collecteur HTTP paginé]
    B --> C[Kafka, trois topics]
    C --> D[Indexeur Python]
    D --> E[Elasticsearch, casb-evenements]
    E --> F[Kibana, cinq visualisations]
    E --> G[API de recommandation]
    A -->|Catalogue actuel| G
```

La chaîne reste une logique de traitement en continu. L'historique récupéré par HTTP repasse par les mêmes contrôles et la même indexation. La présence de Kafka, à elle seule, ne détermine pas un style d'architecture. Ici, l'intention Kappa vient de la réutilisation de la même logique pour le flux et le rejeu.

Cette version locale utilise l'indexeur Python et Elasticsearch comme dans le TP. Elle réalise une partie de l'architecture conceptuelle étudiée. L'ajout de Kafka Streams ou de Redis n'est pas nécessaire à cette démonstration et demanderait une justification et des essais supplémentaires.

### Qui fait quoi ?

| Service Compose | Rôle | Adresse sur le Mac |
|---|---|---|
| `source-api` | Simule l'API métier, conserve les événements et les rend accessibles par HTTP | http://localhost:8011 |
| `kafka` | Journal des événements, rétention configurée à sept jours | localhost:29093 |
| `kafka-init` | Crée les trois topics puis se termine normalement | Pas d'interface |
| `kafka-ui` | Observe topics, messages, partitions et groupes | http://localhost:8081 |
| `collecteur` | Appelle la source et publie les pages dans Kafka | Logs Compose |
| `elasticsearch` | Conserve les événements consultables | http://localhost:9201 |
| `indexeur` | Lit Kafka, écrit dans Elasticsearch, puis confirme les offsets | Logs Compose |
| `recommandations` | Calcule un classement à partir des profils et du catalogue actuel | http://localhost:8012 |
| `kibana` | Exploration et tableau de bord métier | http://localhost:5602 |
| `kibana-init` | Importe la vue de données et les cinq visualisations, puis se termine | Logs Compose |

Tous les ports publiés sont liés à `127.0.0.1`. Les volumes persistants du cas B et son nom de projet Compose sont séparés du prototype Vélia.

## 4. Données et contrat de l'API source

### Trois familles d'événements

| Type | Champs métier | Usage |
|---|---|---|
| `visionnage` | `spectateur_id`, `chaine_id`, `categorie`, `duree_secondes` | Calculer les préférences par catégorie |
| `chat` | `chaine_id`, `nb_messages` | Mesurer l'activité du chat sur une période |
| `chaine` | `chaine_id`, `statut`, `nb_spectateurs`, `categorie`, `langue` | Connaître l'état d'un direct et son audience |

Chaque événement contient aussi `event_id`, `type_evenement` et `horodatage`. Le texte du chat et l'identité civile des spectateurs ne figurent pas dans ce contrat. Les identifiants `p001`, etc. sont ici synthétiques.

Exemple de visionnage, dont l'identifiant reste inchangé à chaque relecture :

```json
{
  "event_id": "identifiant-unique-fourni-par-la-source",
  "type_evenement": "visionnage",
  "spectateur_id": "p001",
  "chaine_id": "c04",
  "categorie": "programmation",
  "langue": "fr",
  "duree_secondes": 30.0,
  "horodatage": "2026-12-15T10:00:00.000+00:00"
}
```

La source persiste les événements dans SQLite. Le collecteur accède uniquement à son API HTTP, jamais directement à cette base.

### Endpoints disponibles

| Requête | Réponse / effet |
|---|---|
| `GET /health` | État, nombre d'événements et état de pause |
| `GET /events?after=0&limit=200` | Une page d'événements, `next_cursor` et `has_more` |
| `GET /events?after=0&limit=200&since=DATE&until=DATE` | Une période historique, dates ISO 8601 avec fuseau |
| `GET /channels` | Catalogue et dernier état connu de chaque chaîne |
| `POST /simulation/pause` | Suspend les nouvelles mesures fictives |
| `POST /simulation/resume` | Reprend les nouvelles mesures fictives |

Un curseur est un marque-page de l'API. Il est différent de l'offset Kafka. Le premier suit la collecte de la source, le second suit la consommation d'une partition.

La pagination est nécessaire car un appel ne renvoie pas forcément toute l'année. Les événements gardent leur date et leur identifiant source. Un remplacement de l'API doit conserver ces propriétés, ou définir un identifiant déterministe à partir d'une véritable clé source. Générer un nouvel UUID à chaque récupération créerait des doublons.

Pour brancher une API réelle : adapter le contrat dans `cas-b/app/collector.py`, fournir son URL via `SOURCE_API_URL`, prévoir son authentification hors Git, vérifier la pagination, les quotas, la couverture temporelle et les identifiants. Le simple changement d'URL ne suffit pas si son format est différent.

## 5. Tableau des quatre choix d'architecture

| Choix du TP | Décision du cas B | Justification |
|---|---|---|
| 1. Clé du message | `spectateur_id` pour `visionnages`, `chaine_id` pour les autres topics | Les événements d'une même entité métier restent dans une partition tant que les règles de partitionnement restent stables |
| 2. Mapping | `date` pour les deux dates, `keyword` pour les identifiants/catégories/statuts, types numériques pour les mesures | Permettre les histogrammes, filtres et agrégations adaptés aux directs |
| 3. Identifiant `_id` | `event_id` stable fourni par la source | Une répétition correspond au même document Elasticsearch |
| 4. Validation des offsets | Après la réussite de toutes les écritures du lot ou la reconnaissance de doublons déjà présents | Ne pas confirmer des événements qui n'ont pas été enregistrés |

### Topics et partitions

- `visionnages` contient les mesures des spectateurs.
- `activite-chat` contient les compteurs par chaîne.
- `etat-chaines` contient l'état et l'audience des chaînes.

Chaque topic comporte trois partitions : neuf partitions au total, sur un seul broker dans ce laboratoire. Une partition partage le travail. Une réplique conserve une copie. Le facteur de réplication de ce prototype est 1, il ne résiste donc pas à la perte de son unique serveur Kafka.

Kafka conserve l'ordre d'écriture dans une partition. Il ne remet pas automatiquement des mesures arrivées en retard dans l'ordre de leur heure métier. Le champ `horodatage` reste nécessaire.

### Mapping et dates

`horodatage` est l'heure de l'action ou de la mesure. `ingere_le` est l'heure de première indexation. `retard_s` est la différence entre les deux. Lors d'un chargement annuel, ce retard élevé est attendu : ce n'est pas une mesure du seul délai réseau.

Le mapping est strict. Un type inconnu, une valeur négative, une date sans fuseau ou un champ non prévu provoquent une erreur. La collecte n'avance pas silencieusement en abandonnant cet événement. Une procédure de correction est alors nécessaire.

## 6. Pourquoi le rejeu ne crée pas de doublon

Le collecteur active les confirmations Kafka et attend la livraison de toute la page avant de sauvegarder son curseur. Son suivi est persistant et append-only dans un volume SQLite.

L'indexeur utilise :

1. `enable.auto.commit=False` et `enable.auto.offset.store=False`.
2. Une écriture Elasticsearch de type **create** avec `_id=event_id`.
3. Le contrôle individuel des erreurs du lot.
4. La validation explicite du prochain offset de chaque partition après l'écriture.

Si un identifiant existe déjà, Elasticsearch retourne un conflit 409. Dans ce cas précis, le document original est déjà enregistré : la répétition est reconnue. Les autres erreurs, par exemple 400 ou 429, interrompent le lot sans confirmer les offsets.

Le choix `create` conserve aussi le premier `ingere_le`. Un rejeu n'actualise pas artificiellement les métadonnées des documents existants. Une modification métier doit porter un nouvel événement, avec un nouvel identifiant.

### La fenêtre critique

| Moment de la panne | Reprise |
|---|---|
| Avant l'écriture | Les offsets n'avancent pas, les événements sont relus |
| Après l'écriture mais avant le commit | Les événements sont relus, les identifiants déjà présents donnent 409 et ne créent pas de doublon |
| Après le commit | Le groupe reprend à la position suivante |

La garantie visée est **au moins une livraison**, avec effet idempotent sur les documents. Cela ne constitue pas une transaction distribuée atomique Kafka/Elasticsearch ni une garantie générale de disponibilité.

Un identifiant spectateur seul serait un mauvais `_id` : toutes ses nouvelles mesures remplaceraient la précédente. L'identifiant doit désigner l'événement, pas la personne.

## 7. Démarrage, couche par couche

Prérequis : Docker Desktop démarré, Docker Compose disponible, au moins 6 Go de mémoire attribuée à Docker, de l'espace disque et les ports du tableau libres. Les images du TP sont conservées dans leurs versions pédagogiques, elles ne constituent pas une configuration de production à jour.

Depuis la racine du dépôt :

```bash
cd cas-b
```

### Étape 1 : vérifier la configuration et créer Kafka

```bash
docker compose config --quiet
docker compose up -d kafka kafka-init kafka-ui
docker compose logs kafka-init
```

Dans http://localhost:8081, vérifier les trois topics et leurs trois partitions.

### Étape 2 : démarrer l'API source et sa collecte

```bash
docker compose up -d --build source-api collecteur
curl -s http://localhost:8011/health
curl -s 'http://localhost:8011/events?after=0&limit=2'
docker compose logs --tail=20 collecteur
```

Le premier démarrage crée l'échantillon historique. Le collecteur rattrape ensuite les nouvelles pages. Le débit de 20 événements/s est une cible de simulation, pas une capacité mesurée de la plateforme réelle.

### Étape 3 : démarrer le stockage et l'indexeur

```bash
docker compose up -d --build elasticsearch indexeur
curl -s http://localhost:9201/_cluster/health
docker compose logs --tail=20 indexeur
curl -s http://localhost:9201/casb-evenements/_count
```

Le compteur augmente. Les logs distinguent les documents créés, les événements déjà présents et la confirmation des offsets.

### Étape 4 : démarrer les recommandations

```bash
docker compose up -d --build recommandations
curl -s 'http://localhost:8012/recommendations?viewer_id=p001&lang=fr&limit=10'
curl -s 'http://localhost:8012/recommendations?viewer_id=nouveau-spectateur&lang=fr'
```

La première réponse utilise les préférences disponibles. La seconde illustre le démarrage à froid, avec un repli sur la popularité.

### Étape 5 : démarrer Kibana et importer les cinq visualisations

```bash
docker compose up -d --build kibana kibana-init
docker compose logs kibana-init
```

Ouvrir http://localhost:5602/app/dashboards#/view/casb-dashboard-v2. Le tableau est modifiable dans Kibana, son rafraîchissement est de dix secondes. L'importeur conserve un tableau portant déjà cet identifiant au lieu d'écraser les modifications.

Pour tout démarrer après avoir compris les étapes :

```bash
docker compose up -d --build
```

Les fichiers Compose Vélia à la racine restent inchangés. Les commandes du cas B se lancent dans **`cas-b`**.

## 8. Comment fonctionne la recommandation

`GET /recommendations?viewer_id=p001&lang=fr&limit=10` :

1. Additionne les secondes de visionnage par catégorie pour ce pseudonyme sur les sept derniers jours.
2. Calcule le nombre de messages de chat par chaîne sur les cinq dernières minutes.
3. Consulte le catalogue courant de l'API source.
4. Garde les chaînes `en_direct` dans la langue demandée.
5. Normalise les signaux et classe les chaînes.

Avec historique, le score proposé est `0,6 × affinité + 0,2 × chat + 0,2 × audience`. Sans historique, il devient `0,5 × chat + 0,5 × audience`. Les pondérations sont des hypothèses explicables à évaluer, pas des paramètres validés par une étude. Le score n'est pas une probabilité que la personne aime la chaîne.

Le maximum de chaque signal sert ici à le ramener sur une échelle comparable. L'audience est une observation actuelle du catalogue, elle n'est pas obtenue en additionnant des observations successives.

L'API retourne les signaux dans chaque recommandation. Elle peut produire moins de dix chaînes si moins de dix candidates satisfont les conditions. Si le catalogue actuel est indisponible, elle retourne une indisponibilité plutôt que d'inventer qu'une ancienne chaîne est toujours active.

Pour le TP, les profils sont calculés à la demande dans Elasticsearch. La performance de cette méthode à grande échelle n'est pas démontrée. Une vue matérialisée ou un cache pourrait ensuite être évalué.

## 9. Les cinq visualisations Kibana

| Panneau | Lecture correcte |
|---|---|
| Événements par intervalle temporel | Nombre de mesures par intervalle choisi automatiquement selon la période, pas nombre de personnes uniques |
| Temps regardé par catégorie | Somme des durées des événements de visionnage sur la période choisie |
| Messages de chat par chaîne | Somme des compteurs de la période, sans texte des messages |
| Audience observée | Maximum observé par intervalle, par chaîne, sans addition des instantanés |
| Dernier état et dernière audience | Dernière mesure disponible de chaque chaîne dans la période sélectionnée |

La période initiale couvre un an pour voir l'historique. Pour observer le flux actuel, sélectionner les quinze dernières minutes. Une audience de 450 puis de 460 ne signifie pas 910 spectateurs. Le tableau de bord est destiné à l'équipe d'analyse ; l'API de recommandation est l'interface destinée à l'application spectateur.

## 10. Arrêt, reprise et rejeu annuel

### Observer un arrêt de l'indexeur

```bash
docker compose stop indexeur
# Attendre pour laisser les événements s'accumuler.
docker compose start indexeur
docker compose logs --tail=30 indexeur
docker compose exec -T indexeur python -m app.lag casb-indexeur
```

Le lag doit monter pendant l'arrêt puis redescendre. La conservation des messages dépend de la disponibilité de Kafka, de ses disques et de la rétention. Les volumes persistants protègent d'une simple recréation de conteneur, ils ne remplacent pas une sauvegarde indépendante.

### Rejouer l'historique par API

```bash
docker compose exec -T collecteur python -m app.collector --replay
```

Cette commande capture une borne de fin au lancement, repart de la première page et ne modifie pas le curseur du collecteur continu. Elle conserve les identifiants et les dates métier de la source.

Une période précise peut être demandée avec `--since` et `--until`, en dates ISO 8601 comportant le fuseau. La source locale couvre 365 jours avec un échantillon réduit. Il ne faut pas présenter ce test comme le traitement d'un an réel à 5 000 événements/s.

Kafka utilise ici son **heure d'ajout au journal** pour la rétention (`LogAppendTime`). Les dates métier anciennes restent dans le JSON. Cela évite de considérer un événement historique réinjecté comme immédiatement expiré au seul motif qu'il a un an.

### Relire Kafka avec un nouveau groupe

```bash
GROUPE=casb-indexeur-rejeu docker compose up -d indexeur
```

Un groupe neuf commence à l'offset le plus ancien encore disponible. Ce nom précis ne doit pas avoir déjà été utilisé si l'on souhaite repartir du début. Pour revenir au groupe principal :

```bash
docker compose up -d indexeur
```

La relecture ne crée pas de documents supplémentaires pour les mêmes identifiants. Si la simulation reste active, de nouveaux événements peuvent cependant faire augmenter le compteur normalement.

## 11. Tests et preuves

### Tests unitaires, sans démarrer Docker

Depuis `cas-b` :

```bash
python3 -m unittest discover -s tests -v
```

Les tests vérifient les clés, les identifiants stables, les dates, les données invalides, le curseur persistant, les erreurs de livraison et d'écriture, la panne après écriture avant commit, les offsets de plusieurs partitions et les recommandations.

### Vérification réelle de bout en bout

Après le démarrage de tous les services :

```bash
python3 scripts/verify_pipeline.py
```

Le script :

1. Suspend temporairement la simulation et attend l'indexation complète.
2. Compare le nombre d'événements source et le nombre de documents.
3. Crée un nouveau groupe pour relire Kafka et vérifie aussi l'empreinte de tous les documents.
4. Rejoue l'historique par API et vérifie que les documents restent identiques.
5. Arrête l'indexeur, laisse de nouveaux événements arriver, le redémarre et contrôle le rattrapage.
6. Vérifie les recommandations avec et sans historique et la présence des cinq panneaux Kibana.
7. Restaure l'état initial de pause de la source et enregistre un rapport JSON horodaté sous `cas-b/verification`.

Le script conserve les conteneurs de test arrêtés, les volumes, les index et ses fichiers de preuve. Il ne supprime pas de données. Le test unitaire de la fenêtre critique conserve également ses petits répertoires temporaires.

Ces preuves sont locales, avec données fictives et un seul poste. Elles ne certifient ni un objectif de charge, ni la pertinence métier, ni une disponibilité en production. L'apparence du tableau de bord demande aussi une revue visuelle dans le navigateur.

### Résultats observés le 15 décembre 2026

La vérification locale de cette version a donné :

| Contrôle | Résultat observé |
|---|---|
| Tests unitaires | 11 tests réussis |
| Source entièrement indexée, simulation en pause | 11 861 événements source et 11 861 documents |
| Rejeu Kafka avec un groupe neuf | 11 861 documents, empreinte de tous les documents inchangée |
| Rejeu de l'historique par API | 11 861 documents, même empreinte inchangée |
| Arrêt de l'indexeur pendant la production | 57 nouveaux événements attendent puis sont rattrapés, total 11 918 |
| Recommandation avec historique | 10 chaînes actives et françaises |
| Nouveau spectateur | 10 chaînes actives et françaises, mode popularité |
| Kibana | Cinq panneaux chargés et contrôlés dans le navigateur |

La campagne complétée comprend **13 tests unitaires réussis**, dont deux tests du contrat de réponse de l’API. Les poids expliqués dans la réponse correspondent au mode réellement utilisé : 0,6/0,2/0,2 avec historique et 0,5/0,5 pour un nouveau spectateur. Les deux réponses du service lancé ont aussi été vérifiées dans ce [rapport HTTP](cas-b/verification/verification-poids-20261215T115855Z.json).

Le [rapport JSON de cette exécution](cas-b/verification/verification-20261215T105006Z.json) conserve les chiffres et l'empreinte. Une [première exécution](cas-b/verification/verification-20261215T104531Z.json) est également conservée. Le compteur courant continuera d'augmenter, car la simulation reprend après le test.

Après un arrêt brutal, Kafka peut attendre l'expiration de l'ancienne session et rééquilibrer le groupe avant de redonner les partitions au consommateur redémarré. Le rattrapage n'est donc pas nécessairement instantané. Le test attend la reprise effective et la validation des neuf positions de partition.

Le tableau de bord utilise l'identifiant `casb-dashboard-v2`. La première version reste conservée. Le libellé de l'histogramme indique un intervalle temporel, car Kibana adapte cet intervalle à la période affichée : une vue annuelle ne doit pas laisser croire que chaque barre représente une minute.

## 12. Réponses aux questions de restitution

**Que se passe-t-il si une brique tombe ?** Si l'indexeur tombe, les messages restent dans Kafka et le groupe peut reprendre ses offsets. Les répétitions ne créent pas de nouveaux documents. Si le collecteur tombe, il reprend son curseur HTTP persistant. Si la source ne répond plus, la collecte attend sans avancer. Le prototype ne tolère pas la perte de son unique broker ou de son unique nœud Elasticsearch.

**Où sont les données personnelles et quand disparaissent-elles ?** Cette démonstration contient seulement des données synthétiques. Dans un système réel, un pseudonyme associé aux visionnages reste une donnée personnelle. Kafka est configuré à sept jours ; le profil utilise une fenêtre glissante de sept jours, mais cette fenêtre n'efface pas les événements d'Elasticsearch ni de la source. Cette version ne lance aucune purge automatique. La durée de l'historique annuel, les sauvegardes, la base légale et les demandes d'effacement doivent être définies et mises en œuvre avant toute donnée réelle. Ne pas présenter le prototype comme conforme au RGPD.

**Qu'est-ce qui casse à dix fois le volume ?** Il faut mesurer la pagination et les quotas de l'API, le débit Kafka, les écritures Elasticsearch et le temps des recherches de recommandations. Un an de données réelles peut représenter un volume très supérieur à cet échantillon. Le déploiement local ne démontre pas cette capacité.

**Quel est le point faible ?** La dépendance au contrat et à la disponibilité de l'API source, la qualité des signaux et l'absence de haute disponibilité. Le spam peut fausser le chat. Le classement peut manquer de diversité. Les indicateurs et les règles doivent être évalués avec des scénarios métier.

## 13. Arrêter en conservant les données

Depuis `cas-b` :

```bash
docker compose stop
```

Relancer les mêmes conteneurs :

```bash
docker compose start
```

Aucune suppression de volume ou d'index n'est requise pour le TP. Les commandes de nettoyage du README Vélia d'origine restent uniquement dans l'annexe historique et ne font pas partie de cette procédure.

## 14. Organisation du code

```text
cas-b/
  compose.yml                 Services isolés du prototype Vélia
  Dockerfile                  Image Python commune
  requirements.txt            Dépendances figées
  app/events.py               Contrat, mapping, clés et classement
  app/source_api.py           Source HTTP locale et données synthétiques
  app/collector.py            Pagination, confirmations Kafka et curseur
  app/indexer.py              Écritures idempotentes et commits explicites
  app/recommendations.py      API des suggestions
  app/lag.py                  Observation des offsets du groupe
  scripts/init_kibana.py      Import des cinq visualisations natives
  scripts/verify_pipeline.py  Vérification réelle et rapport horodaté
  tests/test_pipeline.py      Tests des garanties
```

Les composants Python sont volontairement courts et séparés par responsabilité pour être expliqués à l'oral. La source métier est locale et fictive, le pipeline et les échanges HTTP/Kafka/Elasticsearch sont réels.

## 15. Références

- Énoncé INF116 du 15 décembre 2026 et consigne orale d'adaptation au cas B.
- Dépôt pédagogique initial : https://github.com/iamcarlg/inf116-velia-pipeline
- Kafka : https://kafka.apache.org/39/documentation/
- Client Python Kafka : https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html
- Elasticsearch Bulk API 8.15 : https://www.elastic.co/guide/en/elasticsearch/reference/8.15/docs-bulk.html
- Kibana 8.15 : https://www.elastic.co/guide/en/kibana/8.15/index.html
- Pseudonymisation : https://www.cnil.fr/fr/technologies/lanonymisation-de-donnees-personnelles

---

## Annexe : énoncé technique Vélia d'origine conservé

Le contenu qui suit est le README original de l'intervenant. Ses commandes concernent le prototype Vélia à la racine, pas les services du cas B. Une copie distincte se trouve dans `docs/reference-velia/README.md`.

<details>
<summary>Afficher le README Vélia original</summary>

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

</details>
