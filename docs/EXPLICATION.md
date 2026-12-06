# 1. Nature du projet

Il s'agit d'une **plateforme de traitement de données par lots** (*batch*) destinée à analyser les commandes d'une entreprise de livraison de repas fictive, **FastFood.ma**.

Le travail réalisé couvre les **Jalons 1 et 2**, c'est-à-dire les **Parties 1 à 6** du sujet :

- mise en place et analyse d'un cluster Spark ;
- traitement des données avec l'API RDD ;
- traitement avec Spark SQL et DataFrames ;
- analyse de graphes avec GraphFrames ;
- streaming Structured Streaming depuis Kafka ;
- pipeline de production Kafka → Silver → Gold avec Delta Lake.

La plateforme est déployée avec **Docker Compose**. Elle comprend Kafka, Spark, MinIO et JupyterLab.

# 2. Objectifs métier

FastFood.ma opère dans quatre villes : **Casablanca, Rabat, Marrakech et Tanger**.

Les questions à traiter sont les suivantes :

| Question | Indicateur calculé |
|---|---|
| Quel est le chiffre d'affaires par ville ? | CA total et nombre de commandes livrées |
| Quel est le panier moyen ? | CA divisé par le nombre de commandes |
| Quels restaurants ont le plus de commandes ? | Classement des restaurants |
| Y a-t-il des retards de livraison ? | Événements dont l'horodatage est décalé |
| Quels clients ont commandé dans plusieurs restaurants d'une même catégorie ? | Motifs de commandes et recommandations |

# 3. Vocabulaire utilisé

| Terme | Définition |
|---|---|
| **Cluster** | Ensemble de machines coordonnées qui exécutent un même traitement. |
| **Master** | Service qui gère le cluster et répartit les tâches. |
| **Worker** | Machine du cluster qui exécute les tâches reçues. |
| **Driver** | Processus qui lance le programme, construit le plan de calcul et reçoit les résultats. |
| **Executor** | Processus installé sur un worker, qui exécute les tâches et conserve les partitions en mémoire. |
| **SparkContext** | Objet qui représente la connexion entre le programme et le cluster. |
| **Topic Kafka** | Canal logique dans lequel les événements sont publiés et lus. |
| **Partition Kafka** | Subdivision d'un topic. Elle permet le parallélisme et garantit l'ordre des événements à l'intérieur de la partition. |
| **Bucket MinIO** | Conteneur d'objets dans le stockage compatible S3. |
| **Parquet** | Format de fichier colonnaire, plus compact et plus rapide à lire que le JSON pour l'analytique. |
| **Batch** | Traitement d'un ensemble de données déjà constitué. |
| **Streaming** | Traitement des événements au fur et à mesure de leur arrivée. |
| **DAG** | Graphe acyclique dirigé : représentation des étapes d'un calcul Spark. |
| **Shuffle** | Redistribution des données entre partitions lors d'un regroupement ou d'une jointure. |
| **Lignage** | Historique des transformations permettant de reconstruire une partition perdue. |

# 4. Architecture déployée

## 4.1 Services

| Service | Rôle | Ports |
|---|---|---|
| `kafka` | Messagerie distribuée, mode KRaft | `9092` |
| `kafka-init` | Création du topic `orders` avec 3 partitions | — |
| `minio` | Stockage objet compatible S3 | `9000`, `9001` |
| `minio-init` | Création du bucket `lake` et des préfixes | — |
| `minio-client` | Outil `mc` pour vérifier le contenu du lac | — |
| `spark-master` | Gestion du cluster et interface d'administration | `7077`, `4040`, `18081` |
| `spark-worker-1` | Exécution des tâches | `8081` |
| `spark-worker-2` | Exécution des tâches | `8082` |
| `spark-history` | Consultation des jobs terminés | `18080` |
| `jupyter` | Environnement Python / PySpark | `8888` |

## 4.2 Flux de données

```
producer.py
    |  génère les événements de commandes
    v
Kafka — topic orders (3 partitions)
    |
    v
Fichier data/orders_history.jsonl
    |  copié dans MinIO
    v
s3a://lake/bronze/history/orders_history.jsonl
    |
    v
Spark 3.5.1 — transformations
    |
    +--> s3a://lake/silver/orders_history (Parquet partitionné par ville)
    |
    +--> s3a://lake/gold/* (résultats agrégés)
```

Kafka est opérationnel : le topic `orders` possède bien **3 partitions**. Le même topic alimente deux usages : le traitement **batch** du fichier historique (Parties 2 à 4) et le **flux temps réel** consommé par Structured Streaming (Parties 5 et 6).

## 4.3 Couches du lac de données

| Couche | Contenu | Format |
|---|---|---|
| Bronze | Événements bruts tels que générés | JSONL |
| Silver | Événements nettoyés, enrichis, structurés | Parquet partitionné |
| Gold | Indicateurs calculés | Parquet et Delta Lake |

# 5. Jeu de données

Le générateur `producer.py` produit :

| Élément | Valeur |
|---|---:|
| Commandes | 50 000 |
| Événements | 149 176 |
| Événements retardés | 7 324 |
| Doublons | 2 911 |
| Restaurants | 200 |

Chaque commande génère plusieurs événements selon son cycle de vie : `CREATED`, `PICKED_UP`, `DELIVERED` ou `CANCELLED`.

Exemple d'événement :

```json
{
  "order_id": "O-00001",
  "restaurant_id": "R-010",
  "customer_id": "C-00001",
  "city": "Casablanca",
  "status": "DELIVERED",
  "amount_mad": 245.50,
  "items_count": 3,
  "distance_km": 4.2,
  "courier_id": "K-0023",
  "event_time": "2026-11-03T12:34:56Z"
}
```

| Champ | Signification |
|---|---|
| `order_id` | Identifiant de la commande |
| `restaurant_id` | Restaurant concerné |
| `customer_id` | Client concerné |
| `city` | Ville de livraison |
| `status` | État de la commande |
| `amount_mad` | Montant en dirhams |
| `items_count` | Nombre d'articles |
| `distance_km` | Distance de livraison |
| `courier_id` | Livreur |
| `event_time` | Date et heure de l'événement |

Les retards et les doublons sont introduits volontairement afin de disposer d'un jeu de données réaliste et de pouvoir tester le nettoyage.

# 6. Partie 1 — Cluster Spark

## Objectif

Vérifier que le cluster Spark est correctement constitué et identifier le rôle de chaque composant.

## Rôle des composants

| Composant | Fonction |
|---|---|
| Driver | Exécute le programme principal et construit le DAG. |
| Cluster Manager | Ici le Spark Master standalone : il enregistre les workers et attribue les ressources. |
| Executors | Processus sur les workers qui exécutent les tâches. |
| SparkContext | Point d'entrée pour créer les RDD et coordonner les jobs. |

## Traitement exécuté

Un job de validation porte sur **2 000 000 d'éléments** répartis en **8 partitions**. Il calcule le nombre d'éléments et la somme de leurs carrés.

## Résultat

| Information | Valeur |
|---|---|
| Version de Spark | 3.5.1 |
| Master | `spark://spark-master:7077` |
| Workers actifs | 2 |
| Cœurs disponibles | 4 |
| Mémoire totale | 4 096 Mo |
| `defaultParallelism` | 4 |
| Application ID | `app-20261202161533-0002` |

Cela confirme que les calculs sont répartis sur les deux workers.

# 7. Partie 2 — SparkCore / RDD

## Objectif

Calculer les indicateurs avec l'API RDD, qui donne un contrôle direct sur les transformations.

## Principe de fonctionnement

Un RDD est un ensemble de données réparti sur plusieurs partitions. Les transformations ne sont pas exécutées immédiatement : Spark construit d'abord un plan, puis exécute ce plan lorsqu'une action est demandée.

## Opérations utilisées

| Opération | Rôle |
|---|---|
| `textFile` | Lecture du fichier JSONL |
| `map` | Conversion de chaque ligne en dictionnaire |
| `filter` | Conservation des commandes livrées |
| `reduceByKey` | Addition des montants par restaurant |
| `aggregateByKey` | Calcul du CA et du nombre de commandes par ville en un seul passage |
| `sortBy` | Classement des restaurants |

Exemple simplifié :

```python
evenements = sc.textFile(chemin).map(parser)
livres = evenements.filter(lambda e: e["status"] == "DELIVERED")
ca_par_restaurant = livres \
    .map(lambda e: (e["restaurant_id"], e["amount_mad"])) \
    .reduceByKey(lambda a, b: a + b)
```

## Notions observées

- **Évaluation paresseuse** : aucune donnée n'est traitée avant une action.
- **Lignage** : Spark conserve la suite des transformations.
- **Shuffle** : les données d'une même clé sont envoyées à la même partition.
- **DAG** : le plan d'exécution est visible dans le Spark UI.

## Résultats

| Ville | CA total (MAD) | Panier moyen (MAD) | Commandes livrées |
|---|---:|---:|---:|
| Casablanca | 4 085 430,04 | 226,75 | 18 017 |
| Marrakech | 2 054 178,97 | 226,73 | 9 060 |
| Tanger | 2 046 944,80 | 228,28 | 8 967 |
| Rabat | 2 040 312,27 | 227,36 | 8 974 |

Top 5 des restaurants par nombre de commandes livrées :

| Rang | Restaurant | Commandes |
|---:|---|---:|
| 1 | R-155 | 269 |
| 2 | R-137 | 262 |
| 3 | R-076 | 255 |
| 4 | R-154 | 254 |
| 5 | R-140 | 254 |

Application ID : `app-20261202161606-0003`. Durée : 48 secondes.

# 8. Partie 3 — Spark SQL et DataFrames

## Objectif

Obtenir les mêmes résultats avec une API structurée et bénéficier des optimisations automatiques de Spark.

## Diférences avec les RDD

| RDD | DataFrame |
|---|---|
| Manipulation d'objets Python | Manipulation de lignes avec schéma |
| Optimisation manuelle | Optimisation automatique par Catalyst |
| Sérialisation Python coûteuse | Exécution native via Tungsten |
| Code plus long | Code plus court et déclaratif |

## Traitement réalisé

1. Définition de schémas explicites pour les commandes et les restaurants.
2. Jointure entre les commandes et le référentiel des restaurants.
3. Agrégation par ville et par catégorie.
4. Comparaison des résultats obtenus avec l'API DataFrame et avec Spark SQL.
5. Affichage du plan d'exécution avec `explain(True)`.
6. Écriture de la couche Silver en Parquet partitionné par ville.
7. Relecture de contrôle.

## Optimisation observée

Le plan physique montre un **BroadcastHashJoin**. La table des restaurants est petite : Spark la diffuse sur chaque worker plutôt que de redistribuer toutes les commandes. Cela réduit le volume de données échangées.

## Résultats

| Élément | Valeur |
|---|---:|
| Lignes lues | 149 176 |
| Restaurants | 200 |
| Lignes écrites en Silver | 149 176 |
| Partitions par ville | 4 |
| Requêtes enregistrées dans l'UI SQL | 19 |

Les chiffres obtenus sont identiques à ceux de la Partie 2.

Application ID : `app-20261202161710-0004`. Durée : 134 secondes.

# 9. Partie 4 — GraphFrames

## Objectif

Analyser les relations entre clients et restaurants sous forme de graphe.

## Modèle de données

| Élément | Définition |
|---|---|
| Sommet client | Identifié par `customer_id` |
| Sommet restaurant | Identifié par `restaurant_id`, avec ville et catégorie |
| Arête | Relation client → restaurant, avec `nb_orders` et `amount` |

Le graphe ne contient que les commandes livrées.

## Compteurs

| Élément | Valeur |
|---|---:|
| Commandes utilisées | 45 018 |
| Sommets | 10 079 |
| Clients | 9 879 |
| Restaurants | 200 |
| Arêtes | 43 707 |

## Algorithmes utilisés

| Algorithme | Résultat |
|---|---|
| `inDegrees` | R-155 arrive en tête avec 258 clients distincts |
| `outDegrees` | C-08200 et C-08294 ont visité 14 restaurants distincts |
| `pageRank` | R-155 obtient le score le plus élevé : 28,148 |
| `connectedComponents` | 1 composante, contenant les 10 079 sommets |
| `find` | 11 394 motifs de clients ayant commandé dans deux restaurants de même catégorie |
| `aggregateMessages` | CA par restaurant identique au contrôle `groupBy`, avec écart nul sur 200 restaurants |

## Interprétation de PageRank

PageRank mesure l'importance structurelle d'un restaurant. Un restaurant est d'autant plus important qu'il est fréquenté par des clients eux-mêmes connectés à de nombreux restaurants. Ce classement complète le classement par volume de commandes.

## Recommandations

Pour un client, on identifie sa catégorie préférée, puis on lui propose un restaurant de cette catégorie qu'il n'a pas encore commandé.

Exemple observé : C-04020 a commandé chez R-003 et R-119, tous deux de catégorie asiatique. Un autre restaurant de cette catégorie peut lui être proposé.

Application ID : `app-20261202161953-0005`. Durée : 279 secondes.

# 10. Partie 5 — Structured Streaming depuis Kafka

## Objectif

Passer du batch au temps réel : lire le topic Kafka `orders` en continu et
afficher des résultats au fil de l'eau, sans jamais arrêter le programme.

## Principe de fonctionnement

Un flux Kafka est lu comme une **table infinie** : chaque message est une ligne
nouvelle. Spark découpe cette table en **micro-batches** (toutes les 15 ou 30
secondes) et applique les mêmes opérations qu'en batch. Chaque requête conserve
son avancement dans un **checkpoint** stocké dans MinIO : c'est lui qui permet de
reprendre après un arrêt.

Le **watermark** (10 minutes) sert de limite de tolérance : un événement trop en
retard est ignoré par les agrégations, mais reste conservé dans la couche Bronze.

## Résultat

- 4 requêtes simultanées : flux brut en console, JSON brut dans Bronze, comptage
  par ville et statut en mode `complete`, fenêtre de 10 minutes avec watermark ;
- 13 988 événements JSON écrits dans `bronze/orders_raw` (7 commits) ;
- 4 155 événements reçus avec plus de 10 minutes de retard, conservés dans
  Bronze mais exclus des fenêtres.

# 11. Partie 6 — Pipeline de production Spark-Kafka

## Objectif

Produire des indicateurs fiables et durables : nettoyer, enrichir, agréger par
fenêtres et stocker dans MinIO, avec une reprise garantie après arrêt.

## Étapes du pipeline

1. **Dédoublonnage** : `dropDuplicates(["order_id", "status"])` combiné au
   watermark supprime les ~2 % de doublons du générateur.
2. **Enrichissement** : jointure stream-static avec le référentiel
   `restaurants.json` (200 restaurants) et ajout de `distance_band`.
3. **Silver** : Parquet partitionné par `city` et `event_date`.
4. **Fenêtres** : tumbling 10 min (commandes et CA), glissante 10 min / pas 5 min
   (taux d'annulation), session 5 min par livreur (durée de travail).
5. **Gold** : KPI tumbling dans une table Delta Lake, relue en batch avec
   `DESCRIBE HISTORY`.
6. **Reprise** : arrêt de 2 minutes, producteur actif, redémarrage sur les
   offsets du checkpoint.

## Résultat

- couche Silver enrichie (nom et catégorie du restaurant, distance) ;
- table Delta Gold avec une version par micro-batch ;
- reprise sans perte ni doublon : les offsets de reprise sont ceux du dernier
  batch validé avant l'arrêt.

# 12. Résultats stockés

Les résultats sont écrits dans MinIO sous `s3a://lake/gold/` :

- `partie2_rapport`
- `partie3_explain`
- `partie4_top_restos_indegree`
- `partie4_top_clients_outdegree`
- `partie4_pagerank_restos`
- `partie4_ca_par_restaurant`
- `partie4_recommandations`
- `partie4_composantes`

# 13. Ce qui est réel et ce qui est simulé

<table class="status">
<tr><th>Élément</th><th>Statut</th></tr>
<tr><td>Infrastructure Docker, Kafka, Spark, MinIO</td><td class="yes">Déployée et vérifiée</td></tr>
<tr><td>Origine des commandes</td><td class="warncell">Générées par producer.py</td></tr>
<tr><td>Entreprise FastFood.ma</td><td class="warncell">Fictive</td></tr>
<tr><td>Calculs et résultats</td><td class="yes">Réellement exécutés sur le jeu généré</td></tr>
<tr><td>Application web ou interface utilisateur</td><td class="no">Non développée</td></tr>
<tr><td>Traitement temps réel (Kafka, Streaming, Delta)</td><td class="yes">Réellement exécuté (Parties 5 et 6)</td></tr>
<tr><td>Rapport PDF et captures</td><td class="yes">Réellement produits</td></tr>
</table>

# 14. Accès et reproduction

| Ressource | Adresse |
|---|---|
| Interface Spark Master | `http://localhost:18081` |
| Interface des applications en cours | `http://localhost:4040` |
| Historique Spark | `http://localhost:18080` |
| Console MinIO | `http://localhost:9001` |
| Identifiants MinIO | `minioadmin` / `minioadmin` |
| JupyterLab | `http://localhost:8888` |
| Kafka depuis l'hôte | `localhost:9092` |

Commande de reproduction complète :

```powershell
cd C:\Users\pc\Desktop\5dev3\BigData
.\run_pipeline.ps1
```

Fichiers principaux :

| Fichier | Contenu |
|---|---|
| `docker-compose.yml` | Définition des services |
| `docker/spark/Dockerfile` | Image Spark avec GraphFrames, Delta et S3A |
| `producer.py` | Génération des événements |
| `scripts/partie1_cluster.py` … `partie4_graphframes.py` | Traitements |
| `docs/RAPPORT.pdf` | Rapport de 10 pages |
| `docs/JOURNAL.md` | Historique des modifications |
| `docs/logs/` | Logs d'exécution |
| `docs/screenshots/` | Captures |

# 15. Synthèse

Le projet consiste à déployer une plateforme **Spark + Kafka + MinIO**, à générer un jeu de données de **149 176 événements**, puis à le traiter de six manières différentes : vérification du cluster, RDD, DataFrames/SQL, graphes et deux traitements en streaming (Parties 5 et 6).

Les résultats obtenus sont cohérents entre les méthodes : les agrégations RDD et DataFrame donnent les mêmes chiffres, et les calculs sur graphe sont vérifiés par une méthode classique.

La limite principale est que les données sont simulées. Le traitement temps réel est intégré : Kafka alimente Structured Streaming, qui écrit les couches Bronze, Silver et Gold (Delta Lake).
