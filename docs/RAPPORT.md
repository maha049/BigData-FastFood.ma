# Rapport — Projet Écosystème Big Data 2

## Pipeline temps réel avec Spark et Kafka : analyse des commandes FastFood.ma

**Jalons 1 et 2 — Parties 1 à 6 (batch, graphes et streaming)**

- **Module :** Écosystème Big Data 2 — 5ᵉ année EMSI
- **Année universitaire :** 2026-2027
- **Binôme :** Maha Helali & Ziad Soulami

---

## Sommaire

1. [Introduction et architecture](#1-introduction-et-architecture)
2. [Partie 1 — Cluster Spark et positionnement](#2-partie-1--cluster-spark-et-positionnement)
3. [Partie 2 — Traitement batch avec SparkCore (RDD)](#3-partie-2--traitement-batch-avec-sparkcore-rdd)
4. [Partie 3 — Spark SQL et DataFrames](#4-partie-3--spark-sql-et-dataframes)
5. [Partie 4 — Analyse de graphes avec GraphFrames](#5-partie-4--analyse-de-graphes-avec-graphframes)
6. [Partie 5 — Structured Streaming depuis Kafka](#6-partie-5--structured-streaming-depuis-kafka)
7. [Partie 6 — Pipeline de production Spark-Kafka](#7-partie-6--pipeline-de-production-spark-kafka)
8. [Conclusion](#8-conclusion)
9. [Annexe — Commandes et captures](#9-annexe--commandes-et-captures)

---

## 1. Introduction et architecture

FastFood.ma est une plateforme fictive de livraison de repas opérant à
Casablanca, Rabat, Marrakech et Tanger. La direction souhaite suivre en continu
le volume de commandes, le chiffre d'affaires (CA) et les retards de livraison
par ville afin de réaffecter les livreurs aux zones en tension.

Le pipeline déployé est le suivant :

```
producer.py ──▶ Kafka (topic orders, 3 partitions) ──▶ Spark 3.5 ──▶ MinIO (S3)
                                                          │
                                          ┌───────────────┼───────────────┐
                                       Bronze           Silver           Gold
                                    (JSON brut)   (Parquet nettoyé)  (agrégats)
```

| Couche | Contenu | Format |
|---|---|---|
| **Bronze** | `orders_history.jsonl`, flux brut `orders_raw` | JSON |
| **Silver** | commandes nettoyées, dédoublonnées, enrichies | Parquet partitionné |
| **Gold** | KPI agrégés (CA, paniers, PageRank…) | Parquet / Delta Lake |

L'environnement est entièrement conteneurisé (`docker-compose.yml`) :
Kafka en mode KRaft, un Spark Master et deux Workers standalone, MinIO, un
serveur d'historique Spark et Jupyter Lab.

---

## 2. Partie 1 — Cluster Spark et positionnement

### 2.1 Mise en place

Le cluster est déployé par `docker-compose.yml` : Kafka KRaft (topic `orders`,
**3 partitions**), Spark 3.5.1 **standalone** (1 Master + **2 Workers** de
2 cœurs et 2 Go, soit **4 slots**), MinIO (bucket `lake` avec `bronze/`,
`silver/`, `gold/`, `checkpoints/` et le référentiel `restaurants.json`),
History Server et Jupyter Lab.

| Information | Valeur |
|---|---|
| Version de Spark | 3.5.1 |
| Master | `spark://spark-master:7077` |
| appName | `FastFood-Partie1-Cluster` |
| `sc.defaultParallelism` | **4** (2 workers × 2 cœurs) |
| Application ID | `app-20261202161533-0002` |

> **Captures :** `01_spark_master_2_workers.png` — UI du master sur
> <http://localhost:18081> avec **2 Workers actifs** ; `02_minio_bucket.png` —
> console MinIO et bucket `lake`.

### 2.2 Rôles et deux limites de Hadoop corrigées par Spark

| Composant | Rôle |
|---|---|
| **Driver** | exécute le `main()`, crée le `SparkContext`, construit le DAG, découpe en stages/tâches et rapatrie les résultats (`collect`, `count`). |
| **Executors** | JVM des workers : exécutent les tâches, cachent les partitions et renvoient les résultats au driver. |
| **Cluster Manager** | le Spark Master standalone (`spark-master:7077`) : enregistre les workers et alloue les executors (YARN/Kubernetes/Mesos en production, sans changer le code). |
| **SparkContext** | point d'entrée : connexion au cluster, création des RDD, suivi du lineage et coordination des jobs (un seul par JVM, d'où `getOrCreate()`). |

1. **Pas d'écriture disque entre les étapes.** MapReduce matérialise chaque
   sortie intermédiaire sur HDFS ; Spark garde les RDD en mémoire et enchaîne
   les opérateurs dans un même DAG. Les 50 000 commandes (Partie 2) et les
   10 itérations de PageRank (Partie 4) en profitent directement.
2. **Modèle souple et optimisé.** Là où MapReduce impose des jobs
   `map → reduce` chaînés, Spark offre une API paresseuse unifiée (`map`,
   `filter`, `join`, SQL, DataFrames) et l'optimiseur **Catalyst** : la
   jointure commandes × restaurants (Partie 3) tient dans un seul job.

La **tolérance aux pannes par lineage** s'ajoute à cela : une partition perdue
est recalculée depuis ses parents, sans réplication des données intermédiaires.

---

## 3. Partie 2 — Traitement batch avec SparkCore (RDD)

### 3.1 Démarche

```python
raw      = sc.textFile("s3a://lake/bronze/history/orders_history.jsonl")
events   = raw.map(parse_line).filter(lambda e: e is not None)
delivered= events.filter(lambda e: e["status"] == "DELIVERED")

# CA par ville
ca = delivered.map(lambda e: (e["city"], e["amount_mad"])) \
              .reduceByKey(lambda a, b: a + b)

# Panier moyen en un seul passage
stats = delivered.map(lambda e: (e["city"], (e["amount_mad"], 1))) \
                 .aggregateByKey((0.0, 0),
                                 lambda acc, v: (acc[0] + v[0], acc[1] + v[1]),
                                 lambda a, b: (a[0] + b[0], a[1] + b[1]))

# Top 5 restaurants
top5 = delivered.map(lambda e: (e["restaurant_id"], 1)) \
                .reduceByKey(lambda a, b: a + b) \
                .takeOrdered(5, key=lambda kv: -kv[1])
```

### 3.2 Résultats

Résultats observés sur 149 176 événements (dont 45 018 commandes livrées),
identiques entre l'API RDD et les contrôles DataFrames de la Partie 3 :

| Ville | CA total (MAD) | Panier moyen (MAD) |
|---|---:|---:|
| Casablanca | 4 085 430,04 | 226,75 |
| Marrakech | 2 054 178,97 | 226,73 |
| Tanger | 2 046 944,80 | 228,28 |
| Rabat | 2 040 312,27 | 227,36 |

| Rang | Restaurant | Commandes livrées |
|---:|---|---:|
| 1 | R-155 | 269 |
| 2 | R-137 | 262 |
| 3 | R-076 | 255 |
| 4 | R-154 | 254 |
| 5 | R-140 | 254 |

> **Capture :** `docs/screenshots/03_dag_parties2_3.png` — à gauche le DAG
> `reduceByKey` + `sortBy` et le tableau des stages (Partie 2), à droite le plan
> SQL de la jointure avec `BroadcastHashJoin` (Partie 3). History Server
> <http://localhost:18080>.

### 3.3 Transformations (paresseuses) et actions

| Opération | Type | Rôle |
|---|---|---|
| `textFile` | Transformation | Crée un RDD à partir du fichier |
| `map(parse_line)` | Transformation | Parse chaque ligne JSON |
| `filter(is_delivered)` | Transformation | Garde les commandes `DELIVERED` |
| `map(city_amount)` | Transformation | Prépare les paires `(ville, montant)` |
| `reduceByKey(add)` | Transformation **large** | Agrège le CA par ville (shuffle) |
| `aggregateByKey(...)` | Transformation **large** | Panier moyen en un passage (shuffle) |
| `sortBy` / `takeOrdered` | Transformation + action | Top 5 restaurants |
| `count()` | **Action** | Matérialise et compte |
| `collect()` | **Action** | Rapatrie les résultats au driver |

Tant qu'aucune action n'est appelée, Spark ne fait rien : il construit seulement
le **DAG** (évaluation paresseuse). C'est ce qui permet à Catalyst/au moteur de
planifier et d'optimiser l'ensemble avant exécution.

### 3.4 DAG, stages et shuffle

Le calcul du CA par ville déclenche un job composé de **deux stages** :

1. **Stage 0 (narrow)** : lecture du fichier, `map`, `filter`, puis
   **combinaison locale** des paires `(ville, montant)` dans chaque partition.
   Aucun échange réseau : chaque tâche traite ses partitions localement.
2. **Stage 1 (wide)** : `reduceByKey` doit regrouper toutes les valeurs d'une
   même ville sur la même partition. C'est un **shuffle** : les données sont
   partitionnées par `hash(city)`, écrites sur disque, puis relues par les
   tâches de réduction qui somment les montants.

`reduceByKey` réalise une **combinaison côté map** (`combineByKey`) avant le
shuffle : au lieu d'envoyer chaque montant, chaque partition envoie déjà une
somme partielle par ville. On réduit fortement le volume échangé. Le shuffle
reste l'opération la plus coûteuse (sérialisation, réseau, disque) ; c'est
pourquoi on limite le nombre de `groupByKey`/`reduceByKey` inutiles.

### 3.5 Lineage et tolérance aux pannes

`toDebugString()` affiche la chaîne des transformations qui ont produit le RDD.
Chaque RDD connaît ses parents et la fonction appliquée. Si une partition est
perdue (executor en panne, donnée évincée), Spark **recalcule uniquement cette
partition** en rejouant le lineage depuis la source (ou depuis un checkpoint /
un cache). Il n'y a donc pas besoin de répliquer les données intermédiaires :
la tolérance aux pannes est obtenue par **recalcul déterministe**, ce qui est
particulièrement adapté à un lac de données rejouable comme la couche Bronze.

---

## 4. Partie 3 — Spark SQL et DataFrames

### 4.1 Schéma explicite (sans inférence)

```python
ORDERS_SCHEMA = StructType([
    StructField("order_id",      StringType(),  False),
    StructField("restaurant_id", StringType(),  False),
    StructField("customer_id",   StringType(),  False),
    StructField("city",          StringType(),  True),
    StructField("status",        StringType(),  True),
    StructField("amount_mad",    DoubleType(),  True),
    StructField("items_count",   IntegerType(), True),
    StructField("distance_km",   DoubleType(),  True),
    StructField("courier_id",    StringType(),  True),
    StructField("event_time",    TimestampType(), True),
])

orders = spark.read.schema(ORDERS_SCHEMA).json(ORDERS_HISTORY)
```

Le schéma explicite évite le **scan d'inférence** (qui lit le fichier une
seconde fois), garantit les types (notamment `event_time` et `amount_mad`) et
échoue tôt en cas de donnée non conforme.

### 4.2 CA par ville : DataFrame vs SQL

**API DataFrame :**

```python
delivered.groupBy("city").agg(
    F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
    F.count("*").alias("nb_commandes")
).orderBy(F.desc("ca_mad")).show()
```

**SQL :**

```python
delivered.createOrReplaceTempView("orders_delivered")
spark.sql("""
    SELECT city, ROUND(SUM(amount_mad), 2) AS ca_mad, COUNT(*) AS nb_commandes
    FROM orders_delivered
    GROUP BY city
    ORDER BY ca_mad DESC
""").show()
```

Les deux formulations produisent **le même plan physique** : `createOrReplaceTempView`
n'est qu'un alias, et `spark.sql` passe par le même parseur, le même analyseur
et le même optimiseur Catalyst que l'API DataFrame.

> **Résultat :** tableau identique à celui de la Partie 2 (voir
> `docs/logs/partie3.log`).

### 4.3 Jointure et CA par catégorie / ville

```python
joined = delivered.join(restos, on="restaurant_id", how="left")
ca_cat = joined.groupBy("city", "category").agg(
    F.round(F.sum("amount_mad"), 2).alias("ca_mad")
)
```

La jointure est une **jointure stream/static** (référentiel de 200 lignes). Le
référentiel est minuscule : Catalyst choisit un **BroadcastHashJoin** (voir
4.6), ce qui évite de shuffler la grande table des commandes.

> **Résultat :** tableau `(ville, catégorie) → CA` dans
> `docs/logs/partie3.log`.

### 4.4 UDF `distance_band` vs `when/otherwise`

```python
# UDF Python
band_udf = udf(lambda d: "court" if d < 2 else ("moyen" if d <= 5 else "long"),
               StringType())

# Équivalent natif
band = (F.when(F.col("distance_km") < 2, "court")
         .when(F.col("distance_km") <= 5, "moyen")
         .otherwise("long"))
```

**Pourquoi `when/otherwise` est plus performant :**

1. Une UDF Python est une **boîte noire** pour Catalyst : il ne peut ni la
   fusionner avec d'autres opérateurs, ni la pousser dans le scan, ni la
   simplifier.
2. Chaque appel d'UDF traverse la frontière **JVM ↔ Python** (sérialisation
   Py4J, démarrage de workers Python) pour **chaque ligne** : coût fixe élevé.
3. `when/otherwise` est une **expression native** du plan, compilée par
   **Tungsten** (codegen) et exécutée dans la JVM, avec un traitement
   vectorisé/colonnaire.

> **Mesures :** `docs/logs/partie3.log` — UDF Python **0,992 s** contre
> `when/otherwise` **0,688 s** (meilleur sur 3 essais), soit **×1,44** en faveur
> de l'expression native. L'écart confirme l'avantage du codegen Tungsten et
> l'absence d'aller-retour JVM ↔ Python.

### 4.5 Écriture Parquet partitionnée (couche Silver)

```python
silver.write.mode("overwrite").partitionBy("city") \
      .parquet("s3a://lake/silver/orders_history/")
```

Organisation obtenue dans MinIO :

```
lake/silver/orders_history/
├── city=Casablanca/part-*.snappy.parquet
├── city=Rabat/part-*.snappy.parquet
├── city=Marrakech/part-*.snappy.parquet
└── city=Tanger/part-*.snappy.parquet
```

Le format **Parquet** est columnar et compressé (Snappy) : il ne lit que les
colonnes nécessaires et applique le **predicate pushdown**. Le partitionnement
par `city` permet le **partition pruning** : une requête filtrée sur une ville
ne lit que le répertoire correspondant.

> **Capture :** `docs/screenshots/04_parquet_silver.png` —
> `mc ls -r local/lake/silver/orders_history/`.

### 4.6 `explain(True)` — plans logique, optimisé et physique

`explain(True)` affiche quatre blocs :

1. **Parsed Logical Plan** : arbre non résolu (noms de colonnes non vérifiés) ;
2. **Analyzed Logical Plan** : arbre résolu (types, colonnes, catalogue) ;
3. **Optimized Logical Plan** : plan réécrit par **Catalyst** (prédicats poussés,
   colonnes inutiles éliminées, constant folding) ;
4. **Physical Plan** : stratégie d'exécution retenue.

Avec un référentiel de 200 lignes (bien en dessous du seuil
`spark.sql.autoBroadcastJoinThreshold` de 10 Mo), Catalyst choisit un
**BroadcastHashJoin** : la petite table est diffusée à tous les executors, puis
hachée en local pour la jointure, sans shuffle de la table des commandes. Si le
référentiel dépassait le seuil, on obtiendrait un **SortMergeJoin** (tri + tri
+ shuffle des deux côtés sur la clé `restaurant_id`).

> **Capture :** `docs/screenshots/05_explain_partie3.png` — sortie de
> `explain(True)` commentée.

### 4.7 RDD vs DataFrame vs Dataset

| Critère | RDD | DataFrame | Dataset |
|---|---|---|---|
| Niveau | Bas niveau | Haut niveau | Haut niveau |
| Schéma | Non (objets Python/Row) | Oui | Oui, typé |
| Optimisation | Manuelle | **Catalyst + Tungsten** | **Catalyst + Tungsten** |
| Typage | Dynamique | Dynamique (runtime) | **Statique** (Scala/Java) |
| API Python | Oui | Oui | Non exposée (DataFrame) |
| Cas d'usage | Contrôle fin, données non structurées | SQL/agrégations, ETL | Pipelines typés Scala/Java |

**Mesures** (`docs/logs/partie3.log`) : sur le même calcul de CA par ville, le
DataFrame prend **0,670 s** contre **1,039 s** pour le RDD Python, soit un
rapport **×1,55**. Le RDD paie la sérialisation Py4J et l'exécution de lambdas
Python ligne par ligne, tandis que le DataFrame bénéficie du plan optimisé par
Catalyst et du codegen Tungsten. En PySpark, le **Dataset typé n'est pas
exposé** : on utilise des DataFrames (qui sont des `Dataset[Row]` côté JVM).

---

## 5. Partie 4 — Analyse de graphes avec GraphFrames

### 5.1 Modèle du graphe

À partir des commandes `DELIVERED` de la couche Silver :

- **Sommets** : clients (`id = customer_id`, `type = client`) et restaurants
  (`id = restaurant_id`, `type = restaurant`, avec `city` et `category`) ;
- **Arêtes** : une arête `client → restaurant` par couple, portant
  `nb_orders` (nombre de commandes) et `amount` (montant total).

```python
g = GraphFrame(vertices, edges)
```

| Élément | Valeur |
|---|---:|
| Sommets | 10 079 |
| Arêtes | 43 707 |
| Clients | 9 879 |
| Restaurants | 200 |

### 5.2 Degrés

- **`inDegrees`** : pour un restaurant, nombre de clients distincts (car les
  arêtes sont agrégées par couple client/restaurant). Top 10 des restaurants
  les plus fréquentés en clients uniques.
- **`outDegrees`** : pour un client, nombre de restaurants distincts fréquentés.
  Top 10 des clients les plus « explorateurs ».

**Top 10 restaurants par `inDegrees`** (clients distincts) :

| Rang | Restaurant | Ville | Clients |
|---:|---|---|---:|
| 1 | R-155 — Le Comptoir Vert | Rabat | 258 |
| 2 | R-137 — Wok To Walk | Casablanca | 254 |
| 3 | R-076 — Pizza Hut | Casablanca | 248 |
| 4 | R-167 — Le Camion Burger | Casablanca | 247 |
| 5 | R-003 — Dragon d'Or | Rabat | 246 |
| 6 | R-123 — O'Tacos | Casablanca | 244 |
| 7 | R-092 — Le Coq Doré | Rabat | 243 |
| 8 | R-154 — Tacos King | Casablanca | 243 |
| 9 | R-045 — Dragon d'Or | Tanger | 242 |
| 10 | R-049 — Domino's | Casablanca | 242 |

**Top 10 clients par `outDegrees`** (restaurants distincts) : C-08200 et
C-08294 (14 restaurants) ; C-01299, C-04709, C-04828, C-06748 et C-09524 (13) ;
C-02056, C-02283 et C-02627 (12).

> Résultats complets dans `docs/logs/partie4.log` et
> `docs/screenshots/06_pagerank_partie4.png`.

### 5.3 PageRank et comparaison avec la Partie 2

```python
pr = g.pageRank(resetProbability=0.15, maxIter=10)
```

Avec `resetProbability = 0.15`, le facteur d'amortissement est
`d = 1 − 0.15 = 0.85`. À chaque itération :

```
PR(v) = (1 − d)/N + d · Σ_{u → v} PR(u) / outDeg(u)
```

**Comparaison avec le top 5 « volume » de la Partie 2.** Le top 5 de la
Partie 2 classe les restaurants par **nombre de commandes livrées**. PageRank
classe par **importance structurelle** : un restaurant est important s'il est
fréquenté par des clients eux-mêmes connectés à de nombreux restaurants. Un
restaurant avec un fort volume mais des clients « mono-restaurant » peut donc
être moins bien classé, tandis qu'un restaurant plus petit mais au cœur d'un
réseau dense remonte. Les deux classements ne mesurent pas la même chose :
volume d'activité vs centralité dans le graphe client-restaurant.

**Top 10 PageRank observé** :

| Rang | Restaurant | Ville | PageRank |
|---:|---|---|---:|
| 1 | R-155 — Le Comptoir Vert | Rabat | 28,148 |
| 2 | R-010 — Dar Tajine | Casablanca | 27,870 |
| 3 | R-092 — Le Coq Doré | Rabat | 27,390 |
| 4 | R-137 — Wok To Walk | Casablanca | 27,250 |
| 5 | R-180 — Poulet Braisé | Marrakech | 27,200 |
| 6 | R-138 — Tacos King | Tanger | 27,119 |
| 7 | R-200 — Le Coq Doré | Tanger | 26,715 |
| 8 | R-065 — KFC | Marrakech | 26,701 |
| 9 | R-167 — Le Camion Burger | Casablanca | 26,406 |
| 10 | R-017 — Pizza Roma | Casablanca | 26,328 |

R-155 et R-137 figurent dans les deux classements ; R-010, R-092 et R-180
remontent en PageRank sans être dans le top 5 volume, ce qui illustre la
différence entre volume et centralité.

### 5.4 Composantes connexes

```python
sc.setCheckpointDir("s3a://lake/checkpoints/graph")
cc = g.connectedComponents()
```

`connectedComponents()` étiquette chaque sommet par l'identifiant de sa
composante (plus petit id atteignable). On obtient le **nombre de composantes**
et la **taille de la plus grande**. Dans un graphe biparti construit sur des
clients et des restaurants actifs, on observe généralement une **composante
géante** (la majorité des clients/restaurants sont reliés via des commandes
communes) et quelques petites composantes isolées.

> **Résultat observé :** **1 seule composante connexe** regroupant les
> **10 079 sommets**. Le graphe client-restaurant est donc entièrement connecté :
> chaque client et chaque restaurant sont reliés, directement ou indirectement,
> au reste du réseau via les commandes partagées. Détails dans
> `docs/logs/partie4.log`.

### 5.5 Motifs et recommandation

```python
motifs = (g.find("(c)-[e1]->(r1); (c)-[e2]->(r2)")
           .filter("r1.category = r2.category AND r1.id < r2.id"))
```

Ce motif trouve les clients ayant commandé dans **deux restaurants différents
de la même catégorie** (le filtre `r1.id < r2.id` évite les doublons
symétriques). On en déduit une recommandation simple : pour un client, choisir
sa **catégorie préférée** (celle où il a fréquenté le plus de restaurants
distincts), puis lui proposer un restaurant de cette catégorie qu'il **n'a pas
encore commandé**. C'est une recommandation par **filtrage collaboratif
implicite** très simple, sans score de similarité.

> **Résultat observé :** **11 394 motifs** client / deux restaurants de même
> catégorie. Exemple : C-08703 a commandé chez R-050 et R-154 (tacos). Les
> recommandations générées proposent à chaque client un restaurant de sa
> catégorie préférée qu'il n'a pas encore visité (ex. C-00001 → R-014, sushi à
> Casablanca). Détails dans `docs/logs/partie4.log`.

### 5.6 `aggregateMessages` et vérification

```python
from graphframes.lib import AggregateMessages as AM

ca = g.aggregateMessages(
    F.sum(AM.msg).alias("ca_total"),
    sendToDst=AM.edge["amount"],
)
```

Chaque arête envoie son montant (`amount`) vers sa destination (le
restaurant). La somme des messages reçus par un sommet restaurant donne le CA
total reçu de ses clients. On vérifie par un simple
`edges.groupBy("dst").agg(sum("amount"))` : les deux résultats coïncident.
Sur les **200 restaurants** comparés, **aucun écart supérieur à 0,01 MAD**
n'a été relevé (le plus gros CA est celui de R-155 avec 61 274,20 MAD).

### 5.7 GraphX vs GraphFrames — et le modèle Pregel

| Critère | GraphX | GraphFrames |
|---|---|---|
| API | RDD (`Graph[VD, ED]`) | DataFrame |
| Langage | **Scala uniquement** | Python, Scala, Java |
| Optimisation | Manuelle | **Catalyst** |
| Requêtes de motifs | Non | **Oui (`find`)** |
| Intégration SQL | Limitée | **Native** |
| Performance brute | Très élevée | Élevée (suffisante ici) |

**Pourquoi GraphFrames en PySpark ?** GraphX n'a pas de binding Python et
repose sur des RDD Scala. GraphFrames expose une API DataFrame, donc utilisable
depuis PySpark, avec en plus les **requêtes de motifs** et l'optimisation
Catalyst. C'est le choix pragmatique pour ce projet.

**Principe du modèle Pregel.** Pregel est un modèle **centré sommet**, itératif
en **supersteps** :

1. chaque sommet reçoit les messages de ses voisins du superstep précédent ;
2. il met à jour sa valeur avec une fonction de calcul ;
3. il envoie des messages à ses voisins pour le superstep suivant ;
4. on s'arrête quand aucun message n'est émis ou après un nombre maximal
   d'itérations.

PageRank et `aggregateMessages` reposent sur ce modèle : PageRank propage les
scores le long des arêtes à chaque itération ; `aggregateMessages` fait un seul
superstep de propagation (montant envoyé vers la destination, puis somme).

---

## 6. Partie 5 — Structured Streaming depuis Kafka

### 6.1 Lecture du topic et parsing typé

Le producteur a été lancé à **20 événements/s**
(`producer.py --mode kafka --rate 20 --duration 1700`) sur le topic `orders`
(3 partitions). Le flux est lu sans fin :

```python
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "orders")
       .option("startingOffsets", "earliest").load())

parsed = raw.select(
    F.from_json(F.col("value").cast("string"), ORDERS_RAW_SCHEMA).alias("o"),
    "offset", "timestamp"
).select("o.*", F.to_timestamp("o.event_time", TS).alias("event_time"))
```

`from_json` réutilise le `StructType` de la Partie 3 : aucun scan d'inférence,
types garantis, et un JSON invalide produit des colonnes nulles (filtrées
ensuite).

### 6.2 Quatre requêtes simultanées

| Requête | Mode | Sink | Rôle |
|---|---|---|---|
| `q5_raw_console` | append | console | flux parsé (offset, ville, statut, montant) |
| `q5_bronze_raw` | append | texte S3A | JSON brut dans `bronze/orders_raw` |
| `q5_counts_city_status` | complete | console | commandes par ville et statut |
| `q5_window_watermark` | update | console | fenêtre 10 min + watermark 10 min |

La requête Bronze possède un **checkpoint durable** dans MinIO
(`checkpoints/partie5_bronze`) : elle peut être arrêtée et reprise. Les requêtes
console utilisent un checkpoint temporaire local, supprimé à l'arrêt : leur état
n'est pas durable. Le sink texte n'écrit qu'une colonne `value` (le JSON
d'origine), ce qui préserve la couche Bronze exactement comme Kafka l'a reçue.

### 6.3 Micro-batches observés

Sur 90 s, `q5_raw_console` (15 s) affiche **6 micro-batches** (Batch 0 à 5) ;
le dernier traite **1 999 lignes**. Le sink Bronze valide 7 commits et
**13 988 lignes** (`offsets/0..6`, `commits/0..6`). L'agrégat `complete`
(30 s) affiche 3 batches ; exemple du Batch 2 (5 995 événements retenus) :

| Ville | CREATED | PICKED_UP | DELIVERED | CANCELLED |
|---|---:|---:|---:|---:|
| Casablanca | 897 | 659 | 569 | 304 |
| Rabat | 443 | 356 | 315 | 114 |
| Marrakech | 421 | 348 | 312 | 108 |
| Tanger | 416 | 315 | 295 | 123 |

### 6.4 Watermark : que devient un événement en retard ?

`withWatermark("event_time", "10 minutes")` fixe le seuil à
`max(event_time) − 10 min`. Un événement dont `event_time` est antérieur à ce
seuil est **trop tardif** :

- il est **ignoré** par l'agrégation stateful (`q5_window_watermark`) : sa
  fenêtre est déjà close, la ligne n'est jamais émise ;
- il **reste** dans Bronze (`q5_bronze_raw`) : le lac conserve la donnée brute,
  rejouable en batch.

Le producteur injecte ~5 % de retards, et le rejeu depuis `earliest` ajoute
l'historique du topic. Le Bronze contient **4 155 événements à plus de 10 min**
de retard par rapport au maximum observé (14:18:03), donc sous le watermark
(14:08:03). Exemple réel à **15,1 min** : `ORD-0000515` (Casablanca, CREATED,
14:02:58) ; sa fenêtre est close, il est donc exclu des KPI calculés en
streaming mais reste dans `bronze/orders_raw` (preuve :
`docs/logs/retard15.log`).

| order_id | Ville | Statut | event_time | Retard |
|---|---|---|---:|---:|
| ORD-0000515 | Casablanca | CREATED | 14:02:58 | **15,1 min** |
| ORD-0000193 | Rabat | DELIVERED | 13:50:01 | 28,0 min |
| ORD-0000350 | Tanger | PICKED_UP | 13:50:45 | 27,3 min |
| ORD-0000491 | Casablanca | PICKED_UP | 13:51:06 | 27,0 min |

En mode `update`, les fenêtres modifiées sont réaffichées ; en `append`, Spark
attend la fin de fenêtre (≈ 10 min de temps d'événement) avant d'émettre.

### 6.5 Source → transformation → sink

Un flux structuré est une **table infinie** : chaque micro-batch ajoute des
lignes à la source Kafka, les transformations produisent une table résultat, et
le sink matérialise les nouvelles lignes. Le **micro-batch**
(`trigger(processingTime="15 seconds")`) traite des lots à intervalle fixe ; le
**traitement continu** (`trigger(continuous="1 second")`) réduit la latence mais
ne supporte pas les fenêtres stateful dans Spark 3.5. Modes de sortie :
`append` (nouvelles lignes), `update` (lignes modifiées), `complete` (table
entière, réservé aux agrégats).

---

## 7. Partie 6 — Pipeline de production Spark-Kafka

### 7.1 Nettoyage, enrichissement et couche Silver

```python
stream = parsed.withWatermark("event_time", "10 minutes") \
    .dropDuplicates(["order_id", "status"]) \
    .withColumn("event_date", F.to_date("event_time"))

enriched = stream.join(F.broadcast(restaurants), "restaurant_id", "left") \
    .withColumn("distance_band", when(...).when(...).otherwise(...))
```

- **Dédoublonnage** : `dropDuplicates(["order_id", "status"])` élimine les
  doublons du générateur (~2 %) ; le watermark borne l'état conservé.
- **Jointure stream-static** : le référentiel `restaurants.json` (200 lignes)
  est lu en batch, diffusé (`broadcast`) et joint au flux ; la table de
  référence n'est pas shufflée à chaque batch.
- **Silver** : Parquet partitionné par `city` puis `event_date` dans
  `silver/orders_clean/`, avec checkpoint dédié.

Le run a produit **27 598 lignes** dans Silver : Casablanca 11 025, Rabat 5 682,
Marrakech 5 454 et Tanger 5 437. La jointure renseigne bien les colonnes
`restaurant_name` et `category` (ex. `ORD-0005692` → Five Guys Casablanca #059,
burger, distance `moyen`).

### 7.2 Trois fenêtres

| Fenêtre | Agrégat | Exemple observé |
|---|---|---|
| Tumbling 10 min par ville | commandes, CA, panier moyen, annulations | 14:00–14:10, Casablanca : **1 844 commandes**, 407 654,77 MAD, panier 221,07 MAD, 224 annulées |
| Sliding 10 min / pas 5 min | taux d'annulation | 14:00–14:10 : Casablanca 224 annulations sur 1 844 commandes, **12,15 %** ; Tanger 90 sur 865, **10,40 %** |
| Session 5 min par `courier_id` | durée de session | L-CAS-13 : 13:58:47 → 14:47:29, **48,7 min**, 291 commandes, 66 722,02 MAD |

La fenêtre **session** (`F.session_window("event_time", "5 minutes")`) découpe
l'activité d'un livreur en périodes séparées par plus de 5 min d'inactivité ;
on obtient durée, commandes et CA par session (exemple recalculé sur Silver
avec le même découpage).

### 7.3 Sink Gold Delta et historique

Les KPI tumbling sont écrits en **Delta Lake** dans `gold/kpi_city_10min/`
(`outputMode("append")`, checkpoint dédié). La table est ACID : chaque
micro-batch crée une nouvelle version. Relecture batch :

```python
gold = spark.read.format("delta").load("s3a://lake/gold/kpi_city_10min")
spark.sql("DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min`").show()
```

La table contient **40 lignes** sur 11 fenêtres de 10 min (les fenêtres à faible
volume ne contiennent que quelques villes). `DESCRIBE HISTORY` renvoie
**35 versions (0 à 34)**, toutes `STREAMING UPDATE`, avec `outputMode -> Append`
et un `epochId` par micro-batch. Extrait :

| version | horodatage | opération | epochId |
|---:|---|---|---:|
| 34 | 17:08:07 | STREAMING UPDATE | 34 |
| 33 | 17:07:38 | STREAMING UPDATE | 33 |
| 32 | 17:07:07 | STREAMING UPDATE | 32 |
| 31 | 17:06:37 | STREAMING UPDATE | 31 |
| 30 | 17:06:08 | STREAMING UPDATE | 30 |

### 7.4 Reprise, offsets et exactly-once

Le script exécute **deux cycles** : streaming, arrêt des requêtes, **2 min de
pause** (le producteur continue), puis redémarrage avec les mêmes checkpoints.

- **Cycle 1** : ~2 000 événements par micro-batch ; `offsets/14` finit à
  p0 = 9 985, p1 = 9 777, p2 = 10 216.
- **Pause** : les messages restent dans Kafka (rétention).
- **Cycle 2** : le batch 15 repart de ces offsets et atteint p0 = 10 651,
  p1 = 10 428, p2 = 10 897 (+666, +651, +681) : aucun saut ni retraitement.
- **35 fichiers `offsets/0..34`** : la numérotation continue après l'arrêt.

Le comptage des fichiers Silver confirme la reprise sans perte :

| Étape | Micro-batches | Lignes Silver |
|---|---|---:|
| Avant redémarrage (cycle 1) | 0 → 14 | 15 674 |
| Après redémarrage (cycle 2) | 15 → 34 | 11 924 |
| **Total relu** | 0 → 34 | **27 598** |

15 674 + 11 924 = 27 598 : **aucune ligne perdue ni dupliquée**. Ce comptage est
reconstruit par `scripts/verify_reprise.py` à partir de `_spark_metadata/N`
(association fichier Parquet → batch) et du contenu des fichiers ; la capture 11
montre les offsets et le résultat.

`kafka-consumer-groups.sh --describe` ne montre **aucun groupe Spark** :
Structured Streaming gère les offsets dans son checkpoint, pas dans les commits
de groupe Kafka. Un consommateur classique (`--group verif`) apparaît, lui,
avec ses `CURRENT-OFFSET` et son `LAG`.

**Exactly-once** exige trois propriétés :

1. **source rejouable** : Kafka conserve les offsets, on peut relire après
   incident ;
2. **checkpoint atomique** : offsets et état sont validés ensemble ;
3. **sink idempotent ou transactionnel** : Delta Lake est transactionnel (commit
   ACID) ; le sink fichier s'appuie sur le checkpoint et `_spark_metadata` pour
   ne pas réécrire un batch validé.

Un **sink console** ne garantit rien : il n'a ni état ni offset persistant, et
une reprise peut perdre ou dupliquer l'affichage. C'est un outil de diagnostic,
pas un sink de production.

---

## 8. Conclusion

Les deux jalons livrent une plateforme Big Data complète et reproductible :
cluster **Spark standalone** (1 master, 2 workers) supervisé par l'UI ;
traitement **batch RDD** (DAG, shuffle, lineage) ; analyse **DataFrame/SQL**
optimisée par Catalyst avec écriture **Parquet partitionnée** ; analyse de
**graphes** GraphFrames (degrés, PageRank, composantes, motifs,
`aggregateMessages`) ; pipeline **temps réel** Kafka → Bronze → Silver → Gold
Delta avec watermark, fenêtres, dédoublonnage et reprise sur checkpoint.

Les mesures confirment l'intérêt de l'API structurée (DataFrame **×1,55** plus
rapide que le RDD Python, `when/otherwise` **×1,44** plus rapide que l'UDF),
l'apport de Spark face à MapReduce (mémoire, DAG, lineage) et la robustesse du
couple **checkpoint + sink transactionnel** pour l'exactly-once.

---

## 9. Annexe — Commandes et captures

### Commandes utiles

```bash
docker compose up -d --build
docker compose exec jupyter python3 /opt/workspace/producer.py --mode file --n 50000
docker compose exec minio-client mc cp /data/orders_history.jsonl \
  local/lake/bronze/history/orders_history.jsonl
for p in partie1_cluster partie2_rdd partie3_sql partie4_graphframes; do
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/workspace/scripts/$p.py
done
docker compose exec jupyter python3 /opt/workspace/producer.py \
  --mode kafka --rate 20 --duration 1700
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie5_streaming.py \
  --duration 90 --reset
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie6_pipeline.py \
  --duration 600 --pause 120 --reset
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:29092 --describe --group verif
docker compose exec minio-client mc ls -r local/lake/
```

### Captures d'écran essentielles

| # | Capture | Fichier |
|---|---|---|
| 1 | Spark Master UI avec 2 Workers actifs | `01_spark_master_2_workers.png` |
| 2 | Bucket `lake` dans la console MinIO | `02_minio_bucket.png` |
| 3 | DAG et stages (Parties 2 et 3) | `03_dag_parties2_3.png` |
| 4 | Parquet Silver partitionné par ville | `04_parquet_silver.png` |
| 5 | Sortie de `explain(True)` (Partie 3) | `05_explain_partie3.png` |
| 6 | Top 10 PageRank + composantes connexes (Partie 4) | `06_pagerank_partie4.png` |
| 7 | `mc ls --recursive local/lake/` (bronze, silver, gold) | `07_mc_ls_lake.png` |
| 8 | Sink console de l'agrégat `complete` (3 micro-batches, Partie 5) | `08_sink_console_partie5.png` |
| 9 | `DESCRIBE HISTORY` de la table Delta Gold | `09_describe_history_gold.png` |
| 10 | `kafka-consumer-groups.sh --describe` (Partie 6) | `10_kafka_consumer_groups.png` |
| 11 | Checkpoints `offsets` + comptage avant/après (reprise) | `11_checkpoints_offsets.png` |

### Reproductibilité

Commandes complètes : `run_pipeline.ps1` / `run_pipeline.sh` ; logs dans `docs/logs/`.
