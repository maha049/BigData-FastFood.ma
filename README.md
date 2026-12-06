# Projet Écosystème Big Data 2 — FastFood.ma

Pipeline **Spark + Kafka + MinIO** pour l'analyse des commandes de la plateforme
fictive **FastFood.ma** (Casablanca, Rabat, Marrakech, Tanger).

Ce dépôt couvre les **Jalons 1 et 2 : Parties 1 à 6** (batch, graphes et streaming) :

| Partie | Thème | Script |
|---|---|---|
| 1 | Cluster Spark & positionnement | `scripts/partie1_cluster.py` |
| 2 | SparkCore / RDD | `scripts/partie2_rdd.py` |
| 3 | Spark SQL / DataFrames | `scripts/partie3_sql.py` |
| 4 | Graphes (GraphFrames) | `scripts/partie4_graphframes.py` |
| 5 | Structured Streaming Kafka | `scripts/partie5_streaming.py` |
| 6 | Pipeline de production Spark-Kafka | `scripts/partie6_pipeline.py` |

> 📓 **Suivi du projet :** l'historique complet des actions et des correctifs
> est consigné dans [`docs/JOURNAL.md`](docs/JOURNAL.md). Ce journal est mis à
> jour après **chaque** modification.

---

## 1. Architecture

```
                 ┌──────────────┐
 producer.py ──▶ │    Kafka     │  topic "orders" (3 partitions)
 (file/kafka)    │  (KRaft)     │
                 └──────┬───────┘
                        │
          ┌─────────────▼─────────────┐
          │   Spark 3.5 standalone    │
          │  Master + 2 Workers       │
          │  Batch / SQL / Graph      │
          │  Structured Streaming     │
          └─────────────┬─────────────┘
                        │  S3A
                 ┌──────▼───────┐
                 │    MinIO     │  bucket "lake"
                 │  bronze /    │
                 │  silver /    │
                 │  gold        │
                 └──────────────┘
```

Le même topic `orders` alimente deux usages : l'historique batch (Parties 2-4)
et le flux temps réel (Parties 5-6), qui écrit dans `bronze/orders_raw`,
`silver/orders_clean` puis la table Delta `gold/kpi_city_10min`.

Services Docker :

| Service | Rôle | Port(s) |
|---|---|---|
| `kafka` | Bus de messages KRaft | `9092` (hôte), `29092` (interne) |
| `kafka-init` | Création du topic `orders` (3 partitions) | — |
| `minio` | Stockage objet compatible S3 | `9000` (API), `9001` (console) |
| `minio-init` | Création du bucket `lake` + couches | — |
| `minio-client` | Conteneur `mc` persistant | — |
| `spark-master` | Spark Master + UI | `7077`, `18081` (UI), `4040` |
| `spark-worker-1/2` | 2 Workers (2 cœurs / 2 Go chacun) | `8081`, `8082` |
| `spark-history` | Spark History Server (DAG des jobs terminés) | `18080` |
| `jupyter` | Jupyter Lab + driver PySpark | `8888` |

---

## 2. Arborescence

```
fastfood-bigdata/
├── docker-compose.yml
├── docker/spark/
│   ├── Dockerfile              # Spark 3.5.1 + GraphFrames + Delta + S3A + Jupyter
│   ├── spark-defaults.conf
│   └── log4j2.properties
├── producer.py                 # générateur d'événements (file / kafka)
├── data/
│   ├── restaurants.json        # référentiel (200 restaurants)
│   └── orders_history.jsonl    # généré (non versionné)
├── scripts/
│   ├── common.py               # SparkSession, schémas, chemins du lac
│   ├── generate_restaurants.py
│   ├── partie1_cluster.py
│   ├── partie2_rdd.py
│   ├── partie3_sql.py
│   ├── partie4_graphframes.py
│   ├── partie5_streaming.py     # Structured Streaming Kafka (Bronze + KPI)
│   ├── partie6_pipeline.py      # pipeline de production (Silver, Gold Delta)
│   ├── verify_partie6.py        # relevé batch des résultats de la Partie 6
│   ├── export_report.py        # export Markdown -> PDF
│   ├── export_report_docx.py   # export Markdown -> Word
│   └── extract_images_text_docx.py  # extrait le texte des zones dessinées
├── docs/
│   ├── RAPPORT.md              # rapport (source)
│   ├── RAPPORT.pdf             # rapport final (couverture + 9 pages numérotées)
│   ├── RAPPORT.docx            # version Word du rapport (même contenu)
│   ├── RAPPORT (1).docx        # version Word retravaillée (texte des dessins extrait)
│   ├── RAPPORT (1) - avant extraction.docx  # sauvegarde de l'original
│   ├── EXPLICATION.md          # explication détaillée (source)
│   ├── EXPLICATION.pdf         # explication structurée en couleur (15 pages)
│   ├── MEMO_SOUTENANCE.md      # plan de démonstration et questions probables
│   ├── JOURNAL.md              # journal de bord (mis à jour à chaque modification)
│   ├── logs/                   # logs d'exécution
│   └── screenshots/            # captures d'écran
├── run_pipeline.ps1            # orchestration Windows
├── run_pipeline.sh             # orchestration Linux/macOS
└── requirements.txt
```

---

## 3. Prérequis

- **Docker Desktop** (avec le moteur Linux) — 8 Go de RAM conseillés.
- Ports libres : `7077`, `18081`, `8081`, `8082`, `8888`, `9000`, `9001`,
  `9092`, `18080`. Le port `8080` reste interne au conteneur Spark Master
  (publié sur `18081`) pour cohabiter avec d'autres projets.
- Rien d'autre à installer sur l'hôte : Spark, Kafka, MinIO et Jupyter tournent
  dans Docker.

---

## 4. Démarrage rapide

### Windows (PowerShell)

```powershell
cd fastfood-bigdata
.\run_pipeline.ps1
```

### Linux / macOS

```bash
cd fastfood-bigdata
chmod +x run_pipeline.sh
./run_pipeline.sh
```

Le script :

1. construit l'image Spark et démarre tous les services ;
2. génère 50 000 commandes (`data/orders_history.jsonl`) ;
3. copie l'historique dans `lake/bronze/history/` (MinIO) ;
4. exécute les Parties 1, 2, 3 puis 4 ;
5. lance le producteur Kafka puis les Parties 5 et 6 (streaming) ;
6. affiche le contenu final du bucket et l'historique Delta Gold.

Les logs sont écrits dans `docs/logs/`.

### Démarrage manuel

```bash
docker compose up -d --build

# Attendre que Kafka et MinIO soient prêts
docker compose ps

# Générer l'historique
docker compose exec jupyter python3 /opt/workspace/producer.py --mode file --n 50000

# Copier vers MinIO
docker compose exec minio-client mc cp /data/orders_history.jsonl \
  local/lake/bronze/history/orders_history.jsonl

# Partie 1
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie1_cluster.py

# Partie 2
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie2_rdd.py

# Partie 3
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie3_sql.py

# Partie 4
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie4_graphframes.py

# Parties 5 et 6 : lancer le producteur Kafka dans un terminal séparé
docker compose exec jupyter python3 /opt/workspace/producer.py \
  --mode kafka --rate 20 --duration 600

# Partie 5 (Structured Streaming, sink console + Bronze)
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie5_streaming.py \
  --duration 90 --starting-offsets earliest --reset

# Partie 6 (Silver + Gold Delta, démonstration de reprise)
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie6_pipeline.py \
  --duration 600 --pause 120 --reset

# Historique de la table Delta Gold
docker compose exec spark-master /opt/spark/bin/spark-sql \
  --master spark://spark-master:7077 \
  -e "DESCRIBE HISTORY delta.\`s3a://lake/gold/kpi_city_10min\`"
```

---

## 5. Accès aux interfaces

| Interface | URL | Identifiants |
|---|---|---|
| Spark Master UI | <http://localhost:18081> | — |
| Spark History Server | <http://localhost:18080> | — |
| MinIO Console | <http://localhost:9001> | `minioadmin` / `minioadmin` |
| Jupyter Lab | <http://localhost:8888> | aucun token |
| Spark App UI (job en cours) | <http://localhost:4040> | — |

---

## 6. Données

### Référentiel `data/restaurants.json`

200 lignes JSON (une par restaurant) :

```json
{"restaurant_id": "R-001", "name": "Le Riad Casablanca #001", "city": "Casablanca",
 "category": "marocain", "latitude": 33.613942, "longitude": -7.551826}
```

Régénération :

```bash
python scripts/generate_restaurants.py --n 200 --seed 42
```

### Flux `orders`

Un événement par changement d'état :

```json
{
  "order_id": "ORD-0000123",
  "restaurant_id": "R-045",
  "customer_id": "C-08812",
  "city": "Casablanca",
  "status": "DELIVERED",
  "amount_mad": 145.50,
  "items_count": 3,
  "distance_km": 4.2,
  "courier_id": "L-CAS-07",
  "event_time": "2026-11-15T12:34:56Z"
}
```

Statuts : `CREATED`, `PICKED_UP`, `DELIVERED`, `CANCELLED`.

Le `producer.py` simule :

- **~5 %** d'événements en retard (`event_time` décalé jusqu'à 15 min) ;
- **~2 %** de doublons (même `order_id` + même `status`).

```bash
# Mode fichier (batch)
python producer.py --mode file --n 50000

# Mode Kafka (temps réel) — depuis le conteneur jupyter
docker compose exec jupyter python3 /opt/workspace/producer.py \
  --mode kafka --rate 20 --duration 120
```

> En mode Kafka, `producer.py` utilise `KAFKA_BOOTSTRAP_SERVERS`
> (par défaut `kafka:29092` à l'intérieur du réseau Docker, `localhost:9092`
> depuis l'hôte).

---

## 7. Organisation du Data Lake (MinIO)

```
lake/
├── bronze/
│   ├── history/orders_history.jsonl      # historique brut (Parties 2-3)
│   └── orders_raw/                       # flux brut (Partie 5)
├── silver/
│   ├── orders_history/                   # Parquet partitionné par city (Partie 3)
│   └── orders_clean/                     # flux enrichi (Partie 6)
├── gold/
│   ├── kpi_city_10min/                   # Delta Lake (Partie 6)
│   └── partie2_* / partie3_* / partie4_* # résultats des Parties 2-4
├── referentiel/restaurants.json
└── checkpoints/                          # checkpoints Structured Streaming
```

Inspection :

```bash
docker compose exec minio-client mc ls -r local/lake/
docker compose exec minio-client mc du -sh local/lake/
```

---

## 8. Détail des Parties

### Partie 1 — Cluster

`partie1_cluster.py` affiche la version de Spark, le master, l'`appName`,
`sc.defaultParallelism`, puis exécute un job distribué (somme des carrés).
L'UI du master (<http://localhost:18081>) doit montrer **2 Workers actifs** avec
2 cœurs chacun, soit `defaultParallelism = 4` (hors driver).

### Partie 2 — RDD

- `sc.textFile` + `json.loads` ;
- `filter(status == "DELIVERED")` ;
- `map` + `reduceByKey` → CA par ville ;
- `aggregateByKey` → panier moyen en un seul passage ;
- `takeOrdered` → top 5 restaurants ;
- `toDebugString()` → lineage ;
- explication du shuffle et de la tolérance aux pannes (voir rapport).

### Partie 3 — DataFrames / SQL

- schéma `StructType` explicite (aucune inférence) ;
- CA par ville en DataFrame **et** en SQL ;
- jointure commandes × restaurants → CA par catégorie et ville ;
- UDF `distance_band` vs `when/otherwise` (benchmark) ;
- écriture Parquet partitionnée par `city` dans `lake/silver/orders_history/` ;
- `explain(True)` : plans logique / optimisé / physique (`BroadcastHashJoin`).

### Partie 4 — GraphFrames

- sommets = clients + restaurants, arêtes = couples client→restaurant ;
- `inDegrees` (top restaurants), `outDegrees` (top clients) ;
- `pageRank(resetProbability=0.15, maxIter=10)` ;
- `connectedComponents()` après `setCheckpointDir` ;
- motifs `(c)-[e1]->(r1); (c)-[e2]->(r2)` + recommandation ;
- `aggregateMessages` (CA par restaurant) vérifié par `groupBy`.

### Partie 5 — Structured Streaming

`partie5_streaming.py` lit le topic `orders` avec `readStream.format("kafka")` :

- parsing JSON typé (`from_json` + schéma de la Partie 3), sans inférence ;
- sink console en `append` pour le flux brut et en `complete` pour le nombre de
  commandes par ville/statut ;
- écriture du JSON brut dans `lake/bronze/orders_raw/` (checkpoint dédié) ;
- watermark de 10 minutes sur `event_time`, fenêtre tumbling de 10 minutes et
  analyse des événements arrivés avec plus de 10 minutes de retard (ils sont
  conservés dans Bronze mais ignorés par l'agrégation stateful).

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie5_streaming.py \
  --duration 90 --reset
```

### Partie 6 — Pipeline de production

`partie6_pipeline.py` enchaîne les étapes du sujet :

1. dédoublonnage `dropDuplicates(["order_id", "status"])` + watermark ;
2. jointure **stream-static** avec `restaurants.json` et colonne `distance_band` ;
3. sink **Silver** Parquet partitionné par `city` et `event_date` ;
4. fenêtres : tumbling 10 min (commandes + CA), glissante 10 min / pas 5 min
   (taux d'annulation), session 5 min par `courier_id` ;
5. sink **Gold** Delta Lake `lake/gold/kpi_city_10min/` + `DESCRIBE HISTORY` ;
6. arrêt des requêtes, pause de 2 minutes producteur actif, redémarrage : les
   offsets reprennent depuis le checkpoint (aucune perte, aucun doublon).

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie6_pipeline.py \
  --duration 600 --pause 120 --reset
```

---

## 9. Captures d'écran

Les captures attendues par le sujet sont dans `docs/screenshots/` :

- `01_spark_master_2_workers.png` — Spark Master UI avec 2 workers actifs
- `02_minio_bucket.png` — bucket `lake` dans la console MinIO
- `03_dag_parties2_3.png` — DAG et stages (Partie 2) + plan SQL de la jointure (Partie 3)
- `04_parquet_silver.png` — Parquet Silver partitionné par ville
- `05_explain_partie3.png` — sortie complète de `explain(True)` (Partie 3)
- `06_pagerank_partie4.png` — top 10 PageRank et composantes connexes
- `07_mc_ls_lake.png` — `mc ls --recursive local/lake/` (bronze, silver, gold)
- `08_sink_console_partie5.png` — sink console, micro-batches successifs
- `09_describe_history_gold.png` — `DESCRIBE HISTORY` de la table Delta Gold
- `10_kafka_consumer_groups.png` — `kafka-consumer-groups.sh --describe`
- `11_checkpoints_offsets.png` — offsets de reprise + comptage 15 674 / 11 924 / 27 598

---

## 10. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop arrêté | Lancer Docker Desktop |
| Les workers ne s'enregistrent pas | master pas prêt | `docker compose restart spark-worker-1 spark-worker-2` |
| `ClassNotFoundException: graphframes` | JAR absent | rebuild : `docker compose build --no-cache` |
| `No FileSystem for scheme s3a` | JAR Hadoop AWS absent | rebuild de l'image Spark |
| `AccessDenied` MinIO | identifiants | vérifier `minioadmin` / `minioadmin` |
| Job bloqué sur S3A | MinIO pas prêt | attendre le `healthcheck`, relancer |
| Port déjà utilisé | service local | arrêter le service ou changer le port |

Réinitialisation complète (supprime les volumes Kafka/MinIO) :

```bash
docker compose down -v
docker compose up -d --build
```

---

## 11. Livrables

- [x] `docker-compose.yml`
- [x] `producer.py` + `restaurants.json`
- [x] Scripts PySpark des Parties 1 à 6
- [x] README de lancement
- [x] Rapport PDF `docs/RAPPORT.pdf` : **10 pages** (couverture avec sommaire + 9 pages numérotées)
- [x] `docs/RAPPORT (1).docx` : texte des zones dessinées extrait en paragraphes réels (`python scripts/extract_images_text_docx.py`), sauvegarde dans `docs/RAPPORT (1) - avant extraction.docx`
- [x] Captures d'écran : 11 PNG dans docs/screenshots/ (voir section 9)

---

## 12. Dépôt Git

Le projet est versionné avec Git. Pour publier le dépôt distant
(GitHub/GitLab), ajouter l'URL puis pousser :

```bash
git remote add origin <URL_DU_DEPOT>
git push -u origin main
```

Le dépôt contient le code PySpark, `docker-compose.yml`, `producer.py`, le
README, le rapport PDF et les 11 captures. Les données volumineuses
(`data/orders_history.jsonl`, `spark-events/`) restent ignorées ; les journaux
de `docs/logs/` sont conservés comme preuves.

---

## 13. Auteur

Projet réalisé dans le cadre du module **Écosystème Big Data 2** — 5ᵉ année
EMSI, année universitaire 2026-2027.
