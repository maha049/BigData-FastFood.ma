# Journal de bord — Projet Big Data FastFood.ma

> **Fichier de suivi officiel du projet.**
> **Dernière mise à jour :** 03/12/2026 à 20:46
> **Périmètre :** Jalon 1 — Parties 1 à 4 (batch et graphes)
> **Binôme :** Maha Helali & Ziad Soulami
> **Projet :** `C:\Users\pc\Desktop\5dev3\BigData`

---

## 0. Règle de tenue de ce journal

Ce fichier doit être **mis à jour après chaque modification** du projet
(code, configuration, exécution, documentation, correctif, ajout de fichier).

À chaque modification :

1. ajouter une ligne **en haut** du tableau de la section 2
   « Journal des modifications » (les entrées les plus récentes d'abord) ;
2. décrire dans la ligne : la date, l'heure, la version, ce qui a changé,
   les fichiers concernés et le résultat obtenu ;
3. si la modification est structurante, ajouter un paragraphe détaillé dans
   la section 4 « Chronologie détaillée » ;
4. **ne jamais supprimer** une entrée ancienne : en cas d'annulation, ajouter
   une nouvelle entrée qui référence l'ancienne.

Conventions utilisées :

- ✅ action réalisée et vérifiée ;
- ⚠️ point d'attention ou contournement ;
- ❌ erreur rencontrée (toujours suivie de la correction).

---

## 1. Synthèse express

| Élément | État |
|---|---|
| Plateforme Docker (Kafka, MinIO, Spark, Jupyter) | ✅ opérationnelle |
| Cluster Spark 1 master + 2 workers | ✅ 4 cœurs, 4 Go |
| Données générées | ✅ 50 000 commandes → 149 176 événements |
| Partie 1 — Cluster et positionnement | ✅ terminée |
| Partie 2 — RDD / SparkCore | ✅ terminée |
| Partie 3 — SQL / DataFrames | ✅ terminée, couche Silver écrite |
| Partie 4 — GraphFrames | ✅ terminée, résultats dans Gold |
| Partie 5 — Structured Streaming | ✅ terminée (4 requêtes, 13 988 lignes Bronze) |
| Partie 6 — Pipeline de production | ✅ terminée (Silver 27 598 lignes, Gold 40 lignes) |
| Rapport PDF (≤ 10 pages) | ✅ 10 pages : couverture avec sommaire + 9 pages numérotées |
| Version Word du rapport | ✅ `docs/RAPPORT.docx`, même contenu |
| Version Word retravaillée | ✅ `docs/RAPPORT (1).docx` : texte des dessins extrait, 10 pages |
| Captures d'écran | ✅ 11 fichiers PNG |
| Documentation / scripts d'orchestration | ✅ à jour |
| Explication PDF couleur | ✅ 13 pages, `docs/EXPLICATION.pdf` |
| Mémo de soutenance | ✅ `docs/MEMO_SOUTENANCE.md` |
| Jalon 2 (temps réel) | ✅ terminé (Parties 5 et 6) |

---

## 2. Journal des modifications

| Date | Heure | Version | Modification | Fichiers / commandes | Résultat |
|---|---|---|---|---|---|
| 06/12/2026 | — | 1.2.0 | **Corrections finales** : sommaire compact sur la couverture (10 pages physiques), captures 03/05/07/11 régénérées, top 10 degrés + PageRank, benchmarks chiffrés, exemple réel à 15 min de retard, comptage de reprise 15 674 + 11 924 = 27 598 | `docs/RAPPORT.md`, `scripts/build_report_pdf.py`, `scripts/verify_reprise.py`, `scripts/find_retard.py`, `scripts/make_terminal_captures.py`, `docs/screenshots/*.png` | ✅ 10 pages, 43 signets, 11 captures, aucune perte ni doublon |
| 03/12/2026 | 20:46 | 1.1.5 | **Extraction du texte des objets dessinés de `RAPPORT (1).docx`** : 26 zones de texte (16 blocs de code + 10 encadrés de résultats) converties en paragraphes réels, couleurs et polices conservées, 21 paragraphes vides de réserve supprimés | `docs/RAPPORT (1).docx`, sauvegarde `docs/RAPPORT (1) - avant extraction.docx`, `scripts/extract_images_text_docx.py` | ✅ 0 zone de texte restante, 103 paragraphes de code (Courier New 8 pt, `891C1C`, fond `F4F6F9`), 11 paragraphes d'encadré (fond `FFF9E6`, bordure `DFA800`), 10 pages |
| 03/12/2026 | 20:13 | 1.1.4 | **Ajout d'une version Word du rapport** (`RAPPORT.docx`), même contenu que le PDF, générée avec Pandoc | `docs/RAPPORT.docx`, `scripts/export_report_docx.py`, `README.md` | ✅ 11 tableaux, 16 blocs de code, 1 titre + 9 sections + 25 sous-sections ; 27 338 octets |
| 03/12/2026 | 17:09 | 1.1.3 | **Suppression de deux lignes de métadonnées** dans le rapport : « Dépôt : dépôt local (non publié) » et « Date : 02/12/2026 » | `docs/RAPPORT.md`, `docs/RAPPORT.pdf` | ✅ rapport toujours 10 pages, 48 398 octets, lignes absentes |
| 03/12/2026 | 16:59 | 1.1.2 | **Suppression de la page de garde et du sommaire** dans l'explication PDF (texte des 13 sections inchangé) ; ajout d'un mémo de soutenance | `docs/EXPLICATION.md`, `docs/EXPLICATION.pdf`, `scripts/export_explication.py`, `docs/MEMO_SOUTENANCE.md` | ✅ PDF de 13 pages, 42 104 octets ; pied de page présent dès la page 1 |
| 03/12/2026 | 16:32 | 1.1.1 | **Correction du rendu des ligatures `œ`** (`N?ud`, `c?ur`) et **restauration du texte d'origine** de l'explication (retrait de la section ajoutée sur le cluster) | `scripts/export_explication.py`, `scripts/export_report.py`, `docs/EXPLICATION.md`, `docs/EXPLICATION.pdf`, `docs/RAPPORT.pdf` | ✅ `Nœud`/`Cœurs` corrects, 0 caractère de remplacement ; explication 15 pages, rapport 10 pages inchangé |
| 03/12/2026 | 16:26 | 1.1.0 | **Explication structurée et colorée du projet** : 13 sections, page de garde, sommaire, détail du cluster, encadrés réel/simulé, export PDF | `docs/EXPLICATION.md`, `docs/EXPLICATION.pdf`, `scripts/export_explication.py` | ✅ PDF de 16 pages, 54 137 octets, texte et couleurs vérifiés |
| 02/12/2026 | 22:45 | 1.0.0 | **Création de ce journal de bord** et référencement dans le README | `docs/JOURNAL.md`, `README.md` | ✅ journal créé, README pointe vers lui |
| 02/12/2026 | 21:35 | — | Réorganisation **par l'utilisateur** des dossiers de cours : `cours/`, `sujetProjet/`, `tps/` regroupés dans `cours-tps/` | déplacement manuel | ✅ effectué hors assistant, aucun impact sur le projet |
| 02/12/2026 | 17:45 | 0.9.0 | Finalisation du rapport : métadonnées, résultats réels, captures, export PDF | `docs/RAPPORT.md`, `docs/RAPPORT.pdf`, `README.md`, `run_pipeline.ps1`, `run_pipeline.sh` | ✅ PDF de 10 pages, 48 828 octets |
| 02/12/2026 | 17:44 | 0.8.0 | Création des 7 captures d'écran obligatoires | `docs/screenshots/*.png` | ✅ 7 PNG, 2,52 Mo |
| 02/12/2026 | 16:24 | 0.7.0 | Exécution de la Partie 4 (GraphFrames) et écriture des résultats Gold | `scripts/partie4_graphframes.py`, `docs/logs/partie4.log` | ✅ app `…-0005`, 278,8 s |
| 02/12/2026 | 16:19 | 0.6.0 | Exécution de la Partie 3 (SQL/DataFrames) et écriture Silver | `scripts/partie3_sql.py`, `docs/logs/partie3.log` | ✅ app `…-0004`, 134,1 s |
| 02/12/2026 | 16:16 | 0.5.0 | Exécution de la Partie 2 (RDD) | `scripts/partie2_rdd.py`, `docs/logs/partie2.log` | ✅ app `…-0003`, 48,0 s |
| 02/12/2026 | 16:15 | 0.4.0 | Exécution de la Partie 1 (cluster) après correctifs | `scripts/partie1_cluster.py`, `docs/logs/partie1.log` | ✅ app `…-0002`, 21,2 s |
| 02/12/2026 | 16:12 | 0.3.0 | Démarrage de la plateforme ; remappage de l'UI master sur `18081` | `docker-compose.yml`, `docs/logs/up.log` | ✅ 9 services, 2 workers |
| 02/12/2026 | 16:07 | 0.2.0 | Correctif GraphFrames/PYTHONPATH, rebuild de l'image, génération des données | `docker/spark/Dockerfile`, `producer.py`, `data/*` | ✅ import GraphFrames validé |
| 02/12/2026 | ~15:30 | 0.1.0 | Création de l'infrastructure : Compose, image Spark, scripts, rapport initial | `docker-compose.yml`, `docker/`, `scripts/`, `docs/` | ✅ squelette complet |
| 02/12/2026 | ~14:45 | 0.0.1 | Initialisation du projet dans `C:\Users\pc\Desktop\5dev3\BigData` | arborescence | ✅ projet en place |

---

## 3. Contexte et objectif

FastFood.ma est une plateforme fictive de livraison de repas à Casablanca,
Rabat, Marrakech et Tanger. Le projet vise à construire un pipeline Big Data
complet autour de Kafka, Spark et MinIO.

Le **Jalon 1** couvre les Parties 1 à 4 du sujet :

1. **Partie 1** — mettre en place un cluster Spark et expliquer le rôle du
   Driver, des Executors, du Cluster Manager et du SparkContext ;
2. **Partie 2** — traiter l'historique des commandes avec l'API RDD
   (SparkCore) : DAG, transformations, actions, shuffle ;
3. **Partie 3** — refaire les analyses avec Spark SQL / DataFrames, écrire
   une couche Silver en Parquet partitionné et analyser le plan physique ;
4. **Partie 4** — modéliser les commandes comme un graphe client–restaurant
   avec GraphFrames : degrés, PageRank, composantes connexes, motifs,
   `aggregateMessages` et recommandations.

Le Jalon 2 (temps réel : Structured Streaming Kafka → MinIO, fenêtres,
watermarking, Delta Lake, exactly-once) n'est **pas** inclus dans ce jalon.

---

## 4. Environnement technique

### 4.1 Hôte

| Élément | Valeur |
|---|---|
| Système | Windows (Docker Desktop avec moteur Linux) |
| Docker | 29.7.2 |
| Docker Compose | v5.5.1 |
| Projet | `C:\Users\pc\Desktop\5dev3\BigData` |
| Réseau Docker | `fastfood-bigdata_default` |
| Volumes | `fastfood-bigdata_minio-data`, `fastfood-bigdata_kafka-data` |

### 4.2 Services Docker

| Service | Image / rôle | Ports hôte → conteneur |
|---|---|---|
| `kafka` | `apache/kafka:3.7.1`, mode KRaft | `9092 → 9092` |
| `kafka-init` | création du topic `orders` (3 partitions) | — |
| `minio` | `bitnamilegacy/minio:2025.4.22` | `9000 → 9000` (API S3), `9001 → 9001` (console) |
| `minio-init` | création du bucket `lake` et des préfixes | — |
| `minio-client` | `bitnamilegacy/minio-client:latest`, conteneur `mc` persistant | — |
| `spark-master` | image `fastfood-spark:3.5.1` | `7077`, `4040`, `18081 → 8080` |
| `spark-worker-1` | 2 cœurs / 2 Go | `8081` |
| `spark-worker-2` | 2 cœurs / 2 Go | `8082` |
| `spark-history` | Spark History Server | `18080` |
| `jupyter` | JupyterLab + driver PySpark | `8888` |

### 4.3 Versions logicielles

| Composant | Version |
|---|---|
| Apache Spark | 3.5.1 (Scala 2.12, Hadoop 3.3.4) |
| Apache Kafka | 3.7.1 (KRaft, sans ZooKeeper) |
| MinIO | 2025.4.22 |
| GraphFrames | 0.8.3-spark3.5-s_2.12 |
| Delta Lake | 3.2.0 (`delta-spark`, `delta-storage`) |
| Hadoop AWS | 3.3.4 |
| AWS SDK Bundle | 1.12.262 |
| Python (image) | 3.8 |
| NumPy | 1.24.4 |
| JupyterLab / kafka-python / boto3 | installés dans l'image |

### 4.4 Ports et accès

| Interface | URL |
|---|---|
| Spark Master UI | <http://localhost:18081> (port interne 8080) |
| Spark Application UI | <http://localhost:4040> (uniquement pendant une application) |
| Spark History Server | <http://localhost:18080> |
| MinIO Console | <http://localhost:9001> (`minioadmin` / `minioadmin`) |
| MinIO API S3 | `http://localhost:9000` |
| JupyterLab | <http://localhost:8888> |
| Kafka (hôte) | `localhost:9092` |
| Kafka (interne Docker) | `kafka:29092` |

> ⚠️ Le port hôte `8080` était déjà occupé par un autre projet
> (`frappe_docker-main-frontend-1`). Le stack Frappe n'a **pas** été touché :
> l'UI Spark Master est publiée sur `18081`, le port interne restant `8080`.

### 4.5 Arborescence du projet

```
BigData/
├── docker-compose.yml
├── docker/spark/
│   ├── Dockerfile
│   ├── spark-defaults.conf
│   └── log4j2.properties
├── producer.py
├── run_pipeline.ps1 / run_pipeline.sh
├── requirements.txt
├── data/
│   ├── restaurants.json
│   └── orders_history.jsonl
├── scripts/
│   ├── common.py
│   ├── generate_restaurants.py
│   ├── partie1_cluster.py
│   ├── partie2_rdd.py
│   ├── partie3_sql.py
│   ├── partie4_graphframes.py
│   └── export_report.py
├── notebooks/
├── docs/
│   ├── RAPPORT.md
│   ├── RAPPORT.pdf
│   ├── JOURNAL.md
│   ├── logs/
│   └── screenshots/
├── spark-events/
└── cours-tps/          # cours, sujet et TPs (regroupés par l'utilisateur)
```

### 4.6 Organisation du Data Lake (MinIO, bucket `lake`)

```
lake/
├── bronze/
│   ├── history/orders_history.jsonl
│   └── orders_raw/
├── silver/
│   ├── orders_history/          # Parquet partitionné par city
│   └── orders_clean/
├── gold/
│   ├── kpi_city_10min/
│   ├── partie2_rapport/
│   ├── partie3_explain/
│   └── partie4_*/
├── referentiel/restaurants.json
└── checkpoints/
```

---

## 5. Chronologie détaillée

### 5.1 Initialisation du projet

- Création de l'arborescence `docker/`, `scripts/`, `data/`, `docs/`,
  `notebooks/`.
- Rédaction de `docker-compose.yml` : Kafka KRaft, MinIO, 1 master Spark,
  2 workers, History Server et Jupyter.
- Rédaction de l'image `docker/spark/Dockerfile` commune à tous les services
  Spark.
- Rédaction de `docker/spark/spark-defaults.conf` : master, mémoire,
  sérialiseur Kryo, Delta Lake, event log et connecteur S3A vers MinIO.
- Rédaction des scripts PySpark des Parties 1 à 4 et de `scripts/common.py`
  (création de la `SparkSession`, schémas explicites, chemins du lac).
- Rédaction de `producer.py` et de `scripts/generate_restaurants.py` pour
  produire les données manquantes du sujet.
- Rédaction du rapport initial `docs/RAPPORT.md` et du script d'export
  `scripts/export_report.py` (Markdown → PDF via `xhtml2pdf`).

### 5.2 Construction de l'image Spark

Image : **`fastfood-spark:3.5.1`**, construite depuis `apache/spark:3.5.1`.

Couches principales :

1. installation de `python3-pip`, `curl`, `procps`, JupyterLab,
   `kafka-python`, `boto3` ;
2. téléchargement des JARs GraphFrames 0.8.3, Delta Lake 3.2.0,
   `hadoop-aws` 3.3.4 et `aws-java-sdk-bundle` 1.12.262 (avec relances
   `curl` pour résister aux coupures réseau) ;
3. installation de NumPy 1.24.4 (requis par `pyspark.ml`, utilisé par
   GraphFrames/Pregel) dans une couche séparée ;
4. extraction du module Python `graphframes/` contenu dans le JAR vers
   `/opt/spark/python/lib/` ;
5. copie de `spark-defaults.conf` et `log4j2.properties` ;
6. ajout explicite de PySpark et py4j au `PYTHONPATH`.

> ❌ **Erreur rencontrée :** `python3 -c "import numpy, graphframes"` échouait
> avec `ModuleNotFoundError: No module named 'pyspark'`, car le `PYTHONPATH`
> de l'image ne contenait que le JAR GraphFrames.
>
> ✅ **Correction :** `ENV PYTHONPATH` contient désormais le JAR GraphFrames,
> `/opt/spark/python`, `pyspark.zip` et `py4j-0.10.9.7-src.zip`.
> Vérification : `numpy 1.24.4` et `graphframes` importables directement.

Le build a été relancé après correctif et a réutilisé le cache des couches
JARs/AWS. Log : `docs/logs/build.log`.

### 5.3 Démarrage de la plateforme

```powershell
docker compose up -d
```

Résultat :

- 8 services permanents démarrés, plus `kafka-init` et `minio-init` qui se
  terminent normalement après l'initialisation ;
- bucket `lake` initialisé avec `bronze/`, `silver/`, `gold/`,
  `referentiel/`, `checkpoints/` ;
- topic `orders` créé avec **3 partitions** ;
- master Spark avec **2 workers ALIVE**, **4 cœurs**, **4 096 Mo**.

> ⚠️ **Incident :** le port `8080` était occupé par
> `frappe_docker-main-frontend-1`.
> ✅ **Correction :** publication de l'UI master sur `18081 → 8080` dans
> `docker-compose.yml` ; toutes les références documentaires et scripts ont
> été mises à jour. Le stack Frappe est resté intact.

### 5.4 Génération des données

```bash
docker compose exec -T jupyter python3 /opt/workspace/producer.py \
  --mode file --n 50000 --out /opt/workspace/data/orders_history.jsonl
```

| Indicateur | Valeur |
|---|---:|
| Commandes générées | 50 000 |
| Événements produits | 149 176 |
| Événements en retard (~5 %) | 7 324 |
| Doublons (~2 %) | 2 911 |
| Taille du fichier | 35,03 Mio (36 731 272 octets) |
| Restaurants de référence | 200 |

Répartition déterministe des restaurants : Casablanca 80, Rabat 40,
Marrakech 40, Tanger 40.

Copie vers MinIO :

```bash
docker compose exec -T minio-client mc cp /data/orders_history.jsonl \
  local/lake/bronze/history/orders_history.jsonl
```

### 5.5 Partie 1 — Cluster Spark

Fichier : `scripts/partie1_cluster.py`.

Points corrigés pendant la mise au point :

- ❌ `spark-submit` absent du `PATH` du conteneur
  (`exec: "spark-submit": executable file not found`).
  ✅ Utilisation de `/opt/spark/bin/spark-submit` (et mise à jour de
  `run_pipeline.ps1`, `run_pipeline.sh`, du README et du rapport).
- ❌ `defaultParallelism` affiché à 2 au premier lancement.
  ✅ Ajout d'un petit job de chauffe
  `sc.parallelize(range(8), 8).count()` pour forcer l'allocation des
  executors avant la lecture de la configuration.
- ❌ Indexation du tableau Java `getExecutorInfos()` via `.length`.
  ✅ Remplacement par une lecture de l'API REST du master
  (`http://spark-master:8080/json/`), avec repli défensif.

Résultat final :

| Information | Valeur |
|---|---|
| Version de Spark | 3.5.1 |
| Master | `spark://spark-master:7077` |
| Application ID | `app-20261202161533-0002` |
| `defaultParallelism` | **4** (2 workers × 2 cœurs) |
| Workers | 2 × 2 cœurs, 2 048 Mo chacun |
| Job de validation | 2 000 000 d'éléments, somme des carrés = 2 666 668 666 667 000 000 |
| Durée | 21,2 s |

Log : `docs/logs/partie1.log`.

### 5.6 Partie 2 — SparkCore / RDD

Fichier : `scripts/partie2_rdd.py`.

Traitement : `textFile` → parsing JSON → filtre `DELIVERED` → agrégations
`reduceByKey` / `aggregateByKey` / `sortBy` → top 5 restaurants, avec
sauvegarde du rapport dans `s3a://lake/gold/partie2_rapport`.

| Indicateur | Valeur |
|---|---:|
| Événements lus | 149 176 |
| Commandes livrées | 45 018 |
| Application ID | `app-20261202161606-0003` |
| Durée | 48,0 s |

Log : `docs/logs/partie2.log`.

### 5.7 Partie 3 — Spark SQL / DataFrames

Fichier : `scripts/partie3_sql.py`.

Traitement :

- lecture du JSON brut et du référentiel `restaurants.json` avec **schémas
  explicites** ;
- jointure commandes × restaurants, agrégations par ville et par catégorie ;
- comparaison DataFrame vs Spark SQL (résultats identiques) ;
- analyse du plan avec `explain(True)` : jointure **BroadcastHashJoin**,
  lecture Parquet/JSON, agrégations ;
- écriture de la couche **Silver**
  `s3a://lake/silver/orders_history` en Parquet **partitionné par ville** ;
- relecture de contrôle et sauvegarde du plan dans
  `s3a://lake/gold/partie3_explain`.

| Indicateur | Valeur |
|---|---:|
| Lignes commandes | 149 176 |
| Lignes restaurants | 200 |
| Lignes relues depuis Silver | 149 176 |
| Partitions (villes) | Casablanca, Marrakech, Rabat, Tanger |
| Requêtes SQL planifiées | 19 |
| Application ID | `app-20261202161710-0004` |
| Durée | 134,1 s |

Log : `docs/logs/partie3.log`.

### 5.8 Partie 4 — GraphFrames

Fichier : `scripts/partie4_graphframes.py`.

Modèle :

- **sommets** : clients (`customer_id`) et restaurants (`restaurant_id`),
  avec ville et catégorie pour les restaurants ;
- **arêtes** : un couple client → restaurant, avec `nb_orders` et `amount` ;
- calculs : `inDegrees`, `outDegrees`, `pageRank`, `connectedComponents`,
  `find` (motifs) et `aggregateMessages` ;
- checkpoint S3A : `s3a://lake/checkpoints/graph`.

| Indicateur | Valeur |
|---|---:|
| Commandes `DELIVERED` lues depuis Silver | 45 018 |
| Sommets | 10 079 (9 879 clients + 200 restaurants) |
| Arêtes | 43 707 |
| Composantes connexes | 1 (taille 10 079) |
| Motifs « 2 restaurants de même catégorie » | 11 394 |
| Comparaison `aggregateMessages` / `groupBy` | 200 restaurants, 0 écart > 0,01 |
| Application ID | `app-20261202161953-0005` |
| Durée | 278,8 s |

Résultats écrits dans Gold :

- `partie4_top_restos_indegree`
- `partie4_top_clients_outdegree`
- `partie4_pagerank_restos`
- `partie4_ca_par_restaurant`
- `partie4_recommandations`
- `partie4_composantes`

Log : `docs/logs/partie4.log`.

### 5.9 Finalisation du rapport

Fichier source : `docs/RAPPORT.md` (484 lignes) ; export :
`scripts/export_report.py` (Markdown → HTML → PDF via `xhtml2pdf`).

Travaux réalisés :

- remplacement de **tous les placeholders** par les résultats réels
  (Application ID, CA et paniers par ville, top 5 restaurants, degrés,
  PageRank, composantes, motifs, `aggregateMessages`) ;
- renseignement des métadonnées : **Maha Helali & Ziad Soulami**,
  date **02/12/2026**, dépôt local ;
- mise à jour des captures attendues en captures réalisées ;
- correction des commandes de l'annexe (`python3`,
  `/opt/spark/bin/spark-submit`, port `18081`).

```bash
python scripts/export_report.py
```

Résultat : `docs/RAPPORT.pdf`, **10 pages**, **48 828 octets** (limite du
sujet respectée). L'avertissement `Ignoring CSS properties ... border-collapse`
émis par `xhtml2pdf` est **non bloquant**.

### 5.10 Captures d'écran

| # | Fichier | Contenu | Taille |
|---|---|---|---:|
| 1 | `01_spark_master_2_workers.png` | Spark Master UI avec 2 workers actifs | 689 722 o |
| 2 | `02_minio_bucket.png` | console MinIO, bucket `lake` (43 objets, 38,6 Mio) | 220 097 o |
| 3 | `03_dag_parties2_3.png` | History Server, DAG Partie 2 + plan SQL Partie 3 | 730 156 o |
| 4 | `04_parquet_silver.png` | MinIO, Silver partitionné `city=...` | 271 791 o |
| 5 | `05_explain_partie3.png` | History Server, plan SQL de la Partie 3 | 635 299 o |
| 6 | `06_pagerank_partie4.png` | PageRank, composantes et motifs (rendu du log) | 123 703 o |
| 7 | `07_mc_ls_lake.png` | racine du lac : `bronze/`, `silver/`, `gold/`, etc. | 222 373 o |

> ⚠️ La capture n°6 est un **rendu HTML du log** de la Partie 4, car ces
> tableaux de résultats n'existent pas dans l'UI Spark. Les six autres sont
> des captures directes des interfaces (Spark UI, History Server, MinIO).

### 5.11 Mise à jour de la documentation et des scripts

- `README.md` : port `18081`, `/opt/spark/bin/spark-submit`, `python3`,
  nombre de pages du PDF, arborescence ;
- `run_pipeline.ps1` et `run_pipeline.sh` : chemin complet de
  `spark-submit` et `python3` ;
- `docker-compose.yml` : commentaire du port `18081` ;
- `docs/RAPPORT.md` et PDF : cohérence avec l'infrastructure réelle.

### 5.12 Création du journal de bord

Création de `docs/JOURNAL.md` (ce fichier) pour tracer **toutes** les
actions depuis le début du projet, avec la règle de mise à jour après chaque
modification. Ajout d'une référence dans l'arborescence du `README.md`.

### 5.13 Extraction du texte des objets dessinés de `RAPPORT (1).docx`

Le fichier `docs/RAPPORT (1).docx` (export « Word pour le web ») stockait les
blocs de code et les encadrés de résultats dans des **groupes de formes
vectorielles** (`w:drawing` / `w:txbxContent`), et non dans le flux normal du
document. Le texte était donc difficile à modifier et les zones de texte
flottantes laissaient de grands paragraphes vides de réserve.

Le script `scripts/extract_images_text_docx.py` :

1. sauvegarde le fichier d'origine sous
   `docs/RAPPORT (1) - avant extraction.docx` ;
2. détecte les 26 paragraphes portant un objet dessiné contenant du texte ;
3. reconstruit les **16 blocs de code** à partir des blocs ``` de
   `docs/RAPPORT.md` (le texte d'origine était concaténé par la mise en page),
   avec fond `F4F6F9`, bordure gauche `0A3D6B`, Courier New 8 pt et couleur
   `891C1C` ;
4. recopie les **10 encadrés** (`Capture`, `Résultat`, `Mesures`) depuis leurs
   zones de texte, en conservant les runs, couleurs et mises en forme
   d'origine, avec fond `FFF9E6` et bordure `DFA800` ;
5. conserve la phrase d'introduction du bloc SQL et supprime le fragment
   « Résultats » isolé qui doublait le paragraphe suivant ;
6. supprime les 21 paragraphes vides qui réservaient la place des zones de
   texte flottantes ;
7. laisse en place les 18 traits décoratifs sans texte.

Vérifications effectuées : archive ZIP valide, 0 `w:txbxContent`, 0 dessin
contenant du texte, 12 tableaux préservés, 103 paragraphes de code,
11 paragraphes d'encadré, accents et `œ` intacts, aucune occurrence de
« Dépôt » ni de `02/12/2026`. Export Word : **10 pages**, 3 178 mots,
45 388 octets.

---

### 5.14 Partie 5 — Structured Streaming depuis Kafka

- Ajout des JARs `spark-sql-kafka-0-10_2.12-3.5.1` et de ses dépendances dans
  `docker/spark/Dockerfile`, puis reconstruction de l'image `fastfood-spark:3.5.1`.
- `scripts/partie5_streaming.py` : lecture `readStream.format("kafka")`, parsing
  JSON typé avec `from_json` et le schéma de la Partie 3, quatre requêtes
  simultanées (console brute, Bronze, comptage `complete`, fenêtre `update` avec
  watermark de 10 minutes).
- Exécution : **6 micro-batches** du flux brut (3 pour l'agrégat
  `complete`), **13 988 lignes** dans
  `bronze/orders_raw`, checkpoint `partie5_bronze/offsets/0..6` et
  `commits/0..6`, **4 155 événements** au-delà du watermark (max 28,0 min)
  conservés dans Bronze mais exclus des fenêtres.
- Capture : `docs/screenshots/08_sink_console_partie5.png`.

### 5.15 Partie 6 — Pipeline de production Spark-Kafka

- `scripts/partie6_pipeline.py` : dédoublonnage watermarké, jointure
  stream-static avec le référentiel, `distance_band`, Silver Parquet partitionné,
  KPI tumbling dans Delta Gold, fenêtre glissante et session, deux cycles avec
  pause et reprise sur checkpoint.
- **Incident** : `data/restaurants.json` est un fichier JSON Lines ; la lecture
  avec `option("multiLine", "true")` renvoyait 0 ligne et la jointure produisait
  des `restaurant_name` nuls. Correction : lecture ligne à ligne avec le schéma
  explicite, puis `F.broadcast`.
- Exécution : **27 598 lignes** Silver (Casablanca 11 025, Rabat 5 682,
  Marrakech 5 454, Tanger 5 437), **40 lignes** Gold, **35 versions** Delta
  (`STREAMING UPDATE`, epoch 0 à 34).
- Reprise : le checkpoint contient **35 fichiers `offsets/0..34`** ; le batch 15
  (cycle 2) repart des offsets du batch 14 (cycle 1) :
  `p0 9 985 → 10 651`, `p1 9 777 → 10 428`, `p2 10 216 → 10 897`, sans saut.
- Captures : `09_describe_history_gold.png`, `10_kafka_consumer_groups.png`,
  `11_checkpoints_offsets.png`.

### 5.16 Run final de vérification (5 décembre 2026)

- Relance complète `run_pipeline.ps1 -SkipBuild` pour vérifier la reproductibilité
  de bout en bout (Parties 1 à 6) : historique régénéré avec `--seed 42`, donc
  Parties 2 à 4 identiques.
- Partie 5 : **6 micro-batches** console, **13 988 lignes** dans Bronze,
  checkpoint `offsets/0..6` et `commits/0..6`, **4 155 événements** au-delà du
  watermark (maximum observé 14:18:03, retard max 28,0 min).
- Partie 6 : **27 598 lignes** Silver (11 025 / 5 682 / 5 454 / 5 437),
  **40 lignes** Gold, **35 versions** Delta (0 à 34).
- Reprise : le checkpoint contient **35 fichiers `offsets/0..34`** ; le batch 15
  repart des offsets du batch 14 (`p0 9 985 → 10 651`, `p1 9 777 → 10 428`,
  `p2 10 216 → 10 897`), preuve que le cycle 2 reprend la même requête.
- Deux redémarrages de l'hôte ont interrompu la capture stdout du job (le
  process Spark du conteneur a poursuivi) : les chiffres ont été relevés après
  coup avec `scripts/verify_partie6.py`, qui relit Silver, Gold et l'historique
  Delta indépendamment du log.

### 5.17 Rapport final et documentation

- Ajout des sections 6 (Partie 5) et 7 (Partie 6) dans `docs/RAPPORT.md`, mise à
  jour du sommaire, de la conclusion et de l'annexe (11 captures essentielles).
- `scripts/build_report_pdf.py` remplace la chaîne temporaire : génération du
  corps, **sommaire compact sur la couverture** (9 chapitres, Times New Roman,
  points de conduite, numéros à droite) et page de garde avec les logos ;
  les 43 signets sont conservés.
- `docs/RAPPORT.pdf` : **10 pages** (couverture avec sommaire + 9 pages
  numérotées), 43 signets, pagination du corps 1 à 9.
- `docs/EXPLICATION.md` et `docs/EXPLICATION.pdf` étendus aux Parties 5 et 6.
- Couverture allégée (ligne « Jalon 2 » retirée) et annexe renommée
  « Captures d'écran essentielles ».
- `docs/INTERFACES_SPARK.md` / `.pdf` actualisés au 6 décembre 2026 : workers du
  5 décembre, 17 applications côté Master et 23 dans le History Server, Parties
  5 et 6 documentées, tableau des 11 captures complété (12 pages PDF).

---

## 6. Résultats consolidés

### 6.1 Distribution des statuts

Contrôle de cohérence sur les 149 176 événements :

| Statut | Nombre |
|---|---:|
| `CREATED` | 50 976 |
| `PICKED_UP` | 47 190 |
| `DELIVERED` | 45 018 |
| `CANCELLED` | 5 992 |
| **Total** | **149 176** |

### 6.2 Chiffre d'affaires et panier moyen (commandes livrées)

| Ville | CA total (MAD) | Panier moyen (MAD) | Commandes livrées |
|---|---:|---:|---:|
| Casablanca | 4 085 430,04 | 226,75 | 18 017 |
| Marrakech | 2 054 178,97 | 226,73 | 9 060 |
| Tanger | 2 046 944,80 | 228,28 | 8 967 |
| Rabat | 2 040 312,27 | 227,36 | 8 974 |

Résultats identiques entre l'API RDD (Partie 2), DataFrame et Spark SQL
(Partie 3).

### 6.3 Top 5 restaurants par volume livré (Partie 2)

| Rang | Restaurant | Commandes livrées |
|---:|---|---:|
| 1 | R-155 | 269 |
| 2 | R-137 | 262 |
| 3 | R-076 | 255 |
| 4 | R-154 | 254 |
| 5 | R-140 | 254 |

### 6.4 Graphe — degrés et centralité (Partie 4)

**Top 5 `inDegrees` (clients distincts par restaurant) :**

| Restaurant | Ville | Clients distincts |
|---|---|---:|
| R-155 — Le Comptoir Vert | Rabat | 258 |
| R-137 — Wok To Walk | Casablanca | 254 |
| R-076 — Pizza Hut | Casablanca | 248 |
| R-167 — Le Camion Burger | Casablanca | 247 |
| R-003 — Dragon d'Or | Rabat | 246 |

**Top 5 `outDegrees` (restaurants distincts par client) :**
C-08200 et C-08294 (14), puis C-01299, C-04709 et C-04828 (13).

**Top 5 PageRank :**

| Rang | Restaurant | Ville | PageRank |
|---:|---|---|---:|
| 1 | R-155 — Le Comptoir Vert | Rabat | 28,148 |
| 2 | R-010 — Dar Tajine | Casablanca | 27,870 |
| 3 | R-092 — Le Coq Doré | Rabat | 27,390 |
| 4 | R-137 — Wok To Walk | Casablanca | 27,250 |
| 5 | R-180 — Poulet Braisé | Marrakech | 27,200 |

**Autres résultats :**

- 1 seule composante connexe, contenant les 10 079 sommets ;
- 11 394 motifs client / deux restaurants de même catégorie ;
- `aggregateMessages` : CA par restaurant identique à `groupBy` sur les
  200 restaurants (aucun écart > 0,01 MAD) ;
- recommandations : catégorie préférée du client + restaurant non visité
  (ex. C-00001 → R-014, sushi à Casablanca).

### 6.5 Partie 5 — Streaming

| Indicateur | Valeur |
|---|---:|
| Micro-batches du sink console | 6 (flux brut) / 3 (complete) |
| Lignes écrites dans `bronze/orders_raw` | 13 988 |
| Événements avec plus de 10 min de retard | 4 155 |
| Retard maximal observé | 28,0 min |

### 6.6 Partie 6 — Silver et Gold

| Couche | Volume |
|---|---:|
| Silver `orders_clean` | 27 598 lignes |
| — Casablanca | 11 025 |
| — Rabat | 5 682 |
| — Marrakech | 5 454 |
| — Tanger | 5 437 |
| Gold `kpi_city_10min` (Delta) | 40 lignes, 35 versions |

Exemple de fenêtre tumbling 14:00–14:10, Casablanca : 1 844 commandes,
407 654,77 MAD, panier moyen 221,07 MAD, 224 annulations.

---

## 7. Incidents et corrections

| # | Symptôme | Cause | Correction | Fichiers |
|---:|---|---|---|---|
| 1 | Téléchargement Docker Hub très lent / coupures | réseau | relances successives des `pull` et du build | — |
| 2 | `ModuleNotFoundError: No module named 'pyspark'` | `PYTHONPATH` incomplet | ajout de `/opt/spark/python`, `pyspark.zip`, `py4j` + extraction du module `graphframes/` | `docker/spark/Dockerfile` |
| 3 | `spark-submit: executable file not found` | binaire absent du `PATH` | utilisation de `/opt/spark/bin/spark-submit` | scripts, README, rapport |
| 4 | `defaultParallelism = 2` au lieu de 4 | executors pas encore alloués | job de chauffe avant lecture | `partie1_cluster.py` |
| 5 | `getExecutorInfos()` non indexable via `.length` | tableau Java exposé via Py4J | lecture REST du master + repli | `partie1_cluster.py` |
| 6 | Port `8080` occupé | stack Frappe déjà démarré | publication de l'UI sur `18081` | `docker-compose.yml` + docs |
| 7 | `producer.py` ne trouvait pas `generate_restaurants` | chemin Python incomplet | ajout de `scripts/` au `sys.path` | `producer.py` |
| 8 | `mc ls -l` refusé | option inexistante dans cette version de `mc` | utilisation de `mc ls -r` | commandes |
| 9 | Avertissement CSS à l'export PDF | propriété `border-collapse` non implémentée | ignoré, sans impact sur le rendu | `export_report.py` |
| 10 | Captures non visualisables par l'agent | pas de support image | vérification via dimensions/fichiers et captures d'interfaces | — |
| 11 | `restaurant_name` et `category` nuls dans Silver | `restaurants.json` est du JSON Lines, lu avec `multiLine=true` (0 ligne) | lecture ligne à ligne + schéma explicite + `broadcast` | `partie6_pipeline.py` |
| 12 | Fenêtres Gold vides en mode `append` | le watermark attend la fin de fenêtre (~10 min) | run long de 20 min et producteur maintenu | commandes |
| 13 | `run_pipeline.ps1` s'arrête dès la Partie 1 (`NativeCommandError`) | PowerShell 5.1, `$ErrorActionPreference=Stop` et sorties stderr de Spark | helper `Invoke-SparkScript` qui redirige via `cmd /c` et teste `$LASTEXITCODE` | `run_pipeline.ps1` |

---

## 8. État actuel vérifié

Vérification du **02/12/2026 à 22:41** :

| Service | Statut |
|---|---|
| `kafka` | ✅ Up (healthy) |
| `minio` | ✅ Up |
| `minio-client` | ✅ Up |
| `spark-master` | ✅ Up |
| `spark-worker-1` | ✅ Up |
| `spark-worker-2` | ✅ Up |
| `spark-history` | ✅ Up |
| `jupyter` | ✅ Up |

- Spark Master UI : **HTTP 200** sur `http://127.0.0.1:18081/` ;
- couches Bronze, Silver, Gold présentes dans MinIO ;
- résultats des Parties 2, 3 et 4 écrits dans `lake/gold/` ;
- événements Spark conservés dans `spark-events/` et visibles dans le
  History Server.

---

## 9. Livrables

| Livrable | Chemin | État |
|---|---|---|
| Infrastructure Docker | `docker-compose.yml` | ✅ |
| Image Spark personnalisée | `docker/spark/Dockerfile` | ✅ |
| Configuration Spark | `docker/spark/spark-defaults.conf` | ✅ |
| Générateur de données | `producer.py` | ✅ |
| Référentiel restaurants | `data/restaurants.json` (200) | ✅ |
| Scripts Parties 1–4 | `scripts/partie1_cluster.py` … `partie4_graphframes.py` | ✅ |
| Rapport Markdown | `docs/RAPPORT.md` | ✅ |
| Rapport PDF (≤ 10 pages) | `docs/RAPPORT.pdf` (10 pages) | ✅ |
| Captures | `docs/screenshots/01…07.png` | ✅ 7 fichiers |
| Logs d'exécution | `docs/logs/` | ✅ |
| Guide d'utilisation | `README.md` | ✅ |
| Journal de bord | `docs/JOURNAL.md` | ✅ |

---

## 10. Reproductibilité

### 10.1 Orchestration automatique

```powershell
# Windows
.\run_pipeline.ps1

# Linux / macOS
./run_pipeline.sh
```

Le script construit l'image, démarre les services, génère les 50 000
commandes, copie le fichier dans Bronze et exécute les Parties 1 à 4.

### 10.2 Commandes manuelles essentielles

```bash
# Démarrer
docker compose up -d --build

# Générer l'historique
docker compose exec jupyter python3 /opt/workspace/producer.py \
  --mode file --n 50000

# Copier vers MinIO
docker compose exec minio-client mc cp /data/orders_history.jsonl \
  local/lake/bronze/history/orders_history.jsonl

# Parties 1 à 4
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie1_cluster.py
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie2_rdd.py
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie3_sql.py
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie4_graphframes.py

# Vérifier le lac
docker compose exec minio-client mc ls -r local/lake/
docker compose exec minio-client mc du -sh local/lake/

# Régénérer le rapport
python scripts/export_report.py
```

---

## 11. Limites et points d'attention

- **Port 8080** : réservé à un autre projet sur l'hôte ; l'UI Spark est sur
  `18081`. Ne pas modifier ce mapping sans vérifier les ports libres.
- **`spark-submit`** : toujours utiliser `/opt/spark/bin/spark-submit` dans
  les conteneurs.
- **Python** : l'image n'a pas d'alias `python`, utiliser `python3`.
- **Spark UI 4040** : accessible seulement pendant l'exécution d'une
  application ; après coup, utiliser le History Server (`18080`).
- **Fichiers de données volumineux** (`data/orders_history.jsonl`,
  `spark-events/`) : générés localement, non destinés au versionnement.
- **Capture n°6** : rendu du log, pas une capture native de l'UI Spark.
- **Retards > 10 min** : exclus des agrégations stateful (watermark), mais
  conservés dans Bronze pour un retraitement batch.
- **Sink console** : outil de diagnostic, sans garantie exactly-once ; seuls
  les sinks fichier/Delta sont durables.
- **Captures 08 à 11** : rendus des sorties console réelles (texte verbatim),
  pas des copies d'écran natives.

---

## 12. Prochaines étapes

1. Préparer la **soutenance de 10 minutes** (démonstration live du pipeline).
2. Ajouter un tableau de bord de supervision des requêtes streaming.
3. Tester la reprise après redémarrage complet de Kafka et de MinIO.
4. Mettre à jour ce journal après **chaque** modification.

---

*Fin du journal — toute nouvelle action doit être ajoutée en section 2.*
