<div style="background-color:#0b3d6b; color:#ffffff; padding:16px 18px; margin:6px 0 16px 0;">
<div style="font-size:8.5pt; color:#cfe0f0;">Projet Écosystème Big Data 2 - FastFood.ma</div>
<div style="font-size:20pt; font-weight:bold; color:#ffffff;">Interfaces et services du projet</div>
<div style="font-size:10.5pt; color:#e6eef6;">Rôle de chaque interface web du cluster Spark, de MinIO et de JupyterLab</div>
</div>

**Objet du document.** Ce document décrit **toutes les interfaces** de la plateforme FastFood.ma : ce qu'elles affichent, à quoi elles servent, quand elles sont disponibles et comment les utiliser. Les données citées correspondent à l'état du cluster au 6 décembre 2026 (Spark 3.5.1, 1 master et 2 workers, Parties 1 à 6 exécutées).

**Remarque préalable.** Le projet ne comporte pas d'**application web métier** : il n'y a pas de site FastFood.ma développé pour l'utilisateur final. Les interfaces décrites ici sont des **outils d'infrastructure** : supervision du cluster, consultation de l'historique, navigation dans le lac de données et environnement de développement. C'est un point important à préciser en soutenance.

## 1. Vue d'ensemble des interfaces

La plateforme est déployée par `docker-compose.yml`. Elle expose **sept interfaces web** et quelques services sans interface graphique.

### 1.1 Les sept interfaces web

| # | Interface | URL | Conteneur | Disponibilité | Rôle principal |
|---|---|---|---|---|---|
| 1 | Spark Master UI | <http://localhost:18081> | `spark-master` | permanente | État **en direct** du cluster : workers, ressources, applications |
| 2 | Spark Worker UI 1 | <http://localhost:8081> | `spark-worker-1` | permanente | Détail du **worker 1** : executors, applications, charge |
| 3 | Spark Worker UI 2 | <http://localhost:8082> | `spark-worker-2` | permanente | Détail du **worker 2** : executors, applications, charge |
| 4 | Spark Application UI | <http://localhost:4040> | `spark-master` (driver) | **pendant un job** | Détail **live** de l'application en cours : jobs, stages, DAG, SQL |
| 5 | Spark History Server | <http://localhost:18080> | `spark-history` | permanente | Rejeu **post-mortem** des applications terminées |
| 6 | MinIO Console | <http://localhost:9001> | `minio` | permanente | Navigation dans le **lac de données** (bucket `lake`) |
| 7 | JupyterLab | <http://localhost:8888> | `jupyter` | permanente | Environnement **Python / PySpark** interactif |

### 1.2 Les services sans interface web

| Service | Port | Interface | Rôle |
|---|---|---|---|
| MinIO S3 API | `9000` | aucune (API HTTP S3) | Accès programme au stockage, utilisé par Spark via `s3a://` |
| Spark Master RPC | `7077` | aucune (protocole Spark) | Soumission des applications et enregistrement des workers |
| Kafka broker | `9092` (externe), `29092` (interne) | **aucune UI** dans le projet | Bus d'événements, topic `orders` en 3 partitions |

Kafka n'a pas de console web dans ce projet (pas de Kafdrop ni d'AKHQ) : on l'inspecte en ligne de commande, avec les scripts fournis dans l'image Kafka. Ce point est détaillé en section 8.

### 1.3 Où se situe chaque interface dans le pipeline

```text
producer.py  -->  Kafka (topic orders, 3 partitions)
                        |
                        v
             Spark 3.5 (1 master + 2 workers)
                        |
                        v
             MinIO (bucket lake : bronze / silver / gold)
```

- **Kafka** : entrée des événements ; pas d'UI, inspection en CLI.
- **Spark** : traitement ; trois niveaux d'UI (master, workers, application) plus l'historique.
- **MinIO** : stockage du lac ; console web pour l'humain, API S3 pour Spark.
- **JupyterLab** : poste de travail pour lancer et tester le code PySpark.

## 2. `http://localhost:18081` - Spark Master UI

C'est la console d'administration du **Spark Master**. Elle répond à la question : *le cluster est-il vivant, avec quelles machines et quelles ressources, et qu'a-t-on lancé dessus ?* Aucun résultat métier n'y est affiché.

### 2.1 L'en-tête : identité du master

```text
Spark Master at spark://spark-master:7077
Version 3.5.1 - Status: ALIVE
```

- `spark://spark-master:7077` est l'URL utilisée par `spark-submit` et par les sessions PySpark.
- `ALIVE` signifie que le processus master répond.
- Le master ne calcule rien : il enregistre les workers, répartit les ressources et lance les drivers.

### 2.2 Le tableau de synthèse

| Indicateur | Valeur observée | Lecture |
|---|---|---|
| Alive Workers | 2 | Les deux workers sont enregistrés et joignables |
| Cores in use | 4 au total, 0 utilisés | Capacité totale : 2 coeurs par worker |
| Memory in use | 4,0 GiB au total, 0 utilisé | Capacité totale : 2 GiB par worker |
| Applications | 0 en cours, 17 terminées | Le cluster est au repos ; 17 exécutions depuis le redémarrage du 5 décembre |
| Drivers | 0 en cours, 0 terminé | Aucun driver actif au moment de la capture |
| Status | ALIVE | Le service master fonctionne |

La mention **0 utilisé** ne signale pas un problème : aucun job ne tourne au moment de la capture. Les ressources sont disponibles pour la prochaine soumission.

### 2.3 Le tableau des workers

| Worker Id | Adresse | État | Coeurs | Mémoire |
|---|---|---|---|---|
| `worker-20261205140323-172.22.0.10-42089` | `172.22.0.10:42089` | ALIVE | 2 (0 utilisés) | 2,0 GiB |
| `worker-20261205140325-172.22.0.11-33157` | `172.22.0.11:33157` | ALIVE | 2 (0 utilisés) | 2,0 GiB |

- Les adresses `172.22.0.x` sont les IP internes du réseau Docker ; elles changent si l'on recrée les conteneurs.
- L'identifiant contient la date et l'heure d'enregistrement (5 décembre 2026, 14:03:23).
- Chaque worker offre **2 coeurs et 2 GiB**, soit **4 coeurs et 4 GiB** pour l'ensemble du cluster.

### 2.4 Les applications

**Running Applications (0)** : aucune application en cours.

**Completed Applications (17)** : dix-sept exécutions terminées, toutes soumises par l'utilisateur **`root`**. Le tableau ci-dessous détaille le **run final du 5 décembre** (Parties 1 à 6 + vérification) ; les huit autres applications sont des exécutions intermédiaires de mise au point des Parties 5 et 6 (14:04–15:53).

| Application | Coeurs | Mémoire / executor | Soumise (UTC) | État | Durée |
|---|---|---|---|---|---|
| `FastFood-Partie1-Cluster` (`-0008`) | 4 | 1024 MiB | 16:22:08 | FINISHED | 26 s |
| `FastFood-Partie1-Cluster` (`-0009`) | 4 | 1024 MiB | 16:24:11 | FINISHED | 20 s |
| `FastFood-Partie1-Cluster` (`-0010`) | 4 | 1024 MiB | 16:25:47 | FINISHED | 19 s |
| `FastFood-Partie2-RDD` (`-0011`) | 4 | 1024 MiB | 16:26:13 | FINISHED | 32 s |
| `FastFood-Partie3-DataFrames` (`-0012`) | 4 | 1024 MiB | 16:26:51 | FINISHED | 1,5 min |
| `FastFood-Partie4-GraphFrames` (`-0013`) | 4 | 1024 MiB | 16:28:29 | FINISHED | 3,4 min |
| `FastFood-Partie5-StructuredStreaming` (`-0014`) | 4 | 1024 MiB | 16:32:05 | FINISHED | 2,0 min |
| `FastFood-Partie6-Pipeline` (`-0015`) | 4 | 1024 MiB | 16:34:10 | FINISHED | 58,1 min |
| `FastFood-Partie6-Verification` (`-0016`) | 4 | 1024 MiB | 17:33:24 | FINISHED | 2,9 min |

- Chaque application demande **les 4 coeurs** et **1 GiB par executor** : les exécutions sont donc **séquentielles**, pas parallèles.
- Les trois lignes `Partie1-Cluster` sont les trois tentatives de mise en place du cluster ; la dernière (`-0010`) est la version retenue.
- La Partie 6 dure ~58 min car elle enchaîne deux cycles de streaming séparés par une pause de 2 min, puis les vérifications batch.

### 2.5 À quoi sert cette interface

1. **Vérifier que le cluster est opérationnel** : master `ALIVE`, workers enregistrés, coeurs et mémoire disponibles.
2. **Voir les applications soumises** : nom, identifiant, état (`RUNNING`, `FINISHED`, `FAILED`), heure de soumission, durée, ressources.
3. **Suivre la consommation** : coeurs et mémoire utilisés par les jobs en cours.
4. **Diagnostiquer** : worker mort, mémoire insuffisante, application bloquée ou en erreur.
5. **Récupérer l'URL du master** (`spark://spark-master:7077`) utilisée par `spark-submit` et par Jupyter.

### 2.6 Ce que cette interface ne montre pas

- Le **détail des jobs** : stages, tâches, DAG, SQL, executors. Cela se trouve dans l'UI de l'application (`4040`) pendant l'exécution, puis dans le History Server (`18080`).
- Le **code exécuté** et les **résultats métier** (CA par ville, PageRank, etc.).
- Les **workers en panne** : un worker arrêté disparaît de la liste ou passe à l'état `DEAD`.

## 3. `http://localhost:8081` et `http://localhost:8082` - Spark Worker UI

Chaque worker possède sa propre console. Elle répond à la question : *que fait ce worker précisément, et quelles applications y tournent ?*

### 3.1 Ce que l'on voit

| Champ | Exemple (port 8081) | Signification |
|---|---|---|
| Titre | `Spark Worker at 172.22.0.9:33313` | Identité du worker et adresse interne |
| ID | `worker-20261202161214-172.22.0.9-33313` | Identifiant unique, daté |
| Master URL | `spark://spark-master:7077` | Master auquel le worker est rattaché |
| Cores | `2 (0 Used)` | Coeurs offerts et coeurs occupés |
| Memory | `2.0 GiB (0.0 B Used)` | Mémoire offerte et mémoire utilisée |
| State | `ALIVE` | Le worker répond |

La page liste ensuite les **executors** et les **applications** qui utilisent ce worker. Pendant un job, on y voit la répartition réelle du travail entre les deux machines.

### 3.2 Correspondance ports et conteneurs

| URL | Conteneur | Worker affiché | Coeurs / mémoire |
|---|---|---|---|
| <http://localhost:8081> | `spark-worker-1` | `...172.22.0.9-33313` | 2 / 2 GiB |
| <http://localhost:8082> | `spark-worker-2` | `...172.22.0.5-33077` | 2 / 2 GiB |

Les adresses IP internes peuvent être inversées d'un démarrage à l'autre : c'est le **port publié** (8081 ou 8082) qui identifie le conteneur, pas l'IP.

### 3.3 À quoi cela sert

- Vérifier qu'un worker est bien **enregistré** auprès du master et qu'il est `ALIVE`.
- Voir **combien d'executors** tournent sur chaque machine.
- Diagnostiquer un déséquilibre : un worker qui ne reçoit aucune tâche, ou qui sature sa mémoire.
- Compléter la vue globale du master par une vue **par machine**.

En pratique, ces deux pages sont secondaires : le master (`18081`) suffit pour la démonstration, et le détail des tâches est dans l'application (`4040`) ou l'historique (`18080`).

## 4. `http://localhost:4040` - Spark Application UI

C'est l'interface **de l'application en cours d'exécution**. Elle n'existe que **pendant un job** : dès que le driver s'arrête, la page disparaît (le port est fermé) et les informations sont reprises par le History Server.

### 4.1 Quand est-elle disponible ?

- Le pipeline soumet les jobs depuis le conteneur `spark-master` :

```bash
docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/scripts/partie2_rdd.py
```

- Le driver tourne alors dans `spark-master`, et son UI est publiée par le mapping `4040:4040`.
- Si le port 4040 est déjà occupé, Spark prend 4041, 4042, etc. : il faut alors ouvrir l'URL affichée dans les logs (`SparkUI: http://...`).
- Si le driver tourne dans un notebook Jupyter, l'UI est créée dans le conteneur `jupyter` et n'est pas publiée sur l'hôte : c'est une limite de la configuration actuelle.

### 4.2 Les onglets

| Onglet | Contenu | Exemple dans le projet |
|---|---|---|
| **Jobs** | Jobs déclenchés par les actions, durée, statut | `count()`, `show()`, `write` de la Partie 2 |
| **Stages** | Stages, tâches, *shuffle read/write*, échecs | Shuffle de `reduceByKey` et `aggregateByKey` |
| **DAG Visualization** | Graphe des transformations et des stages | Lineage des RDD de la Partie 2 |
| **SQL** | Requêtes SQL/DataFrames, plans Catalyst, métriques | `explain(True)`, BroadcastHashJoin de la Partie 3 |
| **Storage** | RDD et DataFrames en cache | `cache()` sur les référentiels |
| **Executors** | Executors, coeurs, mémoire, entrées/sorties | Répartition sur les 2 workers |
| **Environment** | Version de Spark, configuration, jars | Vérification de Spark 3.5.1, GraphFrames, Delta |

C'est l'interface la plus **riche** pour analyser un traitement pendant qu'il tourne.

### 4.3 À quoi cela sert

- Comprendre **pourquoi un job est lent** : stage dominant, skew, shuffle excessif.
- Vérifier le **parallélisme** réel (nombre de tâches, nombre de partitions).
- Lire le **plan d'exécution** Catalyst d'une requête DataFrame.
- Vérifier que les **executors** sont bien répartis sur les deux workers.

### 4.4 Limite

L'UI disparaît à la fin du job et n'est pas consultable après coup. Pour conserver la preuve, il faut soit faire une capture pendant l'exécution, soit utiliser le **History Server** (`18080`), qui rejoue les mêmes informations depuis les event logs.

## 5. `http://localhost:18080` - Spark History Server

C'est le serveur d'historique. Il lit les *event logs* écrits par Spark dans `file:///opt/spark-events` et permet de **rouvrir après coup** tout ce qu'une application terminée a fait.

La page d'accueil affiche :

- la version de Spark (`3.5.1`) ;
- le répertoire des event logs (`file:///opt/spark-events`) ;
- la date de dernière mise à jour (heure locale du navigateur) ;
- le fuseau horaire du client ;
- un lien **Show incomplete applications** ;
- le tableau des applications.

### 5.1 Les applications enregistrées

Le History Server conserve **23 applications** : les 6 du 2 décembre (Parties 1 à 4) et les 17 du 5 décembre. Le tableau ci-dessous montre le **run final du 5 décembre** ; les applications du 2 décembre restent consultables plus bas dans la liste.

| Application | Début (UTC) | Durée | État |
|---|---|---|---|
| `FastFood-Partie6-Verification` (`-0016`) | 5 déc. 17:33:20 | 2 min 55 s | terminée |
| `FastFood-Partie6-Pipeline` (`-0015`) | 5 déc. 16:34:09 | 58 min 07 s | terminée |
| `FastFood-Partie5-StructuredStreaming` (`-0014`) | 5 déc. 16:32:03 | 2 min 00 s | terminée |
| `FastFood-Partie4-GraphFrames` (`-0013`) | 5 déc. 16:28:27 | 3 min 24 s | terminée |
| `FastFood-Partie3-DataFrames` (`-0012`) | 5 déc. 16:26:49 | 1 min 31 s | terminée |
| `FastFood-Partie2-RDD` (`-0011`) | 5 déc. 16:26:10 | 32 s | terminée |
| `FastFood-Partie1-Cluster` (`-0010`) | 5 déc. 16:25:44 | 19 s | terminée |
| `FastFood-Partie1-Cluster` (`-0009`) | 5 déc. 16:24:08 | 20 s | terminée |
| `FastFood-Partie1-Cluster` (`-0008`) | 5 déc. 16:22:05 | 26 s | terminée |

Le tableau affiche aussi la **version** de Spark, l'**App ID** cliquable, l'**utilisateur** (`root`), la date de dernière mise à jour et un bouton **Download** pour récupérer l'event log.

Les durées du History Server sont mesurées entre le début et la fin réels de l'application dans l'event log ; celles du Master UI sont arrondies et mesurées du point de vue du master. Un écart de quelques secondes est normal.

### 5.2 Ce que l'on peut ouvrir pour chaque application

| Onglet | Contenu | Utilité dans le projet |
|---|---|---|
| **Jobs** | Jobs, stages associés, statut, durée | Vérifier le déclenchement des actions |
| **Stages** | Tâches par stage, *shuffle read/write*, temps, échecs | Illustrer le shuffle et le découpage en stages |
| **DAG Visualization** | Graphe des transformations et des stages | Montrer le lineage et la paresse des transformations |
| **SQL** | Requêtes SQL/DataFrames, plans Catalyst, métriques | Analyser `explain(True)` et BroadcastHashJoin |
| **Storage** | RDD et DataFrames mis en cache | Vérifier les persistances |
| **Executors** | Executors, coeurs, mémoire, tâches, entrées/sorties | Vérifier la répartition sur les deux workers |
| **Environment** | Version de Spark, configuration, jars, variables | Prouver la configuration du cluster |

### 5.3 À quoi cela sert

1. **Prouver que chaque partie a réellement tourné** sur le cluster, avec horodatage et durée.
2. **Inspecter les jobs, stages et tâches** : nombre de tâches, volume de shuffle, temps par stage, échecs.
3. **Visualiser les DAG** : utile pour illustrer le lineage, les stages et le shuffle de la Partie 2.
4. **Consulter les requêtes SQL et les plans Catalyst** de la Partie 3.
5. **Vérifier l'environnement d'exécution** : version de Spark, configuration, jars, executors.
6. **Comparer les exécutions** entre elles, par exemple les trois tentatives de la Partie 1.

### 5.4 Ce que cette interface ne montre pas

- Les applications **encore en cours**, sauf via le lien **Show incomplete applications**.
- L'état **instantané** des ressources du cluster : pour cela, revenir au Master UI (`18081`).
- Les résultats métier eux-mêmes : ils sont dans les logs et dans MinIO.

## 6. `http://localhost:9001` - MinIO Console

C'est la console web de **MinIO**, le stockage objet compatible S3 qui héberge le lac de données. Elle répond à la question : *que contient le lac, et comment est-il organisé ?*

### 6.1 Connexion

| Champ | Valeur |
|---|---|
| URL | <http://localhost:9001> |
| Access Key | `minioadmin` |
| Secret Key | `minioadmin` |

Ces identifiants sont ceux de la démonstration, définis dans `docker-compose.yml`. Ils ne doivent pas être utilisés en production.

### 6.2 Ce que l'on voit

Après connexion, la console s'ouvre sur l'**Object Browser** :

- la liste des buckets, dont le bucket principal **`lake`** ;
- dans `lake`, les préfixes qui matérialisent les couches du lac :

| Préfixe | Contenu | Couche |
|---|---|---|
| `bronze/history/` | `orders_history.jsonl` brut | Bronze |
| `bronze/orders_raw/` | Commandes brutes JSON | Bronze |
| `silver/orders_history/` | Parquet partitionné par ville (`city=Casablanca`, etc.) | Silver |
| `silver/orders_clean/` | Données nettoyées | Silver |
| `gold/kpi_city_10min/` | Indicateurs agrégés | Gold |
| `referentiel/` | `restaurants.json` | Référentiel |
| `checkpoints/` | Points de reprise streaming | Technique |

Pour chaque objet, la console permet de **prévisualiser**, **télécharger**, **uploader**, **supprimer**, de voir la **taille**, la **date** et les **métadonnées**. Les menus complémentaires donnent accès aux **buckets**, aux **clés d'accès**, aux **utilisateurs**, aux **groupes**, aux **politiques** et au **monitoring**.

### 6.3 À quoi cela sert dans le projet

1. **Vérifier que le lake est bien alimenté** : présence de `bronze/history/orders_history.jsonl`, de `bronze/orders_raw/`, des dossiers `silver/orders_history/city=...` (Partie 3) et `silver/orders_clean/city=.../event_date=...` (Partie 6), ainsi que de `gold/kpi_city_10min/`.
2. **Contrôler le partitionnement Parquet** par ville (capture `04_parquet_silver.png`).
3. **Télécharger un résultat** ou une preuve pour le rapport.
4. **Diagnostiquer** un job qui n'écrit rien : bucket absent, préfixe vide, mauvais chemin `s3a://`.
5. **Montrer la structure bronze / silver / gold** en soutenance (capture `02_minio_bucket.png`).

### 6.4 Ce que cette interface ne montre pas

- Le **contenu métier** des fichiers Parquet : la console montre les objets, pas un tableau de données analysable. Pour lire les données, il faut Spark, `mc cat` ou un outil Parquet.
- Les **performances** des jobs : c'est le rôle des UI Spark.
- L'**API S3** utilisée par Spark : elle passe par le port `9000`, pas par la console. La console (`9001`) est l'interface humaine ; l'API (`9000`) est l'interface programme.

## 7. `http://localhost:8888` - JupyterLab

C'est l'environnement de développement Python/PySpark. Il répond à la question : *où écrire, tester et exécuter du code sur le cluster ?*

### 7.1 Connexion et espace de travail

| Champ | Valeur |
|---|---|
| URL | <http://localhost:8888> |
| Authentification | **aucun token, aucun mot de passe** (configuration de démonstration) |
| Version | JupyterLab 4.3.8 |
| Répertoire racine | `/opt/workspace` |

Le répertoire `/opt/workspace` contient :

- `scripts/` : les scripts PySpark des Parties 1 à 6 (`partie1_cluster.py` … `partie6_pipeline.py`, `verify_partie6.py`, `common.py`) ;
- `data/` : `restaurants.json`, `orders_history.jsonl` ;
- `notebooks/` : dossier prévu pour vos propres notebooks (vide au départ) ;
- `producer.py` : générateur d'événements (mode fichier ou Kafka).

La variable `SPARK_MASTER_URL=spark://spark-master:7077` est déjà positionnée : une session PySpark se connecte automatiquement au cluster.

### 7.2 Ce que l'on peut faire

- Ouvrir un **notebook Python** et créer une `SparkSession` :

```python
import sys
sys.path.insert(0, "/opt/workspace/scripts")
from common import build_spark

spark = build_spark("FastFood-Notebook")
spark.version
```

- Ouvrir une **console** Python ou un **terminal** dans le conteneur.
- Lancer `producer.py` en mode fichier ou Kafka.
- Tester une transformation, un schéma, une requête avant de l'intégrer à un script.
- Copier le contenu d'un script dans une cellule pour une démonstration pas à pas.

### 7.3 À quoi cela sert dans le projet

1. **Développement interactif** : itérer sur une requête sans relancer tout le pipeline.
2. **Démonstration** : exécuter quelques lignes et montrer un résultat en direct.
3. **Exploration** : inspecter un DataFrame, vérifier un schéma, compter des lignes.
4. **Dépannage** : tester la connexion au master, à MinIO ou à Kafka depuis le conteneur.

### 7.4 Limites

- Ce n'est **pas** l'outil d'exécution officiel du pipeline : les Parties 1 à 4 sont lancées en batch et les Parties 5 et 6 en streaming par `run_pipeline.ps1` / `run_pipeline.sh`, via `spark-submit`.
- Un job lancé depuis un notebook a son **driver dans le conteneur `jupyter`** : son UI `4040` n'est pas publiée sur l'hôte, contrairement aux jobs soumis depuis `spark-master`.
- L'absence de token est acceptable en local, **pas** sur un réseau ouvert.

## 8. Les services sans interface web

Tous les composants ne disposent pas d'une console graphique. C'est normal : leur rôle est de fournir des **protocoles** aux autres services.

### 8.1 Kafka (port 9092)

Kafka est le bus d'événements. Le projet crée un topic **`orders`** avec **3 partitions** et une réplication de 1. Il n'y a **pas d'UI Kafka** (ni Kafdrop, ni AKHQ, ni Confluent Control Center) : l'inspection se fait en ligne de commande.

```bash
# Décrire le topic
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --describe --topic orders

# Lire les derniers messages
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 --topic orders --from-beginning --max-messages 5
```

- `producer.py --mode kafka` publie les événements dans `orders`.
- Les Parties 2 à 4 lisent l'historique depuis MinIO ; les Parties 5 et 6 consomment Kafka en streaming et écrivent les couches Bronze, Silver et Gold dans MinIO.
- Le port `9092` est le listener externe (depuis Windows) ; `29092` est le listener interne (entre conteneurs).

### 8.2 MinIO S3 API (port 9000)

C'est l'API compatible S3 utilisée par Spark via `s3a://lake/...`. Elle n'est pas destinée à l'humain : on la teste avec `mc` (conteneur `minio-client`) ou avec un client S3.

```bash
docker compose exec minio-client mc ls --recursive local/lake/
```

### 8.3 Spark Master RPC (port 7077)

C'est le port de communication entre les drivers, les workers et le master. Il n'a pas d'interface web : c'est le protocole binaire de Spark. L'UI correspondante est `18081`.

## 9. Tableau comparatif des interfaces

| Interface | URL | Conteneur | Quand ? | Authentification | Question à laquelle elle répond |
|---|---|---|---|---|---|
| Spark Master UI | `18081` | `spark-master` | toujours | aucune | Le cluster est-il prêt ? Qui tourne dessus ? |
| Spark Worker UI 1 | `8081` | `spark-worker-1` | toujours | aucune | Que fait le worker 1 ? |
| Spark Worker UI 2 | `8082` | `spark-worker-2` | toujours | aucune | Que fait le worker 2 ? |
| Spark Application UI | `4040` | `spark-master` (driver) | pendant un job | aucune | Que fait l'application maintenant ? |
| Spark History Server | `18080` | `spark-history` | toujours | aucune | Qu'a fait l'application terminée ? |
| MinIO Console | `9001` | `minio` | toujours | `minioadmin` / `minioadmin` | Que contient le lac de données ? |
| JupyterLab | `8888` | `jupyter` | toujours | aucune (démo) | Où développer et tester le code ? |

Deux interfaces sont **complémentaires** et souvent confondues :

- **Master UI (`18081`)** : vision **infrastructure**, en direct, de haut niveau.
- **History Server (`18080`)** : vision **contenu d'exécution**, après coup, de bas niveau.

Et deux autres le sont aussi :

- **Application UI (`4040`)** : détail **live** d'un job.
- **History Server (`18080`)** : le même détail, mais **conservé** après la fin du job.

## 10. Utilisation lors de la soutenance

Scénario conseillé, cohérent avec `docs/MEMO_SOUTENANCE.md` :

| Ordre | Interface | Message à faire passer |
|---|---|---|
| 1 | `18081` | Le cluster est déployé : 1 master, 2 workers, 4 coeurs, 4 GiB, 17 applications terminées côté master |
| 2 | `8081` / `8082` | Chaque worker est `ALIVE` avec 2 coeurs et 2 GiB |
| 3 | `4040` (si un job tourne) | On voit les jobs, stages et le DAG en direct |
| 4 | `18080` | Les 23 exécutions sont conservées ; ouvrir un DAG (Partie 2), une requête SQL (Partie 3) ou une application de streaming (Partie 6) |
| 5 | `9001` | Le lac contient bronze, silver et gold ; montrer `silver/orders_history` (Partie 3) et `silver/orders_clean` (Partie 6) |
| 6 | `8888` | Environnement de développement PySpark, scripts et données disponibles |
| 7 | Kafka (CLI) | Topic `orders` en 3 partitions, alimenté par `producer.py` et consommé par les Parties 5 et 6 |

Captures du rapport et interfaces correspondantes :

| Capture | Interface |
|---|---|
| `01_spark_master_2_workers.png` | Spark Master UI (`18081`) |
| `02_minio_bucket.png` | MinIO Console (`9001`) |
| `03_dag_parties2_3.png` | History Server (`18080`) ou Application UI (`4040`) |
| `04_parquet_silver.png` | MinIO Console (`9001`), préfixes `silver/orders_history` (Partie 3) et `silver/orders_clean` (Partie 6) |
| `05_explain_partie3.png` | History Server (`18080`), onglet SQL |
| `06_pagerank_partie4.png` | History Server (`18080`) ou JupyterLab (`8888`) |
| `07_mc_ls_lake.png` | Terminal `minio-client` (pas une interface web) |
| `08_sink_console_partie5.png` | Terminal `spark-submit` (sink console) ou Application UI (`4040`) |
| `09_describe_history_gold.png` | Terminal `spark-sql` (`DESCRIBE HISTORY`) |
| `10_kafka_consumer_groups.png` | Terminal Kafka (`kafka-consumer-groups.sh`) |
| `11_checkpoints_offsets.png` | Terminal `minio-client` (`mc ls` / `mc cat`) |

## 11. Rappel technique : ports et conteneurs

| Élément | Valeur |
|---|---|
| Version de Spark | 3.5.1 |
| Master URL | `spark://spark-master:7077` |
| Master UI (interne) | `http://spark-master:8080` |
| Master UI (hôte) | `http://localhost:18081` |
| Workers | `spark-worker-1` (UI 8081) et `spark-worker-2` (UI 8082), 2 coeurs et 2 GiB chacun |
| Application UI | `http://localhost:4040` (publiée depuis `spark-master`, pendant un job) |
| History Server | `http://localhost:18080` |
| Event logs | `file:///opt/spark-events` (volume `./spark-events`) |
| MinIO Console | `http://localhost:9001` (`minioadmin` / `minioadmin`) |
| MinIO S3 API | `http://localhost:9000` (utilisée par Spark, non navigable) |
| JupyterLab | `http://localhost:8888` (sans token) |
| Kafka | `localhost:9092` (externe), `kafka:29092` (interne), topic `orders` |
| Utilisateur des jobs | `root` |

En résumé : `18081` et `8081`/`8082` montrent **l'infrastructure** ; `4040` et `18080` montrent **les exécutions** ; `9001` montre **les données** ; `8888` sert à **développer**. Kafka et l'API S3 n'ont pas d'interface web : ils sont conçus pour être utilisés par les programmes, pas par l'utilisateur.
