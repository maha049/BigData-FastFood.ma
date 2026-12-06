# Mémo de soutenance — Jalons 1 et 2 FastFood.ma

> **But :** pouvoir présenter le projet et répondre aux questions, fichier par fichier.
> **Durée cible :** 10 minutes de démonstration + questions.

---

## 1. À vérifier 5 minutes avant

```powershell
cd C:\Users\pc\Desktop\5dev3\BigData
docker compose ps
```

Les 8 services doivent être `Up` (Kafka `healthy`). Sinon :

```powershell
docker compose up -d
```

Ouvrir les onglets dans cet ordre :

1. `http://localhost:18081` — Spark Master
2. `http://localhost:18080` — Spark History
3. `http://localhost:9001` — console MinIO (`minioadmin` / `minioadmin`)
4. `http://localhost:8888` — JupyterLab (optionnel)
5. `docs/RAPPORT.pdf`
6. `docs/EXPLICATION.pdf`
7. `docs/JOURNAL.md`

---

## 2. Déroulé de la démonstration (10 minutes)

| Temps | Action | Ce que le prof voit | Phrase à dire |
|---|---|---|---|
| 0:00 | Terminal : `docker compose ps` | 8 services `Up`, Kafka `healthy` | « La plateforme est déployée avec Docker Compose : Kafka, MinIO, Spark, Jupyter. » |
| 0:40 | `http://localhost:18081` | 1 master, 2 workers `ALIVE`, 4 cœurs | « Le cluster Spark est en mode standalone : un maître et deux workers. » |
| 1:20 | `http://localhost:18080` | applications des Parties 1 à 6 | « Chaque partie est une application Spark ; on voit les DAG et les stages. » |
| 2:00 | `http://localhost:9001` → `lake` | `bronze/`, `silver/`, `gold/`, `checkpoints/` | « Le lac contient les trois couches et les checkpoints du streaming. » |
| 2:45 | `docs/logs/partie2.log` | CA par ville, top 5, lineage | « Voici la sortie réelle du calcul RDD. » |
| 3:30 | `docs/RAPPORT.pdf` (Parties 2 à 4) | tableaux, PageRank, composantes | « Le rapport reprend les chiffres obtenus, pas des chiffres inventés. » |
| 4:30 | `docs/screenshots/08_sink_console_partie5.png` | 3 micro-batches de l'agrégat `complete` | « Structured Streaming lit Kafka et publie des agrégats à chaque micro-batch. » |
| 5:30 | `docs/screenshots/09_describe_history_gold.png` | versions `STREAMING UPDATE` | « Chaque batch écrit une version ACID dans la table Delta Gold. » |
| 6:30 | `docs/screenshots/11_checkpoints_offsets.png` | offsets batch 14 → 15 | « Après l'arrêt, la reprise part exactement du dernier offset commité. » |
| 7:30 | Relancer la Partie 1 en direct (21 s) | job Spark visible dans l'UI | « Je relance la validation du cluster devant vous. » |
| 9:00 | `docs/JOURNAL.md` | historique daté des modifications | « Le journal trace toutes les étapes du projet. » |

Commande pour relancer la Partie 1 en direct :

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  /opt/workspace/scripts/partie1_cluster.py
```

---

## 3. Fichiers à savoir montrer

| Fichier | Ce qu'il prouve | Quand |
|---|---|---|
| `docker-compose.yml` | Kafka, 1 master, 2 workers, MinIO, Jupyter | Au début |
| `docker/spark/Dockerfile` | image Spark + GraphFrames + Delta + S3A + Kafka | Si question sur l'installation |
| `producer.py` | génération des commandes (fichier et Kafka) | Question sur les données |
| `scripts/partie1_cluster.py` | validation du cluster | Démo live |
| `scripts/partie2_rdd.py` | RDD : `reduceByKey`, `aggregateByKey`, lineage | Question RDD |
| `scripts/partie3_sql.py` | DataFrames, SQL, `explain(True)`, écriture Silver | Question Catalyst |
| `scripts/partie4_graphframes.py` | PageRank, composantes, `find`, `aggregateMessages` | Question graphes |
| `scripts/partie5_streaming.py` | lecture Kafka, `from_json`, console, Bronze, watermark | Question streaming |
| `scripts/partie6_pipeline.py` | dédoublonnage, jointure, Silver, Gold Delta, reprise | Question production |
| `docs/logs/partie1.log` … `partie6.log` | traces d'exécution réelles | Preuve |
| `docs/screenshots/01…11.png` | captures obligatoires | Preuve visuelle |
| `docs/RAPPORT.pdf` | rapport (10 pages : couverture avec sommaire + 9 pages numérotées) | Support |
| `docs/EXPLICATION.pdf` | explication détaillée en couleur | Support |
| `docs/JOURNAL.md` | historique daté | Sérieux du travail |

---

## 4. Chiffres à connaître par cœur

| Indicateur | Valeur |
|---|---:|
| Commandes générées (historique) | 50 000 |
| Événements historiques | 149 176 |
| Commandes `DELIVERED` | 45 018 |
| CA Casablanca | 4 085 430,04 MAD |
| Panier moyen | environ 227 MAD |
| Sommets du graphe | 10 079 |
| Arêtes | 43 707 |
| Composantes connexes | 1 |
| Workers / cœurs | 2 / 4 |
| Micro-batches Partie 5 | 6 (flux brut) / 3 (complete) |
| Lignes Bronze `orders_raw` | 13 988 |
| Événements > 10 min de retard | 4 155 |
| Lignes Silver `orders_clean` | 27 598 |
| Lignes Gold `kpi_city_10min` | 40 |
| Versions Delta Gold | 35 (0 à 34) |
| Reprise offsets (p0 / p1 / p2) | 9 985 / 9 777 / 10 216 → 10 651 / 10 428 / 10 897 |

---

## 5. Questions probables et réponses courtes

**Pourquoi Spark plutôt que MapReduce ?**
Spark garde les données en mémoire et construit un DAG. Pour les algorithmes itératifs comme PageRank, cela évite d'écrire sur disque à chaque étape ; MapReduce relit et réécrit HDFS entre chaque job.

**Différence entre RDD et DataFrame ?**
Le RDD manipule des objets Python sans schéma : le développeur optimise lui-même. Le DataFrame a un schéma et passe par Catalyst (optimisation) et Tungsten (exécution native), donc le code est plus court et plus rapide.

**Qu'est-ce qu'un shuffle ?**
C'est la redistribution des données entre partitions pour regrouper les clés. `reduceByKey` et les jointures en provoquent. C'est l'étape la plus coûteuse car elle passe par le réseau.

**Pourquoi un BroadcastHashJoin ?**
La table `restaurants` ne fait que 200 lignes. Spark la copie sur chaque worker au lieu de redistribuer les événements : moins de réseau.

**PageRank, c'est quoi exactement ?**
Un restaurant est important s'il est fréquenté par des clients eux-mêmes connectés à beaucoup de restaurants. C'est une importance structurelle, différente du simple volume de commandes.

**Une seule composante connexe, cela signifie quoi ?**
Que tous les clients et restaurants sont reliés, directement ou indirectement : aucun sous-graphe isolé.

**Qu'est-ce qu'une table infinie ?**
Un flux Structured Streaming est vu comme une table qui grandit sans fin : chaque message Kafka ajoute une ligne. Une requête produit une table résultat recalculée à chaque micro-batch.

**Micro-batch ou traitement continu ?**
Le micro-batch (`trigger(processingTime="15 seconds")`) traite un lot à intervalle fixe : simple, stateful, adapté à notre pipeline. Le mode continu (`trigger(continuous="1 second")`) enchaîne les tâches sans barrière de batch : latence plus faible, mais opérations limitées et pas d'agrégations stateful dans Spark 3.5.

**Les trois modes de sortie ?**
`append` : seulement les nouvelles lignes ; `update` : les lignes modifiées ; `complete` : toute la table résultat à chaque batch (agrégats seulement). Nous utilisons `append` pour les sinks durables et `update` pour rendre les fenêtres visibles tout de suite.

**À quoi sert le watermark de 10 minutes ?**
Il fixe un seuil `max(event_time) − 10 min`. Un événement plus ancien est ignoré par les agrégations stateful (fenêtre déjà close), mais il reste dans Bronze. Il borne aussi la taille de l'état conservé.

**Comment garantit-on l'exactly-once ?**
Trois conditions : source rejouable (Kafka), checkpoint atomique (offsets + état validés ensemble) et sink idempotent ou transactionnel (Delta Lake). Le sink console, lui, ne garantit rien : pas d'offset persistant.

**Pourquoi `kafka-consumer-groups.sh` ne montre aucun groupe Spark ?**
Structured Streaming ne commit pas ses offsets dans Kafka : il les stocke dans le checkpoint MinIO. Un consommateur classique (`--group verif`) apparaît, lui, avec `CURRENT-OFFSET` et `LAG`.

**Pourquoi les fenêtres Gold n'apparaissent-elles qu'après ~10 minutes ?**
En mode `append`, Spark attend que le watermark dépasse la fin de la fenêtre avant de l'écrire. C'est ce qui garantit qu'une fenêtre n'est émise qu'une fois, sans correction ultérieure.

**Les données sont-elles réelles ?**
Non. `producer.py` génère les commandes ; 5 % sont retardées et 2 % dupliquées pour rendre le nettoyage réaliste. L'entreprise FastFood.ma est fictive.

---

## 6. Où est quoi dans le code

| Notion | Fichier | Ligne |
|---|---|---|
| CA par ville en RDD | `scripts/partie2_rdd.py` | 90-95 |
| Panier moyen (`aggregateByKey`) | `scripts/partie2_rdd.py` | 98-110 |
| Top 5 restaurants | `scripts/partie2_rdd.py` | 113-116 |
| Lineage (`toDebugString`) | `scripts/partie2_rdd.py` | 135-145 |
| Écriture Silver partitionnée | `scripts/partie3_sql.py` | 227 |
| `explain(True)` | `scripts/partie3_sql.py` | 237-244 |
| PageRank | `scripts/partie4_graphframes.py` | 145-159 |
| Composantes connexes | `scripts/partie4_graphframes.py` | 186 |
| Motifs (`find`) | `scripts/partie4_graphframes.py` | 206 |
| `aggregateMessages` | `scripts/partie4_graphframes.py` | 271-280 |
| Lecture Kafka + `from_json` | `scripts/partie5_streaming.py` | 66-98 |
| Sink Bronze + checkpoint | `scripts/partie5_streaming.py` | 152-161 |
| Watermark + fenêtre | `scripts/partie5_streaming.py` | 187-210 |
| Dédoublonnage + jointure | `scripts/partie6_pipeline.py` | 93-132 |
| Sink Silver partitionné | `scripts/partie6_pipeline.py` | 137-152 |
| KPI tumbling → Delta | `scripts/partie6_pipeline.py` | 157-182 |
| Fenêtre glissante / session | `scripts/partie6_pipeline.py` | 187-247 |

---

## 7. À éviter

- Dire « j'ai tout fait seul » si le travail est en binôme : le rapport porte deux noms.
- Annoncer que seules les Parties 1 à 4 sont faites : les Parties 5 et 6 sont terminées et exécutées.
- Montrer un fichier que vous ne savez pas expliquer.
- Réciter le PDF : le professeur pose des questions sur le code et les résultats.
- Laisser Docker éteint : vérifiez `docker compose ps` avant d'entrer.
