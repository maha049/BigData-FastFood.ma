#!/usr/bin/env python3
"""
Partie 6 - Pipeline de production Spark-Kafka.

Chaîne complète :
  Kafka (orders)
    -> parsing JSON typé + watermark 10 min
    -> dédoublonnage dropDuplicates(["order_id", "status"])
    -> jointure stream-static avec le référentiel restaurants + distance_band
    -> Silver : Parquet partitionné par city et event_date
    -> Gold   : KPI tumbling 10 min par ville dans une table Delta Lake
    -> fenêtre glissante 10 min / pas 5 min : taux d'annulation
    -> session_window 5 min par courier_id : durée de session d'un livreur

Le script exécute deux cycles séparés par une pause : les requêtes sont
arrêtées, le producteur continue d'émettre, puis les requêtes redémarrent avec
les mêmes checkpoints. Les offsets de reprise sont affichés pour prouver
l'absence de perte (les événements produits pendant la pause sont consommés au
redémarrage).

Exécution :
    docker compose exec spark-master spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/workspace/scripts/partie6_pipeline.py \\
        --duration 90 --pause 45

Options :
    --duration SECONDES   durée de chaque cycle de streaming (defaut 90)
    --pause SECONDES      temps d'arrêt entre les deux cycles (defaut 45)
    --starting-offsets    earliest | latest (defaut earliest)
    --reset               supprime les checkpoints et les tables de la Partie 6
"""
from __future__ import annotations

import argparse
import os
import sys
import time

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (  # noqa: E402
    CHECKPOINTS,
    GOLD,
    RESTAURANTS,
    RESTAURANTS_SCHEMA,
    SILVER,
    banner,
    build_spark,
)
from partie5_streaming import parse_orders, read_kafka  # noqa: E402

SILVER_CLEAN = f"{SILVER}/orders_clean"
GOLD_KPI = f"{GOLD}/kpi_city_10min"

CK = f"{CHECKPOINTS}/partie6"
CK_SILVER = f"{CK}/silver"
CK_GOLD = f"{CK}/gold"
CK_SLIDING = f"{CK}/sliding"
CK_SESSION = f"{CK}/session"

WATERMARK = "10 minutes"
TUMBLING = "10 minutes"
SLIDING = "10 minutes"
SLIDING_STEP = "5 minutes"
SESSION_GAP = "5 minutes"


# ---------------------------------------------------------------------------
# Utilitaires
# ---------------------------------------------------------------------------
def delete_path(spark, uri: str) -> None:
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(path):
        fs.delete(path, True)
        print(f"  supprimé : {uri}")


def distance_band(col):
    """court < 2 km <= moyen <= 5 km < long (équivalent de la Partie 3)."""
    return (
        F.when(col < 2, F.lit("court"))
        .when(col <= 5, F.lit("moyen"))
        .otherwise(F.lit("long"))
    )


def build_stream(spark, starting_offsets: str) -> DataFrame:
    """Kafka -> colonnes typées -> watermark -> dédoublonnage."""
    parsed = parse_orders(read_kafka(spark, starting_offsets))
    deduped = (
        parsed.withWatermark("event_time", WATERMARK)
        .dropDuplicates(["order_id", "status"])
        .withColumn("event_date", F.to_date("event_time"))
    )
    return deduped


def load_restaurants(spark) -> DataFrame:
    """Référentiel statique (JSONL), joint en stream-static (broadcast)."""
    restaurants = (
        spark.read.schema(RESTAURANTS_SCHEMA)
        .json(RESTAURANTS)
        .select(
            "restaurant_id",
            F.col("name").alias("restaurant_name"),
            F.col("city").alias("restaurant_city"),
            "category",
        )
    )
    return F.broadcast(restaurants)


# ---------------------------------------------------------------------------
# Construction des requêtes
# ---------------------------------------------------------------------------
def start_queries(spark, starting_offsets: str):
    stream = build_stream(spark, starting_offsets)
    restaurants = load_restaurants(spark)

    # ------------------------------------------------------------------
    # 1. Enrichissement (stream-static) + distance_band
    # ------------------------------------------------------------------
    enriched = stream.join(
        restaurants, on="restaurant_id", how="left"
    ).withColumn("distance_band", distance_band(F.col("distance_km")))

    # ------------------------------------------------------------------
    # 2. Sink Silver : Parquet partitionné par city et date
    # ------------------------------------------------------------------
    q_silver = (
        enriched.select(
            "order_id", "restaurant_id", "restaurant_name", "restaurant_city",
            "category", "customer_id", "city", "status", "amount_mad",
            "items_count", "distance_km", "distance_band", "courier_id",
            "event_time", "event_date",
        )
        .writeStream.format("parquet")
        .option("path", SILVER_CLEAN)
        .option("checkpointLocation", CK_SILVER)
        .partitionBy("city", "event_date")
        .outputMode("append")
        .trigger(processingTime="20 seconds")
        .queryName("q6_silver_orders_clean")
        .start()
    )

    # ------------------------------------------------------------------
    # 3. KPI tumbling 10 min par ville -> Delta Lake (Gold)
    # ------------------------------------------------------------------
    tumbling = (
        enriched.groupBy(
            F.window("event_time", TUMBLING).alias("fenetre"), "city"
        )
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.round(F.avg("amount_mad"), 2).alias("panier_moyen"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0))
            .alias("nb_annulees"),
        )
        .select(
            F.col("fenetre.start").alias("window_start"),
            F.col("fenetre.end").alias("window_end"),
            "city", "nb_commandes", "ca_mad", "panier_moyen", "nb_annulees",
        )
    )
    q_gold = (
        tumbling.writeStream.format("delta")
        .option("path", GOLD_KPI)
        .option("checkpointLocation", CK_GOLD)
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .queryName("q6_gold_kpi_city_10min")
        .start()
    )

    # ------------------------------------------------------------------
    # 4. Fenêtre glissante 10 min / pas 5 min : taux d'annulation
    # ------------------------------------------------------------------
    sliding = (
        enriched.groupBy(
            F.window("event_time", SLIDING, SLIDING_STEP).alias("fenetre"),
            "city",
        )
        .agg(
            F.count("*").alias("nb_commandes"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0))
            .alias("nb_annulees"),
        )
        .withColumn(
            "taux_annulation_pct",
            F.round(100.0 * F.col("nb_annulees") / F.col("nb_commandes"), 2),
        )
        .select(
            F.col("fenetre.start").alias("debut"),
            F.col("fenetre.end").alias("fin"),
            "city", "nb_commandes", "nb_annulees", "taux_annulation_pct",
        )
    )
    q_sliding = (
        sliding.writeStream.format("console")
        .option("truncate", "false")
        .option("numRows", "30")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .queryName("q6_sliding_cancel_rate")
        .start()
    )

    # ------------------------------------------------------------------
    # 5. Fenêtre session 5 min par livreur : durée de session
    # ------------------------------------------------------------------
    sessions = (
        enriched.groupBy(
            F.session_window("event_time", SESSION_GAP).alias("session"),
            "courier_id",
        )
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
        )
        .select(
            F.col("session.start").alias("debut"),
            F.col("session.end").alias("fin"),
            F.round(
                (F.unix_timestamp("session.end")
                 - F.unix_timestamp("session.start")) / 60.0, 1
            ).alias("duree_min"),
            "courier_id", "nb_commandes", "ca_mad",
        )
    )
    q_session = (
        sessions.writeStream.format("console")
        .option("truncate", "false")
        .option("numRows", "30")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .queryName("q6_session_courier")
        .start()
    )

    return [q_silver, q_gold, q_sliding, q_session]


def display_progress(queries, label: str) -> None:
    banner(f"{label} - DERNIER BATCH DE CHAQUE REQUÊTE", "-")
    for q in queries:
        p = q.lastProgress
        if not p:
            print(f"{q.name:28} aucun batch terminé")
            continue
        sources = p.get("sources") or [{}]
        start = sources[0].get("startOffset")
        end = sources[0].get("endOffset")
        print(
            f"{q.name:28} batch={p.get('batchId')} "
            f"input={p.get('numInputRows')} rows/s={p.get('processedRowsPerSecond')}"
        )
        if start or end:
            print(f"    offsets     : {start} -> {end}")


def stop_queries(queries) -> None:
    for q in queries:
        try:
            q.stop()
        except Exception as exc:  # noqa: BLE001
            print(f"  arrêt {q.name} : {exc}")


# ---------------------------------------------------------------------------
# Programme principal
# ---------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 6 - pipeline Spark-Kafka")
    parser.add_argument("--duration", type=int, default=90,
                        help="durée de chaque cycle de streaming (defaut 90)")
    parser.add_argument("--pause", type=int, default=45,
                        help="pause entre les deux cycles (defaut 45)")
    parser.add_argument("--starting-offsets", default="earliest",
                        choices=["earliest", "latest"])
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()

    spark = build_spark("FastFood-Partie6-Pipeline")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    # Delta : petites tables Gold, on limite le nombre de fichiers.
    spark.conf.set("spark.sql.files.maxRecordsPerFile", "100000")

    banner("PARTIE 6 - PIPELINE DE PRODUCTION SPARK-KAFKA")
    print(f"Silver : {SILVER_CLEAN}")
    print(f"Gold   : {GOLD_KPI} (Delta Lake)")
    print(f"Cycle  : {args.duration} s, pause {args.pause} s")

    if args.reset:
        banner("RÉINITIALISATION", "-")
        for path in (CK, SILVER_CLEAN, GOLD_KPI):
            delete_path(spark, path)

    # ------------------------------------------------------------------
    # Cycle 1 : démarrage à froid ou reprise sur checkpoint
    # ------------------------------------------------------------------
    banner("CYCLE 1 - DÉMARRAGE", "-")
    queries = start_queries(spark, args.starting_offsets)
    print("Requêtes actives : " + ", ".join(q.name for q in queries))
    time.sleep(args.duration)
    display_progress(queries, "FIN DU CYCLE 1")
    stop_queries(queries)

    # ------------------------------------------------------------------
    # Pause : le producteur continue d'écrire dans Kafka
    # ------------------------------------------------------------------
    banner(
        f"PAUSE DE {args.pause} s - LE PRODUCTEUR CONTINUE D'ÉCRIRE DANS KAFKA",
        "-",
    )
    print("Les messages émis maintenant ne sont pas consommés : ils seront lus")
    print("au redémarrage depuis le dernier offset commité dans le checkpoint.")
    time.sleep(args.pause)

    # ------------------------------------------------------------------
    # Cycle 2 : reprise au bon offset
    # ------------------------------------------------------------------
    banner("CYCLE 2 - REPRISE APRÈS ARRÊT", "-")
    queries = start_queries(spark, args.starting_offsets)
    time.sleep(args.duration)
    display_progress(queries, "FIN DU CYCLE 2")
    stop_queries(queries)

    # ------------------------------------------------------------------
    # Vérifications batch : Silver, Gold, historique Delta
    # ------------------------------------------------------------------
    banner("VÉRIFICATION DE LA COUCHE SILVER", "-")
    try:
        silver = spark.read.parquet(SILVER_CLEAN)
        print(f"Lignes Silver : {silver.count()}")
        silver.groupBy("city").count().orderBy(F.desc("count")).show(
            10, truncate=False
        )
        print("Exemple de lignes enrichies :")
        silver.select(
            "order_id", "city", "restaurant_name", "category",
            "distance_band", "status", "event_date",
        ).show(5, truncate=False)
    except Exception as exc:  # noqa: BLE001
        print(f"Lecture Silver impossible : {exc}")

    banner("VÉRIFICATION DE LA TABLE DELTA GOLD", "-")
    try:
        gold = spark.read.format("delta").load(GOLD_KPI)
        print(f"Lignes Gold : {gold.count()}")
        gold.orderBy("window_start", "city").show(30, truncate=False)
        print("\nDESCRIBE HISTORY :")
        spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI}`").select(
            "version", "timestamp", "operation", "operationParameters"
        ).show(10, truncate=False)
    except Exception as exc:  # noqa: BLE001
        print(f"Lecture Delta impossible : {exc}")

    banner("PARTIE 6 TERMINÉE")
    spark.stop()


if __name__ == "__main__":
    main()
