#!/usr/bin/env python3
"""
Partie 5 - Structured Streaming depuis Kafka.

Lit le topic `orders` en continu, parse les événements JSON avec le schéma
explicite de la Partie 3, puis :
  1. affiche le flux brut parsé dans un sink console (outputMode append) ;
  2. écrit le JSON brut dans lake/bronze/orders_raw/ (checkpoint dédié) ;
  3. calcule le nombre de commandes par ville et par statut (outputMode
     complete) ;
  4. ajoute un watermark de 10 minutes sur event_time et illustre son effet
     avec une agrégation par fenêtre de 10 minutes (outputMode append).

Exécution :
    docker compose exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        /opt/workspace/scripts/partie5_streaming.py \
        --duration 150 --starting-offsets earliest

Options :
    --duration SECONDES       durée d'exécution des requêtes (defaut 150)
    --starting-offsets MODE   earliest | latest (defaut earliest)
    --reset                   supprime les checkpoints de la Partie 5 avant de
                              démarrer (pour une démonstration propre)
"""
from __future__ import annotations

import argparse
import os
import sys
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (  # noqa: E402
    BRONZE,
    CHECKPOINTS,
    ORDERS_RAW_SCHEMA,
    banner,
    build_spark,
)

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")

CHECKPOINT_BRONZE = f"{CHECKPOINTS}/partie5_bronze"
CHECKPOINT_COUNTS = f"{CHECKPOINTS}/partie5_counts"
CHECKPOINT_WINDOW = f"{CHECKPOINTS}/partie5_window"
BRONZE_RAW = f"{BRONZE}/orders_raw"


def delete_path(spark, uri: str) -> None:
    """Supprime un chemin Hadoop/S3A (checkpoint) s'il existe."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(path):
        fs.delete(path, True)
        print(f"  checkpoint supprimé : {uri}")


def read_kafka(spark, starting_offsets: str):
    """Flux brut Kafka : clé, valeur, topic, partition, offset, timestamp."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "2000")
        .load()
    )


def parse_orders(raw):
    """value (binaire JSON) -> colonnes typées, sans inférence."""
    parsed = raw.select(
        F.col("key").cast(StringType()).alias("kafka_key"),
        F.col("value").cast(StringType()).alias("json"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(
            F.col("value").cast(StringType()), ORDERS_RAW_SCHEMA
        ).alias("o"),
    ).select(
        "kafka_key", "json", "topic", "partition", "offset", "kafka_timestamp",
        "o.order_id", "o.restaurant_id", "o.customer_id", "o.city",
        "o.status", "o.amount_mad", "o.items_count", "o.distance_km",
        "o.courier_id",
        F.to_timestamp(F.col("o.event_time"), TS_FORMAT).alias("event_time"),
    )
    return parsed


def main() -> None:
    parser = argparse.ArgumentParser(description="Partie 5 - Structured Streaming Kafka")
    parser.add_argument("--duration", type=int, default=150,
                        help="durée d'exécution en secondes (defaut 150)")
    parser.add_argument("--starting-offsets", default="earliest",
                        choices=["earliest", "latest"])
    parser.add_argument("--reset", action="store_true",
                        help="supprime les checkpoints de la Partie 5")
    args = parser.parse_args()

    spark = build_spark("FastFood-Partie5-StructuredStreaming")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    banner("PARTIE 5 - STRUCTURED STREAMING DEPUIS KAFKA")
    print(f"Kafka   : {KAFKA_BOOTSTRAP}")
    print(f"Topic   : {TOPIC}")
    print(f"Départ  : {args.starting_offsets}")
    print(f"Durée   : {args.duration} s")

    if args.reset:
        banner("SUPPRESSION DES CHECKPOINTS", "-")
        for path in (CHECKPOINT_BRONZE, CHECKPOINT_COUNTS, CHECKPOINT_WINDOW):
            delete_path(spark, path)

    # ------------------------------------------------------------------
    # 0. Lecture Kafka + parsing JSON typé
    # ------------------------------------------------------------------
    raw = read_kafka(spark, args.starting_offsets)
    parsed = parse_orders(raw).withWatermark("event_time", "10 minutes")

    # ------------------------------------------------------------------
    # 1. Sink console : flux brut parsé (append)
    # ------------------------------------------------------------------
    q_raw = (
        parsed.select(
            "offset", "city", "status", "order_id", "amount_mad",
            "event_time", "kafka_timestamp",
        )
        .writeStream.format("console")
        .option("truncate", "false")
        .option("numRows", "20")
        .outputMode("append")
        .trigger(processingTime="15 seconds")
        .queryName("q5_raw_console")
        .start()
    )

    # ------------------------------------------------------------------
    # 2. Sink Bronze : JSON brut tel que lu dans Kafka (texte ligne à ligne)
    # ------------------------------------------------------------------
    q_bronze = (
        raw.select(F.col("value").cast(StringType()).alias("value"))
        .writeStream.format("text")
        .option("path", BRONZE_RAW)
        .option("checkpointLocation", CHECKPOINT_BRONZE)
        .outputMode("append")
        .trigger(processingTime="15 seconds")
        .queryName("q5_bronze_raw")
        .start()
    )

    # ------------------------------------------------------------------
    # 3. Nombre de commandes par ville et par statut (complete)
    # ------------------------------------------------------------------
    counts = (
        parsed.groupBy("city", "status")
        .agg(F.count("*").alias("nb_evenements"))
    )
    q_counts = (
        counts.writeStream.format("console")
        .option("truncate", "false")
        .option("numRows", "40")
        .outputMode("complete")
        .trigger(processingTime="30 seconds")
        .queryName("q5_counts_city_status")
        .start()
    )

    # ------------------------------------------------------------------
    # 4. Watermark + fenêtre de 10 minutes
    #    outputMode("update") : chaque micro-batch publie les fenêtres
    #    modifiées, ce qui rend le flux visible immédiatement. En mode
    #    append, Spark attend que le watermark dépasse la fin de fenêtre
    #    (soit ~10 min de temps d'événement) avant d'émettre la ligne.
    # ------------------------------------------------------------------
    windowed = (
        parsed.groupBy(
            F.window("event_time", "10 minutes").alias("fenetre"),
            "city",
        )
        .agg(
            F.count("*").alias("nb_commandes"),
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
        )
    )
    q_window = (
        windowed.select(
            F.col("fenetre.start").alias("debut"),
            F.col("fenetre.end").alias("fin"),
            "city", "nb_commandes", "ca_mad",
        )
        .writeStream.format("console")
        .option("truncate", "false")
        .option("numRows", "40")
        .outputMode("update")
        .trigger(processingTime="30 seconds")
        .queryName("q5_window_watermark")
        .start()
    )

    print("\nRequêtes démarrées :")
    for q in spark.streams.active:
        print(f"  - {q.name} (id={q.id})")

    # ------------------------------------------------------------------
    # 5. Explication du watermark (théorie + cas concret)
    # ------------------------------------------------------------------
    banner("WATERMARK DE 10 MINUTES : QUE DEVIENT UN ÉVÉNEMENT EN RETARD ?", "-")
    print(
        "Le watermark suit le maximum d'event_time observé moins 10 minutes.\n"
        "Un événement dont event_time est antérieur à ce seuil est considéré\n"
        "comme 'trop tardif' :\n"
        "  - il est ignoré par les agrégations stateful (q5_window) : sa fenêtre\n"
        "    est déjà considérée comme close, la ligne n'est jamais émise ;\n"
        "  - il reste écrit dans Bronze (q5_bronze_raw), qui n'applique pas\n"
        "    de watermark : le lac conserve donc la donnée brute.\n"
        "Exemple : à 12h30, un événement daté 12h15 arrive avec 15 min de retard.\n"
        "Le watermark est à 12h20 : l'événement est exclu de la fenêtre 12h10-12h20\n"
        "et des KPI, mais présent dans bronze/orders_raw.\n"
        "En mode complete (q5_counts), l'agrégat est recalculé sur tout l'état\n"
        "encore retenu ; le watermark limite la taille de cet état, il ne\n"
        "'corrige' pas un KPI déjà publié. C'est pourquoi la couche Gold de la\n"
        "Partie 6 utilise append : une fenêtre n'est écrite qu'une seule fois."
    )

    # ------------------------------------------------------------------
    # 6. Attente puis arrêt propre
    # ------------------------------------------------------------------
    print(f"\nExécution pendant {args.duration} s (Ctrl+C pour arrêter)...")
    try:
        time.sleep(args.duration)
    except KeyboardInterrupt:
        print("\nArrêt demandé par l'utilisateur.")
    finally:
        for q in spark.streams.active:
            try:
                q.stop()
            except Exception as exc:  # noqa: BLE001
                print(f"  arrêt {q.name} : {exc}")

    banner("BILAN DES REQUÊTES", "-")
    for q in (q_raw, q_bronze, q_counts, q_window):
        progress = q.lastProgress
        if progress:
            print(
                f"{q.name:24} batch={progress.get('batchId')} "
                f"input={progress.get('numInputRows')} "
                f"processed={progress.get('processedRowsPerSecond')}"
            )
        else:
            print(f"{q.name:24} aucun batch terminé")

    # Vérification du contenu Bronze écrit pendant la session
    banner("VÉRIFICATION DE LA COUCHE BRONZE", "-")
    try:
        bronze = spark.read.text(BRONZE_RAW)
        print(f"Fichiers texte lus dans {BRONZE_RAW} : {bronze.count()} lignes")
        bronze.show(5, truncate=True)

        # --------------------------------------------------------------
        # Exemple concret tiré des logs : retard > 10 min = ignoré par
        # l'agrégation stateful, mais conservé dans Bronze.
        # --------------------------------------------------------------
        parsed = bronze.select(
            F.from_json("value", ORDERS_RAW_SCHEMA).alias("o")
        ).select("o.*").withColumn(
            "event_time", F.to_timestamp("event_time", TS_FORMAT)
        )
        max_ts = parsed.agg(F.max("event_time")).first()[0]
        if max_ts is not None:
            retard_s = F.unix_timestamp(F.lit(max_ts)) - F.unix_timestamp("event_time")
            trop_tard = (
                parsed.withColumn("retard_min", F.round(retard_s / 60.0, 1))
                .filter(F.col("retard_min") > 10)
            )
            nb = trop_tard.count()
            print(f"\nÉvénements présents dans Bronze avec plus de 10 min de retard")
            print(f"par rapport au maximum observé ({max_ts}) : {nb}")
            if nb:
                print("Ces événements sont ignorés par q5_window mais restent")
                print("dans la couche Bronze (rejouables en batch) :")
                trop_tard.select(
                    "order_id", "city", "status", "event_time", "retard_min"
                ).orderBy(F.desc("retard_min")).show(10, truncate=False)
            else:
                print("Aucun retard > 10 min sur cette session (échantillon trop court).")
    except Exception as exc:  # noqa: BLE001
        print(f"Lecture Bronze impossible : {exc}")

    banner("PARTIE 5 TERMINÉE")
    spark.stop()


if __name__ == "__main__":
    main()
