#!/usr/bin/env python3
"""
common.py - Configuration partagée par les scripts PySpark (côté driver).

Ce module n'est importé que sur le driver : il ne contient aucune fonction
utilisée dans des closures exécutées sur les executors, donc il n'a pas besoin
d'être distribué via --py-files.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Emplacements du Data Lake (surchargeables par variables d'environnement)
# ---------------------------------------------------------------------------
LAKE = os.getenv("LAKE_ROOT", "s3a://lake")
BRONZE = f"{LAKE}/bronze"
SILVER = f"{LAKE}/silver"
GOLD = f"{LAKE}/gold"
REFERENTIEL = f"{LAKE}/referentiel"
CHECKPOINTS = f"{LAKE}/checkpoints"

ORDERS_HISTORY = os.getenv("ORDERS_HISTORY", f"{BRONZE}/history/orders_history.jsonl")
RESTAURANTS = os.getenv("RESTAURANTS", f"{REFERENTIEL}/restaurants.json")
SILVER_ORDERS = f"{SILVER}/orders_history"

# ---------------------------------------------------------------------------
# Schémas explicites (aucune inférence)
# ---------------------------------------------------------------------------
ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
])

# Variante "brute" : event_time lu en texte puis converti explicitement.
ORDERS_RAW_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("items_count", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("courier_id", StringType(), True),
    StructField("event_time", StringType(), True),
])

RESTAURANTS_SCHEMA = StructType([
    StructField("restaurant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])


def build_spark(app_name: str) -> SparkSession:
    """Construit une SparkSession connectée au cluster standalone.

    En l'absence de SPARK_MASTER_URL, on laisse spark-defaults.conf choisir
    (spark://spark-master:7077 dans l'image Docker).
    """
    builder = SparkSession.builder.appName(app_name)

    master = os.getenv("SPARK_MASTER_URL")
    if master:
        builder = builder.master(master)

    conf = {
        # --- MinIO / S3A ---
        "spark.hadoop.fs.s3a.endpoint": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        "spark.hadoop.fs.s3a.access.key": os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        "spark.hadoop.fs.s3a.secret.key": os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.aws.credentials.provider":
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        # --- Delta Lake ---
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog":
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    }
    for key, value in conf.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def banner(title: str, char: str = "=") -> None:
    line = char * 78
    print(f"\n{line}\n{title}\n{line}")


def show_df(df, n: int = 20, title: str | None = None, truncate: bool = False) -> None:
    if title:
        print(f"\n--- {title} ---")
    df.show(n, truncate=truncate)
