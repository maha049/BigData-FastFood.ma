#!/usr/bin/env python3
"""
Partie 3 - Spark SQL et DataFrames.

- Lecture de orders_history.jsonl et restaurants.json avec un schéma explicite
  (StructType), sans inférence.
- CA par ville avec l'API DataFrame, puis en SQL (createOrReplaceTempView).
- Jointure commandes x restaurants -> CA par catégorie et par ville.
- UDF distance_band vs when/otherwise + mesure des performances.
- Écriture Parquet partitionnée par city dans lake/silver/orders_history/.
- explain(True) sur la jointure (plan logique, plan optimisé, plan physique).
- Comparaison RDD / DataFrame sur le même calcul.

Exécution :
    docker compose exec spark-master spark-submit \\
        --master spark://spark-master:7077 /opt/workspace/scripts/partie3_sql.py
"""
from __future__ import annotations

import os
import sys
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.functions import udf

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (  # noqa: E402
    GOLD,
    ORDERS_RAW_SCHEMA,
    ORDERS_HISTORY,
    RESTAURANTS,
    RESTAURANTS_SCHEMA,
    SILVER_ORDERS,
    banner,
    build_spark,
)

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def distance_band_py(distance_km):
    """UDF Python (sérialisée vers les executors)."""
    if distance_km is None:
        return None
    if distance_km < 2:
        return "court"
    if distance_km <= 5:
        return "moyen"
    return "long"


def read_orders(spark):
    """Lecture JSON avec schéma explicite + conversion explicite de event_time."""
    df = spark.read.schema(ORDERS_RAW_SCHEMA).json(ORDERS_HISTORY)
    return df.withColumn(
        "event_time", F.to_timestamp(F.col("event_time"), TS_FORMAT)
    )


def read_restaurants(spark):
    return spark.read.schema(RESTAURANTS_SCHEMA).json(RESTAURANTS)


def timeit(fn, repeats: int = 3):
    """Exécute fn() `repeats` fois et renvoie (résultat, meilleur temps)."""
    best = float("inf")
    result = None
    for _ in range(repeats):
        start = time.perf_counter()
        result = fn()
        elapsed = time.perf_counter() - start
        best = min(best, elapsed)
    return result, best


def main() -> None:
    spark = build_spark("FastFood-Partie3-DataFrames")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    t_start = time.time()

    banner("PARTIE 3 - SPARK SQL / DATAFRAMES")

    # ------------------------------------------------------------------
    # 1. Lecture avec schémas explicites
    # ------------------------------------------------------------------
    orders = read_orders(spark)
    restos = read_restaurants(spark)

    print(f"Fichier commandes  : {ORDERS_HISTORY}")
    print(f"Fichier restaurants: {RESTAURANTS}")
    print("\nSchéma des commandes :")
    orders.printSchema()
    print("Schéma des restaurants :")
    restos.printSchema()

    n_orders = orders.count()
    n_restos = restos.count()
    print(f"Lignes commandes   : {n_orders}")
    print(f"Lignes restaurants : {n_restos}")

    delivered = orders.filter(F.col("status") == "DELIVERED").cache()
    n_delivered = delivered.count()
    print(f"Commandes DELIVERED : {n_delivered}")

    # ------------------------------------------------------------------
    # 2a. CA par ville - API DataFrame
    # ------------------------------------------------------------------
    ca_df = (
        delivered
        .groupBy("city")
        .agg(
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.count("*").alias("nb_commandes"),
        )
        .orderBy(F.desc("ca_mad"))
    )
    banner("2a. CA PAR VILLE - API DATAFRAME", "-")
    ca_df.show(truncate=False)

    # ------------------------------------------------------------------
    # 2b. CA par ville - SQL
    # ------------------------------------------------------------------
    delivered.createOrReplaceTempView("orders_delivered")
    ca_sql = spark.sql("""
        SELECT city,
               ROUND(SUM(amount_mad), 2) AS ca_mad,
               COUNT(*)                  AS nb_commandes
        FROM   orders_delivered
        GROUP  BY city
        ORDER  BY ca_mad DESC
    """)
    banner("2b. CA PAR VILLE - SPARK SQL", "-")
    ca_sql.show(truncate=False)

    # ------------------------------------------------------------------
    # 3. Jointure commandes x restaurants -> CA par catégorie et ville
    # ------------------------------------------------------------------
    restos_clean = (
        restos
        .withColumnRenamed("city", "resto_city")
        .withColumnRenamed("name", "restaurant_name")
        .withColumnRenamed("latitude", "resto_lat")
        .withColumnRenamed("longitude", "resto_lon")
    )
    # La couche Silver conserve tout le cycle de vie des commandes (tous les
    # statuts) ; les analyses ci-dessous filtrent explicitement DELIVERED.
    enriched = orders.join(restos_clean, on="restaurant_id", how="left").cache()
    joined = enriched.filter(F.col("status") == "DELIVERED").cache()

    ca_cat = (
        joined
        .groupBy("city", "category")
        .agg(
            F.round(F.sum("amount_mad"), 2).alias("ca_mad"),
            F.count("*").alias("nb_commandes"),
        )
        .orderBy("city", F.desc("ca_mad"))
    )
    banner("3. CA PAR CATÉGORIE ET PAR VILLE", "-")
    ca_cat.show(40, truncate=False)

    # ------------------------------------------------------------------
    # 4. UDF distance_band vs when/otherwise
    # ------------------------------------------------------------------
    band_udf = udf(distance_band_py, StringType())

    def with_udf():
        return (
            joined
            .withColumn("distance_band", band_udf(F.col("distance_km")))
            .groupBy("distance_band").count()
            .collect()
        )

    def with_when():
        band = (
            F.when(F.col("distance_km") < 2, F.lit("court"))
             .when(F.col("distance_km") <= 5, F.lit("moyen"))
             .otherwise(F.lit("long"))
        )
        return (
            joined
            .withColumn("distance_band", band)
            .groupBy("distance_band").count()
            .collect()
        )

    udf_rows, t_udf = timeit(with_udf, repeats=3)
    when_rows, t_when = timeit(with_when, repeats=3)

    banner("4. UDF vs WHEN/OTHERWISE", "-")
    print("Répartition (UDF) :")
    for row in sorted(udf_rows, key=lambda r: str(r["distance_band"])):
        print(f"  {row['distance_band']:<8} {row['count']:>8}")
    print("\nRépartition (when/otherwise) :")
    for row in sorted(when_rows, key=lambda r: str(r["distance_band"])):
        print(f"  {row['distance_band']:<8} {row['count']:>8}")
    print(f"\nTemps UDF Python        : {t_udf:.3f} s (meilleur sur 3)")
    print(f"Temps when/otherwise    : {t_when:.3f} s (meilleur sur 3)")
    if t_when > 0:
        print(f"Accélération            : x{t_udf / t_when:.2f}")

    # ------------------------------------------------------------------
    # 5. Écriture Parquet partitionnée par ville (couche Silver)
    # ------------------------------------------------------------------
    band_expr = (
        F.when(F.col("distance_km") < 2, F.lit("court"))
         .when(F.col("distance_km") <= 5, F.lit("moyen"))
         .otherwise(F.lit("long"))
    )
    silver = (
        enriched
        .withColumn("distance_band", band_expr)
        .withColumn("order_date", F.to_date("event_time"))
        .select(
            "order_id", "restaurant_id", "restaurant_name", "customer_id",
            "city", "status", "amount_mad", "items_count", "distance_km",
            "distance_band", "courier_id", "event_time", "order_date",
            "category", "resto_lat", "resto_lon",
        )
    )
    banner("5. ÉCRITURE PARQUET SILVER (partitionné par city)", "-")
    print(f"Destination : {SILVER_ORDERS}")
    silver.write.mode("overwrite").partitionBy("city").parquet(SILVER_ORDERS)
    print("Écriture terminée.")

    # Vérification de la relecture
    reread = spark.read.parquet(SILVER_ORDERS)
    print(f"Lignes relues depuis Silver : {reread.count()}")
    print("Partitions (villes) :")
    reread.select("city").distinct().orderBy("city").show(truncate=False)

    # ------------------------------------------------------------------
    # 6. explain(True) sur la jointure
    # ------------------------------------------------------------------
    banner("6. EXPLAIN(TRUE) DE LA JOINTURE", "-")
    try:
        plan = joined._jdf.explainString(True)
        print(plan)
    except Exception:  # noqa: BLE001
        joined.explain(True)
        plan = "(voir sortie console)"

    print("\n>>> Lecture du plan :")
    print("  - '== Parsed Logical Plan =='      : plan logique non résolu")
    print("  - '== Analyzed Logical Plan =='    : plan logique analysé (types, colonnes)")
    print("  - '== Optimized Logical Plan =='   : plan optimisé par Catalyst")
    print("  - '== Physical Plan =='            : plan physique (jointure réelle)")
    print("  Le référentiel restaurants (200 lignes) est minuscule :")
    print("  Catalyst choisit un BroadcastHashJoin (pas de shuffle de la")
    print("  grande table). Si le seuil de broadcast était dépassé, on")
    print("  obtiendrait un SortMergeJoin (tri + shuffle des deux côtés).")

    # ------------------------------------------------------------------
    # 7. Comparaison RDD vs DataFrame sur le même calcul (CA par ville)
    # ------------------------------------------------------------------
    banner("7. BENCHMARK RDD vs DATAFRAME (CA par ville)", "-")

    def ca_dataframe():
        return (
            delivered.groupBy("city")
            .agg(F.round(F.sum("amount_mad"), 2).alias("ca_mad"))
            .collect()
        )

    def ca_rdd():
        return (
            delivered.rdd
            .map(lambda r: (r["city"], float(r["amount_mad"] or 0.0)))
            .reduceByKey(lambda a, b: a + b)
            .collect()
        )

    df_rows, t_df = timeit(ca_dataframe, repeats=3)
    rdd_rows, t_rdd = timeit(ca_rdd, repeats=3)
    print(f"DataFrame : {t_df:.3f} s (meilleur sur 3)")
    print(f"RDD       : {t_rdd:.3f} s (meilleur sur 3)")
    if t_df > 0:
        print(f"Rapport RDD/DataFrame : x{t_rdd / t_df:.2f}")
    print("\nNote : le DataFrame bénéficie de Catalyst (optimisation du plan)")
    print("et de Tungsten (codegen, format binaire). Le RDD Python paie la")
    print("sérialisation Py4J et l'exécution de lambdas Python par ligne.")

    elapsed = time.time() - t_start
    print(f"\nTemps total Partie 3 : {elapsed:.2f} s")

    # ------------------------------------------------------------------
    # Sauvegarde du plan et des résultats dans la couche Gold
    # ------------------------------------------------------------------
    lines = ["PARTIE 3 - PLAN D'EXECUTION (EXPLAIN)", "", plan, "",
             "Benchmark", f"DataFrame_s;{t_df:.3f}", f"RDD_s;{t_rdd:.3f}",
             f"UDF_s;{t_udf:.3f}", f"when_s;{t_when:.3f}"]
    try:
        (spark.sparkContext.parallelize(lines, 1)
         .saveAsTextFile(f"{GOLD}/partie3_explain"))
        print(f"Plan écrit dans {GOLD}/partie3_explain")
    except Exception as exc:  # noqa: BLE001
        print(f"[avertissement] écriture Gold impossible : {exc}")

    banner("PARTIE 3 TERMINÉE")
    spark.stop()


if __name__ == "__main__":
    main()
