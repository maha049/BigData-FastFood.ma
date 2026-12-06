#!/usr/bin/env python3
"""
verify_partie6.py - Relevé des résultats batch de la Partie 6.

À exécuter après un run de partie6_pipeline.py pour extraire les chiffres
définitifs (Silver, Gold Delta, historique, fenêtre glissante, sessions) sans
dépendre de la sortie console du job de streaming.

Exécution :
    docker compose exec -T spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/workspace/scripts/verify_partie6.py
"""
from __future__ import annotations

import os
import sys

from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import GOLD, SILVER, banner, build_spark  # noqa: E402

SILVER_CLEAN = f"{SILVER}/orders_clean"
GOLD_KPI = f"{GOLD}/kpi_city_10min"


def main() -> None:
    spark = build_spark("FastFood-Partie6-Verification")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    banner("SILVER - s3a://lake/silver/orders_clean")
    silver = spark.read.parquet(SILVER_CLEAN)
    total = silver.count()
    print(f"Lignes Silver : {total}")
    silver.groupBy("city").count().orderBy(F.desc("count")).show(10, truncate=False)
    print("Exemple de lignes enrichies :")
    silver.select(
        "order_id", "city", "restaurant_name", "category",
        "distance_band", "status", "event_date",
    ).show(5, truncate=False)
    silver.createOrReplaceTempView("silver")

    banner("GOLD DELTA - s3a://lake/gold/kpi_city_10min")
    gold = spark.read.format("delta").load(GOLD_KPI)
    print(f"Lignes Gold : {gold.count()}")
    gold.orderBy("window_start", "city").show(60, truncate=False)

    hist = spark.sql(f"DESCRIBE HISTORY delta.`{GOLD_KPI}`")
    versions = hist.count()
    print(f"Versions Delta : {versions}")
    hist.select("version", "timestamp", "operation").orderBy(
        F.desc("version")
    ).show(8, truncate=False)

    banner("FENETRE GLISSANTE - taux d'annulation (recalcul batch)")
    gold.createOrReplaceTempView("gold")
    first_window = gold.select(F.min("window_start")).first()[0]
    last_window = gold.select(F.max("window_start")).first()[0]
    print(f"Fenêtres Gold de {first_window} à {last_window}")
    spark.sql(
        f"""
        SELECT city,
               COUNT(*) AS commandes,
               SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS annulations,
               ROUND(100.0 * SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END)
                     / COUNT(*), 2) AS taux_pct
        FROM silver
        WHERE event_time >= TIMESTAMP '{first_window}'
          AND event_time <  TIMESTAMP '{first_window}' + INTERVAL 10 MINUTES
        GROUP BY city
        ORDER BY city
        """
    ).show(truncate=False)

    banner("SESSIONS - plus longues sessions livreur (recalcul batch)")
    spark.sql(
        """
        WITH marque AS (
            SELECT courier_id, event_time, amount_mad,
                   CASE WHEN event_time >
                        LAG(event_time) OVER (PARTITION BY courier_id ORDER BY event_time)
                        + INTERVAL 5 MINUTES
                        THEN 1 ELSE 0 END AS saut
            FROM silver
            WHERE courier_id IS NOT NULL
        ), groupes AS (
            SELECT courier_id, event_time, amount_mad,
                   SUM(saut) OVER (PARTITION BY courier_id ORDER BY event_time
                                   ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS grp
            FROM marque
        )
        SELECT courier_id,
               MIN(event_time) AS debut,
               MAX(event_time) AS fin,
               ROUND((UNIX_TIMESTAMP(MAX(event_time)) - UNIX_TIMESTAMP(MIN(event_time))) / 60.0, 1) AS minutes,
               COUNT(*) AS commandes,
               ROUND(SUM(amount_mad), 2) AS ca_mad
        FROM groupes
        GROUP BY courier_id, grp
        HAVING COUNT(*) >= 50
        ORDER BY minutes DESC
        LIMIT 5
        """
    ).show(truncate=False)

    banner("VERIFICATION TERMINEE")
    spark.stop()


if __name__ == "__main__":
    main()
