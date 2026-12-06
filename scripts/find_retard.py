#!/usr/bin/env python3
"""Cherche dans Bronze un evenement reel a ~15 min du maximum observe.

Sert de preuve pour la Partie 5 : un evenement date de 15 minutes avant le
maximum d'event_time est au-dela du watermark de 10 min, donc ignore par
l'agregation stateful mais conserve dans Bronze.
"""
from __future__ import annotations

import os
import sys

from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import BRONZE, ORDERS_RAW_SCHEMA, banner, build_spark  # noqa: E402

RAW = f"{BRONZE}/orders_raw"


def main() -> None:
    spark = build_spark("FastFood-Retard-15min")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    raw = spark.read.text(RAW)
    parsed = (
        raw.select(F.from_json("value", ORDERS_RAW_SCHEMA).alias("o"))
        .select("o.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
    )
    max_ts = parsed.agg(F.max("event_time")).first()[0]
    with_delay = parsed.withColumn(
        "retard_min",
        F.round((F.unix_timestamp(F.lit(max_ts)) - F.unix_timestamp("event_time")) / 60.0, 1),
    )

    banner("PARTIE 5 - EXEMPLE REEL D'UN EVENEMENT A ~15 MIN DE RETARD")
    print(f"Maximum d'event_time observe : {max_ts}")
    print("Watermark = max - 10 min ; un evenement a 15 min est donc exclu.\n")

    sample = (
        with_delay.filter(F.col("retard_min").between(14.9, 15.1))
        .orderBy("event_time")
        .select("order_id", "city", "status", "event_time", "retard_min")
        .limit(5)
    )
    sample.show(5, truncate=False)

    n = with_delay.filter(F.col("retard_min").between(14.9, 15.1)).count()
    print(f"Evenements a 15,0 min (+/- 0,1) du maximum : {n}")

    print("\nControle de l'evenement le plus en retard du rapport :")
    (
        with_delay.filter(F.col("order_id") == "ORD-0000193")
        .select("order_id", "city", "status", "event_time", "retard_min")
        .show(truncate=False)
    )

    spark.stop()


if __name__ == "__main__":
    main()
