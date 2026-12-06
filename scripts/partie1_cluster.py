#!/usr/bin/env python3
"""
Partie 1 - Mise en place du cluster et positionnement.

Vérifie que la SparkSession est bien connectée au cluster standalone
(spark://spark-master:7077), affiche les informations demandées par le sujet :
version de Spark, master, appName, defaultParallelism, puis exécute un petit
job distribué pour prouver que les 2 workers sont utilisés.

Exécution :
    docker compose exec spark-master spark-submit \\
        --master spark://spark-master:7077 /opt/workspace/scripts/partie1_cluster.py
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import banner, build_spark  # noqa: E402


def main() -> None:
    spark = build_spark("FastFood-Partie1-Cluster")
    sc = spark.sparkContext

    banner("PARTIE 1 - CLUSTER SPARK FASTFOOD.MA")

    # Petit job "de chauffe" : force l'allocation des executors sur les deux
    # workers avant de lire defaultParallelism (sinon Spark peut n'avoir
    # enregistré qu'un seul executor au moment de l'affichage).
    sc.parallelize(range(8), 8).count()

    print(f"Version de Spark        : {spark.version}")
    print(f"Master                  : {sc.master}")
    print(f"AppName                 : {sc.appName}")
    print(f"Application ID          : {sc.applicationId}")
    print(f"defaultParallelism      : {sc.defaultParallelism}")
    print(f"defaultMinPartitions    : {sc.defaultMinPartitions}")
    print(f"Spark UI (application)  : http://localhost:4040")
    print(f"Spark Master UI         : http://localhost:18081 (port interne 8080)")
    print(f"Spark History Server    : http://localhost:18080")

    # ------------------------------------------------------------------
    # Petit job distribué : somme des carrés de 1 à N
    # ------------------------------------------------------------------
    banner("JOB DISTRIBUÉ DE VALIDATION", "-")
    n = 2_000_000
    rdd = sc.parallelize(range(1, n + 1), 8)
    print(f"Partitions du RDD       : {rdd.getNumPartitions()}")
    total = rdd.map(lambda x: x * x).reduce(lambda a, b: a + b)
    print(f"Nombre d'éléments       : {n}")
    print(f"Somme des carrés        : {total}")

    # Détail des workers enregistrés auprès du master (API REST de l'UI).
    banner("EXECUTORS / WORKERS", "-")
    try:
        import json
        import urllib.request

        with urllib.request.urlopen("http://spark-master:8080/json/", timeout=10) as resp:
            cluster = json.load(resp)
        for w in cluster.get("workers", []):
            print(f"  worker {w['id']}: host={w['host']} state={w['state']} "
                  f"cores={w['cores']} (libres={w['coresfree']}) "
                  f"memory={w['memory']} Mo")
        print(f"  total : {cluster.get('aliveworkers')} workers, "
              f"{cluster.get('cores')} cœurs, {cluster.get('memory')} Mo")
    except Exception as exc:  # l'UI peut être momentanément indisponible
        print(f"Informations workers indisponibles ({exc.__class__.__name__}: {exc})")

    banner("PARTIE 1 TERMINÉE")
    spark.stop()


if __name__ == "__main__":
    main()
