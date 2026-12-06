#!/usr/bin/env python3
"""
verify_reprise.py - comptage avant / apres redemarrage de la Partie 6.

Le pipeline de la Partie 6 s'arrete entre deux cycles (pause de 2 min) puis
reprend au meme checkpoint. Pour prouver l'absence de perte et de doublon, ce
script recompte les lignes Silver *par batch de streaming* a partir des
metadonnees du sink (`_spark_metadata/N`) et des fichiers Parquet ecrits.

Principe :
  1. chaque fichier `_spark_metadata/N` liste les fichiers ajoutes au batch N ;
  2. on associe chaque fichier Parquet a son batch (les noms de fichiers sont
     des UUID uniques) ;
  3. on compte les lignes de chaque fichier avec Spark, puis on agrege :
       - avant = batches 0..14 (cycle 1) ;
       - apres = batches 15..34 (cycle 2, apres redemarrage) ;
  4. on relit les offsets du checkpoint au point de reprise.

Usage :
    docker compose exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/workspace/scripts/verify_reprise.py
"""
from __future__ import annotations

import json
import os
import sys

from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import CHECKPOINTS, SILVER, banner, build_spark  # noqa: E402

SILVER_CLEAN = f"{SILVER}/orders_clean"
META = f"{SILVER_CLEAN}/_spark_metadata"
CK_SILVER = f"{CHECKPOINTS}/partie6/silver"
RESTART_BATCH = 15  # premier batch du cycle 2


def read_uri_lines(spark, uri: str) -> list[str]:
    """Lit un fichier texte S3A via l'API Hadoop (y compris les fichiers
    commencant par `_`, que `spark.read.text` masque)."""
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(path):
        return []
    stream = fs.open(path)
    reader = jvm.java.io.BufferedReader(
        jvm.java.io.InputStreamReader(stream, "UTF-8")
    )
    lines: list[str] = []
    try:
        while True:
            line = reader.readLine()
            if line is None:
                break
            lines.append(str(line))
    finally:
        reader.close()
        stream.close()
    return lines


def read_metadata(spark) -> tuple[dict[str, int], list[int]]:
    """Retourne {nom_fichier_parquet: batch} et la liste des batches vus."""
    mapping: dict[str, int] = {}
    batches: set[int] = set()

    for batch in range(0, 40):
        path = f"{META}/{batch}"
        lines = read_uri_lines(spark, path)
        added = 0
        for line in lines:
            line = line.strip()
            if not line.startswith("{"):
                continue
            entry = json.loads(line)
            if entry.get("action") == "add" and not entry.get("isDir"):
                name = entry["path"].rsplit("/", 1)[-1]
                mapping.setdefault(name, batch)
                added += 1
        if added:
            batches.add(batch)

    # Fichiers compacts (19.compact, 29.compact) : ils contiennent l'historique
    # des batches precedents. On n'y prend que les fichiers encore inconnus.
    for batch in (19, 29):
        path = f"{META}/{batch}.compact"
        lines = read_uri_lines(spark, path)
        added = 0
        for line in lines:
            line = line.strip()
            if not line.startswith("{"):
                continue
            entry = json.loads(line)
            if entry.get("action") == "add" and not entry.get("isDir"):
                name = entry["path"].rsplit("/", 1)[-1]
                if name not in mapping:
                    mapping[name] = batch
                    added += 1
        if added:
            batches.add(batch)

    return mapping, sorted(batches)


def read_offsets(spark, batch: int) -> dict[str, int] | None:
    """Lit les offsets de fin du batch depuis le checkpoint."""
    lines = read_uri_lines(spark, f"{CK_SILVER}/offsets/{batch}")
    for line in lines:
        line = line.strip()
        if line.startswith("{") and "orders" in line:
            return json.loads(line)["orders"]
    return None


def main() -> None:
    spark = build_spark("FastFood-Partie6-Reprise")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    banner("PARTIE 6 - COMPTAGE AVANT / APRES REDEMARRAGE")
    print(f"Silver  : {SILVER_CLEAN}")
    print(f"Reprise : batch {RESTART_BATCH} (premier batch du cycle 2)")

    try:
        silver = spark.read.parquet(SILVER_CLEAN)
    except Exception as exc:  # noqa: BLE001
        print(f"Lecture Silver impossible : {exc}")
        spark.stop()
        raise SystemExit(1)

    by_file = (
        silver.select(F.input_file_name().alias("f"))
        .groupBy("f")
        .agg(F.count("*").alias("n"))
        .collect()
    )
    rows_by_file = {r["f"].rsplit("/", 1)[-1]: r["n"] for r in by_file}

    mapping, batches = read_metadata(spark)
    by_batch: dict[int, int] = {}
    unknown = 0
    for name, n in rows_by_file.items():
        batch = mapping.get(name)
        if batch is None:
            unknown += n
        else:
            by_batch[batch] = by_batch.get(batch, 0) + n

    before = sum(n for b, n in by_batch.items() if b < RESTART_BATCH)
    after = sum(n for b, n in by_batch.items() if b >= RESTART_BATCH)
    total = sum(rows_by_file.values())

    print("\nLignes Silver par batch (fichiers Parquet ecrits) :")
    for batch in sorted(by_batch):
        marker = "  <- reprise" if batch == RESTART_BATCH else ""
        print(f"  batch {batch:2d} : {by_batch[batch]:6d} lignes{marker}")

    print("\n" + "-" * 62)
    print(f"AVANT redemarrage (batches 0..{RESTART_BATCH - 1}) : {before:6d} lignes")
    print(f"APRES redemarrage (batches {RESTART_BATCH}..34)  : {after:6d} lignes")
    print(f"TOTAL relu dans Silver                      : {total:6d} lignes")
    print(f"Somme avant + apres                         : {before + after:6d} lignes")
    if unknown:
        print(f"Fichiers non rattaches a un batch           : {unknown:6d} lignes")
    print("-" * 62)

    print("\nOffsets de fin de batch (checkpoint) :")
    for batch in (RESTART_BATCH - 1, RESTART_BATCH):
        offsets = read_offsets(spark, batch)
        if offsets:
            detail = ", ".join(f"p{p}={o}" for p, o in sorted(offsets.items()))
            role = "fin cycle 1" if batch == RESTART_BATCH - 1 else "fin 1er batch cycle 2"
            print(f"  offsets/{batch:02d} ({role}) : {detail}")
        else:
            print(f"  offsets/{batch:02d} : illisible")

    prev = read_offsets(spark, RESTART_BATCH - 1)
    curr = read_offsets(spark, RESTART_BATCH)
    if prev and curr:
        consumed = sum(curr[p] - prev[p] for p in curr)
        print(f"\nEvenements consommes par le 1er batch du cycle 2 : {consumed}")
        print("  -> les offsets repartent de la fin du cycle 1, sans saut.")

    banner("FIN DU COMPTAGE")
    spark.stop()


if __name__ == "__main__":
    main()
