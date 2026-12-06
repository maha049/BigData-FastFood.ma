#!/usr/bin/env python3
"""
Partie 2 - Traitement batch avec SparkCore (RDD).

Lit l'historique `orders_history.jsonl` (couche Bronze), le parse en RDD puis :
  1. filtre les commandes DELIVERED ;
  2. calcule le CA total par ville (map + reduceByKey) ;
  3. calcule le panier moyen par ville (aggregateByKey, un seul passage) ;
  4. affiche le top 5 des restaurants par nombre de commandes livrées ;
  5. affiche le lineage (toDebugString) et distingue transformations/actions.

Exécution :
    docker compose exec spark-master spark-submit \\
        --master spark://spark-master:7077 /opt/workspace/scripts/partie2_rdd.py
"""
from __future__ import annotations

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import GOLD, ORDERS_HISTORY, banner, build_spark  # noqa: E402


# ---------------------------------------------------------------------------
# Fonctions exécutées sur les executors (doivent rester sérialisables)
# ---------------------------------------------------------------------------
def parse_line(line: str):
    """Transforme une ligne JSON en dict, ou None si la ligne est invalide."""
    try:
        event = json.loads(line)
        event["amount_mad"] = float(event.get("amount_mad", 0.0) or 0.0)
        return event
    except (json.JSONDecodeError, TypeError, ValueError):
        return None


def is_delivered(event: dict) -> bool:
    return event is not None and event.get("status") == "DELIVERED"


def city_amount(event: dict):
    return (event.get("city") or "INCONNUE", event["amount_mad"])


def city_amount_count(event: dict):
    # (somme, nombre) pour calculer le panier moyen en un seul passage
    return (event.get("city") or "INCONNUE", (event["amount_mad"], 1))


def restaurant_one(event: dict):
    return (event.get("restaurant_id"), 1)


def add(x: float, y: float) -> float:
    return x + y


def add_tuple(a, b):
    return (a[0] + b[0], a[1] + b[1])


def main() -> None:
    spark = build_spark("FastFood-Partie2-RDD")
    sc = spark.sparkContext

    banner("PARTIE 2 - SPARKCORE / RDD")
    print(f"Fichier d'entrée : {ORDERS_HISTORY}")

    t_start = time.time()

    # 1. Chargement en RDD + parsing -------------------------------------
    raw = sc.textFile(ORDERS_HISTORY)
    events = raw.map(parse_line).filter(lambda e: e is not None)
    # On matérialise une fois (cache) car plusieurs actions suivent.
    events.cache()

    total_events = events.count()
    print(f"Événements lus            : {total_events}")

    # 2. Filtre DELIVERED -------------------------------------------------
    delivered = events.filter(is_delivered)
    delivered.cache()
    n_delivered = delivered.count()
    print(f"Commandes DELIVERED       : {n_delivered}")

    # 3. CA total par ville : map + reduceByKey --------------------------
    ca_by_city = (
        delivered
        .map(city_amount)
        .reduceByKey(add)
    )
    ca_rows = ca_by_city.sortBy(lambda kv: kv[1], ascending=False).collect()

    # 4. Panier moyen par ville : aggregateByKey (un seul passage) -------
    stats_by_city = (
        delivered
        .map(city_amount_count)
        .aggregateByKey(
            (0.0, 0),                       # valeur initiale (somme, count)
            lambda acc, val: (acc[0] + val[0], acc[1] + val[1]),  # intra-partition
            add_tuple,                      # inter-partitions
        )
    )
    avg_rows = stats_by_city.mapValues(lambda s: s[0] / s[1] if s[1] else 0.0).collect()
    avg_by_city = {city: avg for city, avg in avg_rows}

    # 5. Top 5 des restaurants par commandes livrées ---------------------
    top5 = (
        delivered
        .map(restaurant_one)
        .reduceByKey(add)
        .takeOrdered(5, key=lambda kv: -kv[1])
    )

    # ------------------------------------------------------------------
    # Affichage des résultats
    # ------------------------------------------------------------------
    banner("CHIFFRE D'AFFAIRES ET PANIER MOYEN PAR VILLE", "-")
    print(f"{'Ville':<14}{'CA (MAD)':>16}{'Panier moyen (MAD)':>22}")
    print("-" * 52)
    for city, ca in ca_rows:
        print(f"{city:<14}{ca:>16.2f}{avg_by_city.get(city, 0.0):>22.2f}")

    banner("TOP 5 DES RESTAURANTS (commandes livrées)", "-")
    for i, (restaurant_id, count) in enumerate(top5, start=1):
        print(f"  {i}. {restaurant_id:<10} {count:>8} commandes livrées")

    # ------------------------------------------------------------------
    # 6. Lineage et pédagogie transformations / actions
    # ------------------------------------------------------------------
    banner("LINEAGE (toDebugString)", "-")
    debug = delivered.toDebugString()
    print(debug.decode("utf-8") if isinstance(debug, bytes) else debug)

    banner("TRANSFORMATIONS (lazy) VS ACTIONS", "-")
    print("Transformations (paresseuses, construisent le DAG) :")
    print("  - textFile, map(parse_line), filter(is_delivered),")
    print("    map(city_amount), reduceByKey, aggregateByKey, sortBy")
    print("Actions (déclenchent l'exécution) :")
    print("  - count(), collect(), takeOrdered()")
    print("\nLe shuffle est provoqué par reduceByKey / aggregateByKey :")
    print("  les paires (clé=ville) doivent être regroupées sur les mêmes")
    print("  partitions -> échange réseau, puis agrégation locale + globale")
    print("  (combineByKey : map-side combine puis reduce-side).")

    # ------------------------------------------------------------------
    # Temps d'exécution (pour comparaison avec la Partie 3)
    # ------------------------------------------------------------------
    elapsed = time.time() - t_start
    print(f"\nTemps total Partie 2 (RDD) : {elapsed:.2f} s")

    # ------------------------------------------------------------------
    # Sauvegarde d'un petit rapport texte dans la couche Gold
    # ------------------------------------------------------------------
    lines = ["PARTIE 2 - RESULTATS RDD", ""]
    lines.append("Ville;CA_MAD;Panier_moyen_MAD")
    for city, ca in ca_rows:
        lines.append(f"{city};{ca:.2f};{avg_by_city.get(city, 0.0):.2f}")
    lines.append("")
    lines.append("Top5_restaurants;commandes_livrees")
    for rid, count in top5:
        lines.append(f"{rid};{count}")
    lines.append("")
    lines.append(f"Temps_total_s;{elapsed:.2f}")
    try:
        sc.parallelize(lines, 1).saveAsTextFile(f"{GOLD}/partie2_rapport")
        print(f"Rapport écrit dans {GOLD}/partie2_rapport")
    except Exception as exc:  # noqa: BLE001
        print(f"[avertissement] écriture Gold impossible : {exc}")

    banner("PARTIE 2 TERMINÉE")
    spark.stop()


if __name__ == "__main__":
    main()
