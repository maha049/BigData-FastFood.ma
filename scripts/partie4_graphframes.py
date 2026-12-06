#!/usr/bin/env python3
"""
Partie 4 - Analyse de graphes avec GraphFrames (et rappel GraphX).

Construit un graphe biparti clients <-> restaurants à partir de la couche
Silver (commandes DELIVERED), puis :
  1. nombre de sommets / arêtes ;
  2. inDegrees (top 10 restaurants) et outDegrees (top 10 clients) ;
  3. PageRank (comparaison avec le top 5 de la Partie 2) ;
  4. composantes connexes (après setCheckpointDir) ;
  5. recherche de motifs + recommandation simple ;
  6. aggregateMessages : CA par restaurant, vérifié par un groupBy.

Le JAR GraphFrames (0.8.3-spark3.5-s_2.12) et son module Python sont déjà
présents dans l'image `fastfood-spark:3.5.1`.

Exécution :
    docker compose exec spark-master spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/workspace/scripts/partie4_graphframes.py
"""
from __future__ import annotations

import os
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (  # noqa: E402
    CHECKPOINTS,
    GOLD,
    RESTAURANTS,
    RESTAURANTS_SCHEMA,
    SILVER_ORDERS,
    banner,
    build_spark,
)

try:
    from graphframes import GraphFrame
    from graphframes.lib import AggregateMessages as AM
except ImportError as exc:  # pragma: no cover
    raise SystemExit(
        "GraphFrames introuvable. Reconstruisez l'image Spark "
        "(docker compose build) : le JAR et le module Python graphframes "
        "doivent être présents dans /opt/spark/jars."
    ) from exc


def main() -> None:
    spark = build_spark("FastFood-Partie4-GraphFrames")
    sc = spark.sparkContext

    banner("PARTIE 4 - GRAPHFRAMES")

    # ------------------------------------------------------------------
    # 0. Chargement de la couche Silver (Partie 3)
    # ------------------------------------------------------------------
    orders = spark.read.parquet(SILVER_ORDERS)
    delivered = orders.filter(F.col("status") == "DELIVERED").cache()
    n_delivered = delivered.count()
    print(f"Commandes DELIVERED lues depuis Silver : {n_delivered}")

    restos = spark.read.schema(RESTAURANTS_SCHEMA).json(RESTAURANTS).cache()

    # ------------------------------------------------------------------
    # 1. Construction des sommets et des arêtes
    # ------------------------------------------------------------------
    clients = (
        delivered.select(F.col("customer_id").alias("id")).distinct()
        .withColumn("type", F.lit("client"))
    )
    restos_v = (
        restos.select(
            F.col("restaurant_id").alias("id"),
            F.lit("restaurant").alias("type"),
            F.col("name"),
            F.col("city"),
            F.col("category"),
        )
    )
    vertices = clients.unionByName(restos_v, allowMissingColumns=True)

    edges = (
        delivered
        .groupBy(
            F.col("customer_id").alias("src"),
            F.col("restaurant_id").alias("dst"),
        )
        .agg(
            F.count("*").alias("nb_orders"),
            F.round(F.sum("amount_mad"), 2).alias("amount"),
        )
    )

    g = GraphFrame(vertices, edges)

    banner("1. SOMMETS ET ARÊTES", "-")
    n_vertices = g.vertices.count()
    n_edges = g.edges.count()
    print(f"Sommets (vertices) : {n_vertices}")
    print(f"Arêtes  (edges)    : {n_edges}")
    g.vertices.groupBy("type").count().show(truncate=False)
    print("Exemple d'arêtes :")
    g.edges.show(5, truncate=False)

    # ------------------------------------------------------------------
    # 2. Degrés entrant / sortant
    # ------------------------------------------------------------------
    banner("2a. TOP 10 RESTAURANTS PAR inDegrees (clients distincts)", "-")
    top_restos_in = (
        g.inDegrees.alias("d")
        .join(vertices.alias("v"), F.col("d.id") == F.col("v.id"))
        .filter(F.col("v.type") == "restaurant")
        .select(
            F.col("v.id").alias("restaurant_id"),
            F.col("v.name"),
            F.col("v.city"),
            F.col("v.category"),
            F.col("d.inDegree").alias("clients_distincts"),
        )
        .orderBy(F.desc("clients_distincts"), "restaurant_id")
        .limit(10)
    )
    top_restos_in.show(10, truncate=False)

    banner("2b. TOP 10 CLIENTS PAR outDegrees (restaurants distincts)", "-")
    top_clients_out = (
        g.outDegrees.alias("d")
        .join(vertices.alias("v"), F.col("d.id") == F.col("v.id"))
        .filter(F.col("v.type") == "client")
        .select(
            F.col("v.id").alias("client_id"),
            F.col("d.outDegree").alias("restaurants_distincts"),
        )
        .orderBy(F.desc("restaurants_distincts"), "client_id")
        .limit(10)
    )
    top_clients_out.show(10, truncate=False)

    # ------------------------------------------------------------------
    # 3. PageRank
    # ------------------------------------------------------------------
    banner("3. PAGERANK (resetProbability=0.15, maxIter=10)", "-")
    pr = g.pageRank(resetProbability=0.15, maxIter=10)
    pr_restos = (
        pr.vertices.alias("v")
        .filter(F.col("v.type") == "restaurant")
        .select(
            F.col("v.id").alias("restaurant_id"),
            F.col("v.name"),
            F.col("v.city"),
            F.col("v.category"),
            F.round(F.col("v.pagerank"), 6).alias("pagerank"),
        )
        .orderBy(F.desc("pagerank"))
        .limit(10)
    )
    pr_restos.show(10, truncate=False)

    # Top 5 par nombre de commandes livrées (rappel Partie 2) pour comparaison
    banner("3b. RAPPEL : TOP 5 RESTAURANTS PAR COMMANDES LIVRÉES (Partie 2)", "-")
    top5_orders = (
        delivered.groupBy("restaurant_id")
        .agg(F.count("*").alias("commandes_livrees"))
        .orderBy(F.desc("commandes_livrees"))
        .limit(5)
    )
    top5_orders.show(5, truncate=False)
    print("Comparaison : le top 'volume' (Partie 2) récompense les restaurants")
    print("très fréquentés ; PageRank récompense les restaurants connectés à")
    print("des clients eux-mêmes connectés à beaucoup d'autres restaurants.")
    print("Un restaurant avec peu de commandes mais des clients très actifs")
    print("peut donc remonter dans PageRank.")

    # ------------------------------------------------------------------
    # 4. Composantes connexes
    # ------------------------------------------------------------------
    banner("4. COMPOSANTES CONNEXES", "-")
    checkpoint_dir = f"{CHECKPOINTS}/graph"
    sc.setCheckpointDir(checkpoint_dir)
    print(f"Checkpoint dir : {checkpoint_dir}")
    cc = g.connectedComponents()
    cc_vertices = cc.select("id", "component").cache()

    n_components = cc_vertices.select("component").distinct().count()
    sizes = (
        cc_vertices.groupBy("component")
        .agg(F.count("*").alias("taille"))
        .orderBy(F.desc("taille"))
    )
    largest = sizes.first()["taille"] if n_components else 0
    print(f"Nombre de composantes connexes : {n_components}")
    print(f"Taille de la plus grande       : {largest}")
    print("Top 5 des composantes :")
    sizes.show(5, truncate=False)

    # ------------------------------------------------------------------
    # 5. Recherche de motifs + recommandation
    # ------------------------------------------------------------------
    banner("5. MOTIFS : clients ayant commandé dans 2 restaurants de même catégorie", "-")
    motifs = (
        g.find("(c)-[e1]->(r1); (c)-[e2]->(r2)")
        .filter("c.type = 'client'")
        .filter("r1.type = 'restaurant' AND r2.type = 'restaurant'")
        .filter("r1.category = r2.category AND r1.id < r2.id")
        .selectExpr(
            "c.id AS client_id",
            "r1.id AS restaurant_1",
            "r1.category AS categorie",
            "r2.id AS restaurant_2",
        )
    )
    n_motifs = motifs.count()
    print(f"Nombre de motifs trouvés : {n_motifs}")
    motifs.show(10, truncate=False)

    # Recommandation simple : catégorie préférée du client, puis un restaurant
    # de cette catégorie qu'il n'a pas encore commandé.
    visits = delivered.select("customer_id", "restaurant_id").distinct()
    visits_cat = visits.join(
        restos.select("restaurant_id", "category"), on="restaurant_id", how="left"
    )
    pref = visits_cat.groupBy("customer_id", "category").agg(
        F.countDistinct("restaurant_id").alias("nb_restos")
    )
    w = Window.partitionBy("customer_id").orderBy(
        F.desc("nb_restos"), F.asc("category")
    )
    pref_top = (
        pref.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select("customer_id", "category")
    )
    candidates = (
        pref_top.join(
            restos.select(
                F.col("restaurant_id"), F.col("name"), F.col("category")
            ),
            on="category",
            how="inner",
        )
        .join(
            visits.select(
                F.col("customer_id").alias("v_customer"),
                F.col("restaurant_id").alias("v_restaurant"),
            ),
            on=(F.col("customer_id") == F.col("v_customer"))
               & (F.col("restaurant_id") == F.col("v_restaurant")),
            how="left_anti",
        )
    )
    w2 = Window.partitionBy("customer_id").orderBy("restaurant_id")
    recommendations = (
        candidates.withColumn("rn", F.row_number().over(w2))
        .filter(F.col("rn") == 1)
        .select(
            "customer_id", "category",
            F.col("restaurant_id").alias("restaurant_recommande"),
            F.col("name").alias("nom_recommande"),
        )
        .orderBy("customer_id")
    )
    print("\nExemples de recommandations (catégorie préférée + restaurant non visité) :")
    recommendations.show(10, truncate=False)

    # ------------------------------------------------------------------
    # 6. aggregateMessages : CA par restaurant
    # ------------------------------------------------------------------
    banner("6. AGGREGATEMESSAGES : CA PAR RESTAURANT", "-")
    msg = g.aggregateMessages(
        F.sum(AM.msg).alias("ca_total"),
        sendToDst=AM.edge["amount"],
    )
    ca_by_resto = (
        msg.alias("m")
        .join(vertices.alias("v"), F.col("m.id") == F.col("v.id"))
        .filter(F.col("v.type") == "restaurant")
        .select(
            F.col("v.id").alias("restaurant_id"),
            F.col("v.name"),
            F.round(F.col("m.ca_total"), 2).alias("ca_total"),
        )
        .orderBy(F.desc("ca_total"))
    )
    ca_by_resto.show(10, truncate=False)

    # Vérification par groupBy
    check = (
        edges.groupBy("dst")
        .agg(F.round(F.sum("amount"), 2).alias("ca_verif"))
    )
    comparison = (
        ca_by_resto.alias("a")
        .join(check.alias("b"), F.col("a.restaurant_id") == F.col("b.dst"), "inner")
        .select(
            F.col("a.restaurant_id"),
            F.col("a.ca_total"),
            F.col("b.ca_verif"),
            F.round(F.abs(F.col("a.ca_total") - F.col("b.ca_verif")), 4).alias("ecart"),
        )
    )
    n_bad = comparison.filter(F.col("ecart") > 0.01).count()
    print(f"Restaurants comparés : {comparison.count()} | écarts > 0.01 : {n_bad}")
    comparison.orderBy(F.desc("ca_total")).show(5, truncate=False)

    # ------------------------------------------------------------------
    # Sauvegarde des résultats dans la couche Gold
    # ------------------------------------------------------------------
    banner("SAUVEGARDE DES RÉSULTATS DANS GOLD", "-")
    outputs = {
        "partie4_top_restos_indegree": top_restos_in,
        "partie4_top_clients_outdegree": top_clients_out,
        "partie4_pagerank_restos": pr_restos,
        "partie4_ca_par_restaurant": ca_by_resto,
        "partie4_recommandations": recommendations.limit(100),
        "partie4_composantes": sizes.limit(20),
    }
    for name, df in outputs.items():
        try:
            df.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/{name}")
            print(f"  OK  {GOLD}/{name}")
        except Exception as exc:  # noqa: BLE001
            print(f"  ERR {name} : {exc}")

    banner("PARTIE 4 TERMINÉE")
    spark.stop()


if __name__ == "__main__":
    main()
