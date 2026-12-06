
# ============================================================
# ÉTAPE 3 : CONSTRUCTION DU GRAPHE ET FEATURES STRUCTURELLES
# Fichier : src/etape3_graphe.py
# Projet : AML-Chain
# ============================================================

from graphframes import GraphFrame
from pyspark.sql import functions as F
from common import *

import os

print("\n========================================")
print("DÉBUT DE L'ÉTAPE 3 : ANALYSE DU GRAPHE")
print("========================================\n")

# ------------------------------------------------------------
# 1. INITIALISATION DE SPARK
# ------------------------------------------------------------

spark = get_spark("etape3_graphe")

try:

    # Répertoire nécessaire pour Connected Components
    os.makedirs(CKPT, exist_ok=True)
    spark.sparkContext.setCheckpointDir(CKPT)

    # --------------------------------------------------------
    # 2. CHARGEMENT DES DONNÉES SILVER
    # --------------------------------------------------------

    print("Chargement des transactions et des arêtes...")

    tx = (
        spark.read.parquet(f"{SILVER}/transactions")
        .select(F.col("txId").cast("string").alias("txId"))
        .filter(F.col("txId").isNotNull())
        .dropDuplicates(["txId"])
    )

    edges = (
        spark.read.parquet(f"{SILVER}/edges")
        .select(
            F.col("src").cast("string").alias("src"),
            F.col("dst").cast("string").alias("dst")
        )
        .filter(
            F.col("src").isNotNull() &
            F.col("dst").isNotNull()
        )
        .filter(F.col("src") != F.col("dst"))
        .dropDuplicates(["src", "dst"])
    )

    print("Transactions :", tx.count())
    print("Arêtes :", edges.count())

    # --------------------------------------------------------
    # 3. CONSTRUCTION DU GRAPHE
    # --------------------------------------------------------

    print("\nConstruction du graphe GraphFrames...")

    vertices = tx.select(
        F.col("txId").alias("id")
    )

    graph = GraphFrame(vertices, edges)

    print("Graphe construit avec succès.")

    # --------------------------------------------------------
    # 4. DEGRÉS ENTRANTS ET SORTANTS
    # --------------------------------------------------------

    print("\nCalcul des degrés...")

    indeg = (
        graph.inDegrees
        .select(
            F.col("id").alias("txId"),
            F.col("inDegree").alias("in_degree")
        )
    )

    outdeg = (
        graph.outDegrees
        .select(
            F.col("id").alias("txId"),
            F.col("outDegree").alias("out_degree")
        )
    )

    # --------------------------------------------------------
    # 5. PAGERANK
    # --------------------------------------------------------

    print("\nCalcul du PageRank...")

    pr = (
        graph.pageRank(
            resetProbability=0.15,
            maxIter=10
        )
        .vertices
        .select(
            F.col("id").alias("txId"),
            F.col("pagerank")
        )
    )

    # --------------------------------------------------------
    # 6. COMPOSANTES CONNEXES
    # --------------------------------------------------------

    print("\nCalcul des composantes connexes...")

    cc = graph.connectedComponents()

    # Taille de chaque composante
    sizes = (
        cc.groupBy("component")
        .agg(
            F.count("*").alias("component_size")
        )
    )

    cc_features = (
        cc.join(sizes, on="component", how="left")
        .select(
            F.col("id").alias("txId"),
            F.col("component_size")
        )
    )

    # --------------------------------------------------------
    # 7. NOMBRE DE TRIANGLES
    # --------------------------------------------------------

    print("\nCalcul du nombre de triangles...")

    tri = (
        graph.triangleCount()
        .select(
            F.col("id").alias("txId"),
            F.col("count").alias("triangles")
        )
    )

    # --------------------------------------------------------
    # 8. FUSION DES CARACTÉRISTIQUES STRUCTURELLES
    # --------------------------------------------------------

    print("\nFusion des caractéristiques du graphe...")

    out = (
        tx

        .join(indeg, on="txId", how="left")
        .join(outdeg, on="txId", how="left")
        .join(pr, on="txId", how="left")
        .join(cc_features, on="txId", how="left")
        .join(tri, on="txId", how="left")

        # Valeurs par défaut pour les sommets isolés
        .fillna({
            "in_degree": 0,
            "out_degree": 0,
            "pagerank": 0.0,
            "component_size": 1,
            "triangles": 0
        })

        # Degré total
        .withColumn(
            "degree",
            F.col("in_degree") + F.col("out_degree")
        )

        # Sommet sans arête entrante
        .withColumn(
            "is_source",
            (F.col("in_degree") == 0).cast("int")
        )

        # Sommet sans arête sortante
        .withColumn(
            "is_sink",
            (F.col("out_degree") == 0).cast("int")
        )

        .select(
            "txId",
            "in_degree",
            "out_degree",
            "degree",
            "pagerank",
            "component_size",
            "triangles",
            "is_source",
            "is_sink"
        )
    )

    # --------------------------------------------------------
    # 9. VÉRIFICATION DES RÉSULTATS
    # --------------------------------------------------------

    print("\nVérification des caractéristiques...")

    out_count = out.count()

    print("Nombre de transactions analysées :", out_count)

    if out_count != tx.count():
        raise ValueError(
            "Erreur : le nombre de transactions a changé après les jointures."
        )

    print("\nStatistiques descriptives :")

    out.describe(
        "in_degree",
        "out_degree",
        "degree",
        "pagerank",
        "component_size",
        "triangles"
    ).show()

    # --------------------------------------------------------
    # 10. SAUVEGARDE DES RÉSULTATS
    # --------------------------------------------------------

    print("\nSauvegarde des caractéristiques du graphe...")

    output_path = f"{SILVER}/graph_structure"

    out.write.mode("overwrite").parquet(output_path)

    print("Résultats enregistrés dans :", output_path)

    # --------------------------------------------------------
    # 11. FIN DE L'ÉTAPE
    # --------------------------------------------------------

    print("\n========================================")
    print("ÉTAPE 3 TERMINÉE AVEC SUCCÈS")
    print("========================================")

except Exception as e:

    print("\nERREUR DURANT L'ÉTAPE 3 :")
    print(str(e))

    raise

finally:

    spark.stop()
    print("\nSession Spark arrêtée.")
