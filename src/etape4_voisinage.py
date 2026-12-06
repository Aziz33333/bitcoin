
import os
import csv

from pyspark.sql import functions as F
from common import *

# ============================================================
# ÉTAPE 4 : CONSTRUCTION DES VARIABLES DE VOISINAGE
# ============================================================

spark = get_spark("etape4_voisinage")

try:
    os.makedirs(OUT, exist_ok=True)

    # --------------------------------------------------------
    # 1. Chargement des données
    # --------------------------------------------------------

    tx = (
        spark.read.parquet(f"{SILVER}/transactions")
        .select("txId", "time_step", "label")
        .withColumn("txId", F.col("txId").cast("string"))
    )

    edges = (
        spark.read.parquet(f"{SILVER}/edges")
        .select(
            F.col("src").cast("string").alias("src"),
            F.col("dst").cast("string").alias("dst")
        )
        .filter(F.col("src").isNotNull() & F.col("dst").isNotNull())
        .filter(F.col("src") != F.col("dst"))
        .distinct()
    )

    gs = (
        spark.read.parquet(f"{SILVER}/graph_structure")
        .select("txId", "in_degree", "out_degree", "pagerank")
        .withColumn("txId", F.col("txId").cast("string"))
    )

    ids = tx.select("txId").distinct()

    # --------------------------------------------------------
    # A. VOISINAGE À 1 ET 2 SAUTS
    # --------------------------------------------------------
    # Aucune étiquette n'est utilisée dans cette partie.

    print("\nA. Calcul du voisinage à 1-2 sauts...")

    e1 = edges.alias("e1")
    e2 = edges.alias("e2")

    # Chemins de longueur 2 : src -> dst -> destination suivante
    two_hop = (
        e1.join(e2, F.col("e1.dst") == F.col("e2.src"))
        .select(
            F.col("e1.src").alias("a"),
            F.col("e2.dst").alias("b")
        )
    )

    # Union des chemins directs et des chemins à deux sauts
    pairs = (
        edges.select(
            F.col("src").alias("a"),
            F.col("dst").alias("b")
        )
        .unionByName(two_hop)
        .distinct()
    )

    # Nombre de descendants à 1 ou 2 sauts
    desc2 = (
        pairs.groupBy("a")
        .agg(F.count("*").alias("n_desc_2"))
        .withColumnRenamed("a", "txId")
    )

    # Nombre d'ancêtres à 1 ou 2 sauts
    anc2 = (
        pairs.groupBy("b")
        .agg(F.count("*").alias("n_anc_2"))
        .withColumnRenamed("b", "txId")
    )

    # --------------------------------------------------------
    # B. STATISTIQUES DES VOISINS
    # --------------------------------------------------------
    # Toujours sans utiliser les étiquettes.

    print("\nB. Calcul des statistiques des voisins...")

    # Statistiques des prédécesseurs
    pred_stats = (
        edges.alias("e")
        .join(
            gs.alias("g"),
            F.col("e.src") == F.col("g.txId")
        )
        .groupBy(F.col("e.dst").alias("txId"))
        .agg(
            F.avg("g.pagerank").alias("pred_mean_pr"),
            F.max("g.out_degree").alias("pred_max_out_deg")
        )
    )

    # Statistiques des successeurs
    succ_stats = (
        edges.alias("e")
        .join(
            gs.alias("g"),
            F.col("e.dst") == F.col("g.txId")
        )
        .groupBy(F.col("e.src").alias("txId"))
        .agg(
            F.avg("g.pagerank").alias("succ_mean_pr"),
            F.max("g.in_degree").alias("succ_max_in_deg")
        )
    )

    nb = (
        ids
        .join(desc2, "txId", "left")
        .join(anc2, "txId", "left")
        .join(pred_stats, "txId", "left")
        .join(succ_stats, "txId", "left")
        .fillna(0)
    )

    nb.write.mode("overwrite").parquet(
        f"{SILVER}/graph_neighborhood"
    )

    print("Variables de voisinage sauvegardées.")

    # --------------------------------------------------------
    # C. VARIABLES BASÉES SUR LES ÉTIQUETTES D'ENTRAÎNEMENT
    # --------------------------------------------------------
    # On utilise uniquement les labels du train :
    # time_step <= TRAIN_MAX

    print("\nC. Calcul des variables basées sur les labels train...")

    train_lab = (
        tx.filter(
            (F.col("time_step") <= TRAIN_MAX)
            & F.col("label").isNotNull()
        )
        .select(
            F.col("txId").alias("n"),
            "label"
        )
    )

    # Comptage des voisins licites et illicites
    def label_counts(key, other, prefix):

        e = edges.alias("e")
        l = train_lab.alias("l")

        j = e.join(
            l,
            F.col(f"e.{other}") == F.col("l.n"),
            "inner"
        )

        return (
            j.groupBy(F.col(f"e.{key}").alias("txId"))
            .agg(
                F.sum(
                    F.when(F.col("l.label") == 1, 1).otherwise(0)
                ).alias(f"{prefix}_illicit"),

                F.sum(
                    F.when(F.col("l.label") == 0, 1).otherwise(0)
                ).alias(f"{prefix}_licit")
            )
        )

    # --------------------------------------------------------
    # D. DISTANCE AUX TRANSACTIONS ILLICITES
    # --------------------------------------------------------

    def hop_distance(seeds, max_hops, forward, name):
        """
        Calcule la distance minimale depuis les transactions illicites
        connues du train.

        forward=True  : parcours src -> dst
        forward=False : parcours dst -> src

        Les transactions de départ ne sont pas comptées comme
        étant à distance d'elles-mêmes.
        """

        if forward:
            e = edges.select(
                F.col("src").alias("a"),
                F.col("dst").alias("b")
            )
        else:
            e = edges.select(
                F.col("dst").alias("a"),
                F.col("src").alias("b")
            )

        # Distance 0 pour les graines : elles servent uniquement
        # à empêcher leur réapparition dans les cycles.
        visited = (
            seeds.select("txId")
            .distinct()
            .withColumn("dist", F.lit(0))
        )

        frontier = seeds.select("txId").distinct()

        for h in range(1, max_hops + 1):

            nxt = (
                frontier.alias("f")
                .join(
                    e.alias("e"),
                    F.col("f.txId") == F.col("e.a")
                )
                .select(F.col("e.b").alias("txId"))
                .distinct()
                .join(visited.select("txId"), "txId", "left_anti")
                .withColumn("dist", F.lit(h))
            )

            # Arrêt si aucun nouveau nœud n'est trouvé
            if not nxt.take(1):
                break

            visited = visited.unionByName(nxt).localCheckpoint(
                eager=True
            )

            frontier = nxt.select("txId")

        # On exclut les graines (distance 0)
        return (
            visited
            .filter(F.col("dist") > 0)
            .select(
                "txId",
                F.col("dist").alias(name)
            )
        )

    # Graines : transactions illicites du train uniquement
    seeds = (
        tx.filter(
            (F.col("time_step") <= TRAIN_MAX)
            & (F.col("label") == 1)
        )
        .select("txId")
        .distinct()
    )

    # Un illicite en amont : parcours dans le sens des flux
    dist_anc = hop_distance(
        seeds,
        5,
        True,
        "dist_illicit_anc"
    )

    # Un illicite en aval : parcours dans le sens inverse
    dist_desc = hop_distance(
        seeds,
        5,
        False,
        "dist_illicit_desc"
    )

    # --------------------------------------------------------
    # E. CONSTRUCTION DES VARIABLES FINALES
    # --------------------------------------------------------

    pred_counts = label_counts("dst", "src", "pred")
    succ_counts = label_counts("src", "dst", "succ")

    lab = (
        ids
        .join(pred_counts, "txId", "left")
        .join(succ_counts, "txId", "left")
        .join(dist_anc, "txId", "left")
        .join(dist_desc, "txId", "left")
        .fillna(
            0,
            subset=[
                "pred_illicit",
                "pred_licit",
                "succ_illicit",
                "succ_licit"
            ]
        )
        .fillna(
            -1,
            subset=[
                "dist_illicit_anc",
                "dist_illicit_desc"
            ]
        )
    )

    lab.write.mode("overwrite").parquet(
        f"{SILVER}/graph_labels"
    )

    print("Variables basées sur les labels sauvegardées.")

    # --------------------------------------------------------
    # F. RAPPORT DE COUVERTURE
    # --------------------------------------------------------

    print("\nF. Calcul du rapport de couverture...")

    cov = (
        tx.join(lab, "txId")
        .withColumn(
            "split",
            F.when(
                F.col("time_step") <= TRAIN_MAX,
                "train"
            ).otherwise("test")
        )
        .groupBy("split")
        .agg(
            F.avg(
                (F.col("dist_illicit_anc") >= 0).cast("int")
            ).alias("couverture_dist_anc"),

            F.avg(
                (F.col("dist_illicit_desc") >= 0).cast("int")
            ).alias("couverture_dist_desc"),

            F.avg(
                (F.col("pred_illicit") > 0).cast("int")
            ).alias("part_avec_pred_illicite")
        )
    )

    cov.show(truncate=False)

    # Export CSV sans Pandas
    rows = cov.collect()

    csv_path = os.path.join(
        OUT,
        "couverture_variables_etiquettes.csv"
    )

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "split",
                "couverture_dist_anc",
                "couverture_dist_desc",
                "part_avec_pred_illicite"
            ]
        )

        writer.writeheader()

        for row in rows:
            writer.writerow(row.asDict())

    print("\nRapport CSV sauvegardé :", csv_path)

    print("\n========================================")
    print("ÉTAPE 4 TERMINÉE AVEC SUCCÈS")
    print("========================================")

finally:
    spark.stop()
