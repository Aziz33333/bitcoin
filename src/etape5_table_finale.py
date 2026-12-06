
import os
import csv

from pyspark.sql import functions as F
from common import *

spark = get_spark("etape5_table_finale")

try:
    print("\n========================================")
    print("DÉBUT DE L'ÉTAPE 5 : TABLE FINALE")
    print("========================================")

    os.makedirs(OUT, exist_ok=True)

    # ------------------------------------------------
    # 1. Chargement des données
    # ------------------------------------------------

    print("\n1. Chargement des données...")

    tx = spark.read.parquet(
        f"{SILVER}/transactions"
    )

    gs = spark.read.parquet(
        f"{SILVER}/graph_structure"
    )

    gn = spark.read.parquet(
        f"{SILVER}/graph_neighborhood"
    )

    gl = spark.read.parquet(
        f"{SILVER}/graph_labels"
    )

    # ------------------------------------------------
    # 2. Vérification des colonnes
    # ------------------------------------------------

    print("\n2. Vérification des variables...")

    all_cols = (
        LOCAL_COLS
        + AGG_COLS
        + GRAPH_COLS
        + LABEL_COLS
    )

    if len(all_cols) != len(set(all_cols)):
        raise ValueError(
            "Une même variable apparaît dans plusieurs groupes."
        )

    available_cols = set(
        tx.columns + gs.columns + gn.columns + gl.columns
    )

    missing_cols = [
        c for c in all_cols
        if c not in available_cols
    ]

    if missing_cols:
        raise ValueError(
            f"Colonnes absentes des données : {missing_cols}"
        )

    # ------------------------------------------------
    # 3. Construction de la table finale
    # ------------------------------------------------

    print("\n3. Jointure des variables...")

    final = (
        tx
        .join(gs, "txId", "left")
        .join(gn, "txId", "left")
        .join(gl, "txId", "left")
        .withColumn(
            "split",
            F.when(
                F.col("time_step") <= TRAIN_MAX,
                "train"
            ).otherwise("test")
        )
    )

    # ------------------------------------------------
    # 4. Vérification des valeurs manquantes
    # ------------------------------------------------

    print("\n4. Contrôle des valeurs manquantes...")

    nulls = (
        final.select([
            F.sum(
                F.col(c).isNull().cast("int")
            ).alias(c)
            for c in all_cols
        ])
        .first()
        .asDict()
    )

    bad = {
        k: v
        for k, v in nulls.items()
        if v is not None and v > 0
    }

    if bad:
        raise ValueError(
            f"Valeurs manquantes détectées : {bad}"
        )

    print("Aucune valeur manquante dans les variables.")

    # ------------------------------------------------
    # 5. Contrôle du nombre de transactions
    # ------------------------------------------------

    print("\n5. Vérification du nombre de transactions...")

    total = final.count()

    distinct_ids = (
        final.select("txId")
        .distinct()
        .count()
    )

    print("Nombre total :", total)
    print("Identifiants distincts :", distinct_ids)

    if total != 203769 or distinct_ids != 203769:
        raise ValueError(
            "Le nombre de transactions est incorrect."
        )

    # ------------------------------------------------
    # 6. Vérification de la séparation train/test
    # ------------------------------------------------

    print("\n6. Répartition train/test et labels...")

    final.groupBy(
        "split",
        "label"
    ).count().orderBy(
        "split",
        "label"
    ).show(truncate=False)

    # ------------------------------------------------
    # 7. Sauvegarde de la table finale
    # ------------------------------------------------

    print("\n7. Sauvegarde de la table finale...")

    final.write.mode("overwrite").parquet(
        f"{GOLD}/features"
    )

    print("Table finale sauvegardée :", f"{GOLD}/features")

    # ------------------------------------------------
    # 8. Création du dictionnaire des variables
    # ------------------------------------------------

    print("\n8. Création du dictionnaire...")

    dico = (
        [(c, "locale") for c in LOCAL_COLS]
        + [(c, "agregee_elliptic") for c in AGG_COLS]
        + [(c, "graphe_sans_etiquette") for c in GRAPH_COLS]
        + [(c, "graphe_avec_etiquettes_train") for c in LABEL_COLS]
    )

    csv_path = os.path.join(
        OUT,
        "dictionnaire_variables.csv"
    )

    with open(
        csv_path,
        "w",
        newline="",
        encoding="utf-8"
    ) as f:

        writer = csv.writer(f)

        writer.writerow([
            "variable",
            "groupe"
        ])

        writer.writerows(dico)

    print("Dictionnaire sauvegardé :", csv_path)

    # ------------------------------------------------
    # 9. Résumé final
    # ------------------------------------------------

    print("\n========================================")
    print("ÉTAPE 5 TERMINÉE AVEC SUCCÈS")
    print("========================================")

    print("Total transactions :", total)
    print("Total variables :", len(all_cols))
    print("Dataset :", f"{GOLD}/features")

finally:
    spark.stop()
