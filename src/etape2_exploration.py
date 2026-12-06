
# ============================================================
# ÉTAPE 2 : QUALITÉ DES DONNÉES ET EXPLORATION
# Fichier : src/etape2_exploration.py
# ============================================================
#
# Objectifs :
#   1. Chargement des tables Silver
#   2. Répartition des classes par pas de temps
#   3. Répartition entraînement / test
#   4. Contrôle des arêtes entre pas de temps
#   5. Contrôle des valeurs manquantes
#   6. Génération des graphiques
#
# IMPORTANT :
#   Pas de conversion Pandas (toPandas).
#   Les résultats sont exportés avec le module csv.
# ============================================================


# ------------------------------------------------------------
# 1. IMPORTS ET SESSION SPARK
# ------------------------------------------------------------

import matplotlib
matplotlib.use("Agg")

import matplotlib.pyplot as plt
import csv

from pyspark.sql import functions as F
from common import *

# Pas de temps où le comportement du réseau change
PAS_RUPTURE = 43

print("\n========================================")
print("DÉBUT DE L'ÉTAPE 2 : EXPLORATION")
print("========================================\n")

spark = get_spark("etape2_exploration")

try:

    # --------------------------------------------------------
    # 2. CHARGEMENT DES TABLES SILVER
    # --------------------------------------------------------

    print("Chargement des données Silver...")

    spark.read.parquet(
        f"{SILVER}/transactions"
    ).createOrReplaceTempView("transactions")

    spark.read.parquet(
        f"{SILVER}/edges"
    ).createOrReplaceTempView("edges")

    print("Tables transactions et edges chargées.")


    # --------------------------------------------------------
    # 3. RÉPARTITION DES CLASSES PAR PAS DE TEMPS
    # --------------------------------------------------------

    print("\nCalcul de la répartition des classes...")

    par_pas_rows = spark.sql("""
        SELECT
            time_step,
            COUNT(*) AS n,

            SUM(
                CASE WHEN label = 1 THEN 1 ELSE 0 END
            ) AS illicit,

            SUM(
                CASE WHEN label = 0 THEN 1 ELSE 0 END
            ) AS licit,

            SUM(
                CASE WHEN label IS NULL THEN 1 ELSE 0 END
            ) AS sans_etiquette,

            ROUND(
                SUM(
                    CASE WHEN label = 1 THEN 1 ELSE 0 END
                ) * 1.0
                /
                NULLIF(
                    SUM(
                        CASE WHEN label IS NOT NULL THEN 1 ELSE 0 END
                    ), 0
                ),
                4
            ) AS taux_illicite

        FROM transactions
        GROUP BY time_step
        ORDER BY time_step
    """).collect()

    par_pas = [row.asDict() for row in par_pas_rows]

    # Export CSV
    with open(
        f"{OUT}/eda_classes_par_pas.csv",
        "w",
        newline="",
        encoding="utf-8"
    ) as fichier:

        writer = csv.DictWriter(
            fichier,
            fieldnames=par_pas[0].keys()
        )

        writer.writeheader()
        writer.writerows(par_pas)

    print("\nRépartition des classes par pas de temps :")

    for row in par_pas:
        print(row)


    # --------------------------------------------------------
    # 4. RÉPARTITION ENTRAÎNEMENT / TEST
    # --------------------------------------------------------

    print("\nCalcul de la répartition Train/Test...")

    split_rows = spark.sql(f"""
        SELECT
            CASE
                WHEN time_step <= {TRAIN_MAX}
                THEN 'train'
                ELSE 'test'
            END AS split,

            label,
            COUNT(*) AS n

        FROM transactions
        GROUP BY 1, 2
        ORDER BY 1, 2
    """).collect()

    split = [row.asDict() for row in split_rows]

    # Export CSV
    with open(
        f"{OUT}/eda_split.csv",
        "w",
        newline="",
        encoding="utf-8"
    ) as fichier:

        writer = csv.DictWriter(
            fichier,
            fieldnames=split[0].keys()
        )

        writer.writeheader()
        writer.writerows(split)

    print("\nRépartition Train/Test :")

    for row in split:
        print(row)


    # --------------------------------------------------------
    # 5. CONTRÔLE DES ARÊTES ENTRE PAS DE TEMPS
    # --------------------------------------------------------

    print("\nContrôle des arêtes entre pas de temps...")

    cross = spark.sql("""
        SELECT COUNT(*) AS n

        FROM edges e

        JOIN transactions a
            ON e.src = a.txId

        JOIN transactions b
            ON e.dst = b.txId

        WHERE a.time_step <> b.time_step
    """).first()["n"]

    print(
        f"Arêtes entre pas de temps différents : {cross}"
    )


    # --------------------------------------------------------
    # 6. CONTRÔLE DES VALEURS MANQUANTES
    # --------------------------------------------------------

    print("\nContrôle des valeurs manquantes...")

    tx_df = spark.table("transactions")

    nulls = (
        tx_df.select([
            F.sum(
                F.col(c).isNull().cast("int")
            ).alias(c)

            for c in tx_df.columns
            if c != "label"
        ])
        .first()
        .asDict()
    )

    colonnes_manquantes = {
        k: v
        for k, v in nulls.items()
        if v is not None and v > 0
    }

    if colonnes_manquantes:
        print(
            "Colonnes avec valeurs manquantes :",
            colonnes_manquantes
        )
    else:
        print("Aucune valeur manquante détectée (hors label).")


    # --------------------------------------------------------
    # 7. GÉNÉRATION DES GRAPHIQUES
    # --------------------------------------------------------

    print("\nGénération des graphiques...")

    # Extraction des données pour Matplotlib
    time_steps = [
        r["time_step"] for r in par_pas
    ]

    licit = [
        r["licit"] for r in par_pas
    ]

    illicit = [
        r["illicit"] for r in par_pas
    ]

    sans_etiquette = [
        r["sans_etiquette"] for r in par_pas
    ]

    taux = [
        r["taux_illicite"] for r in par_pas
    ]

    # Création de la figure
    fig, ax = plt.subplots(
        2,
        1,
        figsize=(11, 7),
        sharex=True
    )

    # Graphique 1 : répartition des transactions
    ax[0].bar(
        time_steps,
        licit,
        label="Licite"
    )

    ax[0].bar(
        time_steps,
        illicit,
        bottom=licit,
        label="Illicite"
    )

    bottom = [
        l + i
        for l, i in zip(licit, illicit)
    ]

    ax[0].bar(
        time_steps,
        sans_etiquette,
        bottom=bottom,
        label="Sans étiquette",
        alpha=0.4
    )

    ax[0].set_ylabel("Nombre de transactions")
    ax[0].set_title("Répartition des transactions par pas de temps")
    ax[0].legend()

    # Graphique 2 : taux d'illicites
    ax[1].plot(
        time_steps,
        taux,
        marker="o"
    )

    ax[1].set_ylabel(
        "Part d'illicites parmi les transactions étiquetées"
    )

    ax[1].set_xlabel("Pas de temps")
    ax[1].set_title("Évolution du taux de transactions illicites")

    # Repères Train/Test et rupture
    for a in ax:

        a.axvline(
            TRAIN_MAX + 0.5,
            color="grey",
            linestyle="--",
            label="Séparation Train/Test"
        )

        a.axvline(
            PAS_RUPTURE,
            color="red",
            linestyle=":",
            label="Rupture (pas 43)"
        )

    plt.tight_layout()

    # Enregistrement
    plt.savefig(
        f"{OUT}/eda_classes_par_pas.png",
        dpi=130
    )

    plt.close()

    print("Graphique enregistré.")


    # --------------------------------------------------------
    # 8. FIN DE L'ÉTAPE
    # --------------------------------------------------------

    print("\n========================================")
    print("ÉTAPE 2 TERMINÉE AVEC SUCCÈS")
    print("========================================")

    print("\nFichiers générés :")
    print(f"- {OUT}/eda_classes_par_pas.csv")
    print(f"- {OUT}/eda_split.csv")
    print(f"- {OUT}/eda_classes_par_pas.png")

finally:

    # Libération des ressources Spark
    spark.stop()

    print("\nSession Spark arrêtée.")
