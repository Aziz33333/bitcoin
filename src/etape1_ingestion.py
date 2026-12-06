# ============================================================
# PROJET : AML-Chain
# FICHIER : src/etape1_ingestion.py
# OBJECTIF : Ingestion et préparation initiale des données
#            du dataset Elliptic Bitcoin.
#
# ARCHITECTURE :
#   - Bronze : stockage des données brutes.
#   - Silver : nettoyage et préparation des données.
#   - Contrôles : vérification de la qualité des données.
# ============================================================


# ============================================================
# 1. IMPORTATION DES BIBLIOTHÈQUES
# ============================================================

# Fonctions natives de PySpark pour manipuler les DataFrames.
from pyspark.sql import functions as F

# Types de données Spark pour définir le schéma des fichiers.
from pyspark.sql import types as T

# Importation des configurations et fonctions communes du projet.
# Ce fichier contient notamment :
# - get_spark() : création de la session Spark.
# - RAW : chemin des données sources.
# - BRONZE : chemin de stockage Bronze.
# - SILVER : chemin de stockage Silver.
# - LOCAL_COLS et AGG_COLS : noms des colonnes du dataset.
from common import *


# ============================================================
# 2. INITIALISATION DE SPARK
# ============================================================

# Création d'une session Spark dédiée à l'étape d'ingestion.
spark = get_spark("etape1_ingestion")


# ============================================================
# 3. DÉFINITION DU SCHÉMA DES FEATURES
# ============================================================

# Définition explicite du schéma du fichier :
# elliptic_txs_features.csv
#
# txId     : identifiant unique de la transaction.
# time_step: période temporelle de la transaction.
# LOCAL_COLS : variables locales de la transaction.
# AGG_COLS   : variables agrégées liées aux transactions.
#
# Les variables numériques sont définies en DoubleType.
schema = T.StructType(
    [
        T.StructField("txId", T.LongType()),
        T.StructField("time_step", T.IntegerType())
    ]
    +
    [
        T.StructField(c, T.DoubleType())
        for c in LOCAL_COLS + AGG_COLS
    ]
)


# ============================================================
# 4. COUCHE BRONZE : INGESTION DES DONNÉES BRUTES
# ============================================================

# ------------------------------------------------------------
# 4.1 Ingestion des caractéristiques des transactions
# ------------------------------------------------------------

# Lecture du fichier CSV contenant les caractéristiques.
# header=False : le fichier ne contient pas de noms de colonnes.
# schema=schema : application du schéma défini précédemment.
#
# Sauvegarde au format Parquet dans la couche Bronze.
spark.read.csv(
    f"{RAW}/elliptic_txs_features.csv",
    header=False,
    schema=schema
).write.mode("overwrite").parquet(
    f"{BRONZE}/features"
)


# ------------------------------------------------------------
# 4.2 Ingestion des classes des transactions
# ------------------------------------------------------------

# Lecture du fichier contenant les étiquettes des transactions.
# header=True : le fichier contient une ligne d'en-tête.
#
# Sauvegarde des données brutes dans Bronze.
spark.read.csv(
    f"{RAW}/elliptic_txs_classes.csv",
    header=True
).write.mode("overwrite").parquet(
    f"{BRONZE}/classes"
)


# ------------------------------------------------------------
# 4.3 Ingestion des relations entre transactions
# ------------------------------------------------------------

# Lecture du fichier représentant les relations entre transactions.
# Chaque ligne représente une arête du graphe.
#
# txId1 : transaction source.
# txId2 : transaction destination.
#
# Sauvegarde dans la couche Bronze.
spark.read.csv(
    f"{RAW}/elliptic_txs_edgelist.csv",
    header=True
).write.mode("overwrite").parquet(
    f"{BRONZE}/edgelist"
)


# ============================================================
# 5. COUCHE SILVER : NETTOYAGE ET TRANSFORMATION
# ============================================================

# ------------------------------------------------------------
# 5.1 Chargement des données Bronze
# ------------------------------------------------------------

# Lecture des caractéristiques et création d'une vue SQL temporaire.
spark.read.parquet(
    f"{BRONZE}/features"
).createOrReplaceTempView("features_raw")


# Lecture des classes et conversion de txId en type Long.
# class_raw conserve la classe originale du dataset.
spark.read.parquet(
    f"{BRONZE}/classes"
).select(
    F.col("txId").cast("long").alias("txId"),
    F.col("class").alias("class_raw")
).createOrReplaceTempView("classes_raw")


# Lecture des relations entre transactions.
# Renommage des colonnes :
# txId1 devient src (source).
# txId2 devient dst (destination).
spark.read.parquet(
    f"{BRONZE}/edgelist"
).select(
    F.col("txId1").cast("long").alias("src"),
    F.col("txId2").cast("long").alias("dst")
).createOrReplaceTempView("edges_raw")


# ------------------------------------------------------------
# 5.2 Jointure des caractéristiques et des classes
# ------------------------------------------------------------

# Association des caractéristiques de chaque transaction
# avec sa classe correspondante.
#
# LEFT JOIN permet de conserver toutes les transactions,
# même celles qui ne possèdent pas d'étiquette.
#
# Encodage des classes :
# Classe 1 : transaction illicite (Illicit) -> label = 1
# Classe 2 : transaction licite (Licit)    -> label = 0
# Autres valeurs : NULL (classe inconnue).
tx = spark.sql("""
    SELECT
        f.*,

        CASE c.class_raw
            WHEN '1' THEN 1
            WHEN '2' THEN 0
            ELSE NULL
        END AS label

    FROM features_raw f

    LEFT JOIN classes_raw c
        ON f.txId = c.txId
""")


# ------------------------------------------------------------
# 5.3 Nettoyage des relations du graphe
# ------------------------------------------------------------

# Suppression des relations dupliquées.
# DISTINCT garantit qu'une même relation src -> dst
# n'apparaît qu'une seule fois.
edges = spark.sql("""
    SELECT DISTINCT
        src,
        dst
    FROM edges_raw
""")


# ------------------------------------------------------------
# 5.4 Création des vues SQL finales
# ------------------------------------------------------------

# Vue SQL contenant les transactions préparées.
tx.createOrReplaceTempView("transactions")

# Vue SQL contenant les relations nettoyées.
edges.createOrReplaceTempView("edges")


# ============================================================
# 6. CONTRÔLE DE LA QUALITÉ DES DONNÉES
# ============================================================

# ------------------------------------------------------------
# 6.1 Calcul des volumes de données
# ------------------------------------------------------------

# Nombre total de transactions.
n_tx = tx.count()

# Nombre total de relations distinctes.
n_edges = edges.count()

# Nombre initial de relations avant suppression des doublons.
n_raw_edges = spark.sql("""
    SELECT COUNT(*) AS n
    FROM edges_raw
""").first()["n"]


# ------------------------------------------------------------
# 6.2 Vérification des transactions
# ------------------------------------------------------------

# Vérification du nombre de transactions distinctes.
# Permet de détecter d'éventuels identifiants dupliqués.
n_tx_distinct = tx.select(
    "txId"
).distinct().count()


# ------------------------------------------------------------
# 6.3 Vérification des relations du graphe
# ------------------------------------------------------------

# Détection des boucles :
# une boucle existe lorsqu'une transaction pointe vers elle-même.
n_self_loops = spark.sql("""
    SELECT COUNT(*) AS n
    FROM edges
    WHERE src = dst
""").first()["n"]


# Détection des transactions sources inexistantes.
# LEFT ANTI JOIN retourne les relations dont src
# ne correspond à aucune transaction.
n_orphan_src = spark.sql("""
    SELECT COUNT(*) AS n
    FROM edges e

    LEFT ANTI JOIN transactions t
        ON e.src = t.txId
""").first()["n"]


# Détection des transactions destinations inexistantes.
# Permet de vérifier que chaque dst existe dans transactions.
n_orphan_dst = spark.sql("""
    SELECT COUNT(*) AS n
    FROM edges e

    LEFT ANTI JOIN transactions t
        ON e.dst = t.txId
""").first()["n"]


# ------------------------------------------------------------
# 6.4 Vérification du nombre de colonnes
# ------------------------------------------------------------

# Récupération du nombre de colonnes du fichier features.
n_columns = len(
    spark.read.parquet(
        f"{BRONZE}/features"
    ).columns
)


# ------------------------------------------------------------
# 6.5 Regroupement des résultats des contrôles
# ------------------------------------------------------------

# Création d'un dictionnaire contenant les indicateurs
# de qualité et de cohérence des données.
checks = {
    "transactions": n_tx,

    "transactions_distinctes": n_tx_distinct,

    "arêtes": n_edges,

    "arêtes_dupliquées": n_raw_edges - n_edges,

    "boucles": n_self_loops,

    "arêtes_src_orphelines": n_orphan_src,

    "arêtes_dst_orphelines": n_orphan_dst,

    "colonnes_features": n_columns
}


# Affichage des résultats des contrôles.
print("\n========== CONTRÔLE QUALITÉ DES DONNÉES ==========\n")

for k, v in checks.items():
    print(f"{k:28s} {v}")


# ------------------------------------------------------------
# 6.6 Vérification de la distribution des classes
# ------------------------------------------------------------

# Affichage du nombre de transactions pour chaque label.
#
# label = 1 : Illicit
# label = 0 : Licit
# label = NULL : classe inconnue.
spark.sql("""
    SELECT
        label,
        COUNT(*) AS n

    FROM transactions

    GROUP BY label

    ORDER BY label
""").show()


# ============================================================
# 7. ASSERTIONS : VALIDATION DES RÉSULTATS
# ============================================================

# Vérification du nombre attendu de transactions.
assert n_tx == 203769

# Vérification de l'unicité des identifiants.
assert checks["transactions_distinctes"] == 203769

# Vérification du nombre attendu de relations distinctes.
assert n_edges == 234355

# Vérification de l'absence de boucles.
assert checks["boucles"] == 0

# Vérification de l'absence de sources orphelines.
assert checks["arêtes_src_orphelines"] == 0

# Si une assertion échoue, le programme s'arrête
# et signale une incohérence dans les données.


# ============================================================
# 8. SAUVEGARDE DES DONNÉES DANS LA COUCHE SILVER
# ============================================================

# Sauvegarde des transactions nettoyées au format Parquet.
tx.write.mode("overwrite").parquet(
    f"{SILVER}/transactions"
)


# Sauvegarde des relations du graphe nettoyées.
edges.write.mode("overwrite").parquet(
    f"{SILVER}/edges"
)


# ============================================================
# 9. FIN DE L'ÉTAPE D'INGESTION
# ============================================================

# Message confirmant la fin de l'étape 1.
print("\n==============================================")
print("       ÉTAPE 1 : INGESTION TERMINÉE")
print("==============================================")
print("Données disponibles dans la couche Silver.")

