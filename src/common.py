# ============================================================
# PROJET : AML-Chain
# FICHIER : src/common.py
# DESCRIPTION : Configuration générale et fonctions communes
#               utilisées dans les différentes étapes du projet.
# ============================================================


# ============================================================ 
# 1. IMPORTATION DES BIBLIOTHÈQUES
# ============================================================

# glob : rechercher des fichiers dans plusieurs dossiers.
import glob

# os : gérer les chemins, les dossiers et les variables système.
import os

# sys : accéder aux informations de l'environnement Python.
import sys

# SparkSession : créer et configurer une session Apache Spark.
from pyspark.sql import SparkSession

# ============================================================
# CONFIGURATION WINDOWS : Spark a besoin de winutils.exe
# ============================================================
if os.name == "nt":
    os.environ.setdefault("HADOOP_HOME", "C:/hadoop")
    os.environ["PATH"] = (
        os.environ["HADOOP_HOME"].replace("/", "\\") + "\\bin;" + os.environ["PATH"]
    )
# ============================================================
# 2. PARAMÈTRES GÉNÉRAUX DU PROJET
# ============================================================

# Graine aléatoire pour garantir la reproductibilité
# des expériences et des opérations aléatoires.
SEED = 42

# Définition des périodes temporelles du dataset Elliptic.
#
# TRAIN_MAX : dernière période utilisée pour l'entraînement.
# TEST_MIN  : première période utilisée pour le test.
# TEST_MAX  : dernière période utilisée pour le test.
TRAIN_MAX = 34
TEST_MIN = 35
TEST_MAX = 49

# Début de la période de validation temporelle.
# La validation utilise les périodes 29 à 34.
VAL_MIN = 29


# ============================================================
# 3. DÉFINITION DU RÉPERTOIRE PRINCIPAL DU PROJET
# ============================================================

# Récupération du chemin absolu du dossier racine du projet.
#
# __file__ représente le chemin du fichier common.py.
# dirname(__file__) récupère son dossier parent.
# os.path.join(..., "..") remonte à la racine du projet.
#
# replace("\\", "/") uniformise les séparateurs de chemins.
ROOT = os.path.abspath(
    os.path.join(
        os.path.dirname(__file__),
        ".."
    )
).replace("\\", "/")


# ============================================================
# 4. DÉFINITION DES CHEMINS DE STOCKAGE
# ============================================================

# Architecture de stockage des données et des résultats.

# Couche Bronze : données brutes importées.
BRONZE = f"{ROOT}/data/bronze"

# Couche Silver : données nettoyées et transformées.
SILVER = f"{ROOT}/data/silver"

# Couche Gold : données finales prêtes pour l'analyse.
GOLD = f"{ROOT}/data/gold"

# Dossier contenant les modèles de Machine Learning.
MODELS = f"{ROOT}/models"

# Dossier contenant les checkpoints des modèles.
CKPT = f"{ROOT}/checkpoints"

# Dossier contenant les expériences et leurs résultats.
EXP = f"{ROOT}/experiments"

# Dossier contenant les rapports et les résultats finaux.
OUT = f"{ROOT}/reports"


# ============================================================
# 5. CRÉATION AUTOMATIQUE DES DOSSIERS
# ============================================================

# Liste de tous les répertoires nécessaires au projet.
PROJECT_DIRS = [
    BRONZE,
    SILVER,
    GOLD,
    MODELS,
    CKPT,
    EXP,
    OUT
]

# Création automatique des dossiers.
#
# exist_ok=True permet de ne pas générer d'erreur
# si le dossier existe déjà.
for directory in PROJECT_DIRS:
    os.makedirs(directory, exist_ok=True)


# ============================================================
# 6. DÉTECTION AUTOMATIQUE DES DONNÉES SOURCES
# ============================================================

def find_raw():
    """
    Recherche automatiquement le dossier contenant
    le dataset Elliptic Bitcoin.

    Le programme recherche le fichier :
    elliptic_txs_features.csv

    Deux emplacements sont explorés :
    - data/
    - elliptic_bitcoin_dataset/

    Returns:
        str : chemin du dossier contenant les données.

    Raises:
        FileNotFoundError : si le fichier est introuvable.
    """

    # Emplacements possibles du fichier CSV.
    patterns = [
        f"{ROOT}/data/**/elliptic_txs_features.csv",
        f"{ROOT}/elliptic_bitcoin_dataset/**/elliptic_txs_features.csv"
    ]

    # Parcours des chemins de recherche.
    for pattern in patterns:

        # Recherche récursive du fichier CSV.
        hits = glob.glob(
            pattern,
            recursive=True
        )

        # Si un fichier est trouvé, retourner son dossier.
        if hits:
            return os.path.dirname(
                hits[0]
            ).replace("\\", "/")

    # Si aucun fichier n'est trouvé, afficher une erreur.
    raise FileNotFoundError(
        "elliptic_txs_features.csv introuvable. "
        "Placez les trois fichiers CSV dans data/raw/"
    )


# Détection et définition du chemin des données brutes.
RAW = find_raw()


# ============================================================
# 7. DÉFINITION DES VARIABLES DU DATASET ELLIPTIC
# ============================================================

# ------------------------------------------------------------
# 7.1 Variables locales (Local Features)
# ------------------------------------------------------------

# 93 variables décrivant les caractéristiques locales
# de chaque transaction Bitcoin.
#
# Exemple : loc_1, loc_2, ..., loc_93.
LOCAL_COLS = [
    f"loc_{i}"
    for i in range(1, 94)
]


# ------------------------------------------------------------
# 7.2 Variables agrégées (Aggregate Features)
# ------------------------------------------------------------

# 72 variables représentant les caractéristiques agrégées
# des transactions liées à chaque transaction.
#
# Exemple : agg_1, agg_2, ..., agg_72.
AGG_COLS = [
    f"agg_{i}"
    for i in range(1, 73)
]


# ============================================================
# 8. VARIABLES DÉRIVÉES DU GRAPHE
# ============================================================

# Variables structurelles calculées à partir du graphe
# des transactions Bitcoin.
#
# Ces variables ne nécessitent pas les étiquettes
# des transactions.
#
# Elles sont utilisées dans les étapes 3 et 4 du projet.

GRAPH_COLS = [

    # Nombre de relations entrantes.
    "in_degree",

    # Nombre de relations sortantes.
    "out_degree",

    # Degré total du nœud.
    "degree",

    # Importance du nœud dans le graphe.
    "pagerank",

    # Taille de la composante connexe.
    "component_size",

    # Nombre de triangles auxquels participe le nœud.
    "triangles",

    # Indique si le nœud est une source.
    "is_source",

    # Indique si le nœud est un puits.
    "is_sink",

    # Nombre de descendants à deux niveaux.
    "n_desc_2",

    # Nombre d'ancêtres à deux niveaux.
    "n_anc_2",

    # PageRank moyen des prédécesseurs.
    "pred_mean_pr",

    # Degré sortant maximal des prédécesseurs.
    "pred_max_out_deg",

    # PageRank moyen des successeurs.
    "succ_mean_pr",

    # Degré entrant maximal des successeurs.
    "succ_max_in_deg"
]


# ============================================================
# 9. VARIABLES BASÉES SUR LES ÉTIQUETTES
# ============================================================

# Variables construites à partir des classes connues
# des transactions d'entraînement.
#
# Elles servent uniquement aux analyses diagnostiques
# de l'étape 4.
#
# ATTENTION :
# Elles ne doivent pas être utilisées comme features
# classiques sans contrôle strict des fuites de données
# (Data Leakage).

LABEL_COLS = [

    # Nombre de prédécesseurs illicites.
    "pred_illicit",

    # Nombre de prédécesseurs licites.
    "pred_licit",

    # Nombre de successeurs illicites.
    "succ_illicit",

    # Nombre de successeurs licites.
    "succ_licit",

    # Distance au prédécesseur illicite le plus proche.
    "dist_illicit_anc",

    # Distance au descendant illicite le plus proche.
    "dist_illicit_desc"
]


# ============================================================
# 10. DÉFINITION DES GROUPES DE FEATURES
# ============================================================

# Création de trois configurations expérimentales.
#
# A : caractéristiques locales uniquement.
# B : caractéristiques locales + agrégées.
# C : caractéristiques locales + variables du graphe.
#
# Ces groupes permettent de comparer l'influence
# des différentes familles de variables sur les modèles.

FEATURE_SETS = {

    # Expérience A :
    # Utilisation des caractéristiques locales uniquement.
    "A": LOCAL_COLS,

    # Expérience B :
    # Utilisation de toutes les caractéristiques Elliptic.
    "B": LOCAL_COLS + AGG_COLS,

    # Expérience C :
    # Combinaison des variables locales et structurelles
    # du graphe, sans utiliser les labels.
    "C": LOCAL_COLS + GRAPH_COLS
}


# ============================================================
# 11. INITIALISATION ET CONFIGURATION DE SPARK
# ============================================================

def get_spark(app="AML-Chain"):
    """
    Crée et configure une session Apache Spark.

    Args:
        app (str): nom de l'application Spark.

    Returns:
        SparkSession: session Spark configurée.
    """

    # --------------------------------------------------------
    # 11.1 Configuration de l'environnement Python
    # --------------------------------------------------------

    # Utilisation du même interpréteur Python pour le driver
    # et les workers Python de Spark.
    #
    # setdefault conserve les valeurs déjà définies
    # dans les variables d'environnement.
    os.environ.setdefault(
        "PYSPARK_PYTHON",
        sys.executable
    )

    os.environ.setdefault(
        "PYSPARK_DRIVER_PYTHON",
        sys.executable
    )


    # --------------------------------------------------------
    # 11.2 Construction de la session Spark
    # --------------------------------------------------------

    spark = (

        SparkSession.builder

        # Nom de l'application Spark.
        .appName(app)

        # Exécution locale en utilisant tous les cœurs disponibles.
        .master("local[*]")

        # Chargement de GraphFrames pour les traitements
        # de graphes de transactions.
        .config(
            "spark.jars.packages",
            "graphframes:graphframes:0.8.4-spark3.5-s_2.12"
        )

        # Mémoire maximale attribuée au driver Spark.
        .config(
            "spark.driver.memory",
            "6g"
        )

        # Nombre de partitions utilisées pour les opérations
        # de Shuffle (jointures, agrégations, etc.).
        .config(
            "spark.sql.shuffle.partitions",
            "16"
        )

        # Définition du fuseau horaire de Spark.
        # UTC garantit une gestion cohérente des dates.
        .config(
            "spark.sql.session.timeZone",
            "UTC"
        )

        # Création ou récupération de la session Spark.
        .getOrCreate()
    )


    # --------------------------------------------------------
    # 11.3 Configuration des messages Spark
    # --------------------------------------------------------

    # Réduction des messages affichés dans le terminal.
    # WARN conserve les avertissements et les erreurs.
    spark.sparkContext.setLogLevel("WARN")


    # --------------------------------------------------------
    # 11.4 Retour de la session Spark
    # --------------------------------------------------------

    return spark


# ============================================================
# 12. FIN DU FICHIER DE CONFIGURATION
# ============================================================

# Ce fichier centralise les chemins, les paramètres,
# les variables et les fonctions partagés par AML-Chain.
#
# Les autres scripts peuvent importer ces éléments
# avec :
#
# from common import get_spark, RAW, BRONZE, SILVER
# ============================================================
""