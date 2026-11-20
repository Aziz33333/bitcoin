from pathlib import Path

# Graine globale : à utiliser partout (split, modèles, échantillonnage)
SEED = 42

# Chemins
ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold"
MODELS = ROOT / "models"
CHECKPOINT_DIR = ROOT / "checkpoints"
EXPERIMENTS_LOG = ROOT / "experiments" / "experiments_log.csv"

# Fichiers bruts Elliptic
FEATURES_CSV = BRONZE / "elliptic_txs_features.csv"
CLASSES_CSV = BRONZE / "elliptic_txs_classes.csv"
EDGELIST_CSV = BRONZE / "elliptic_txs_edgelist.csv"

# Découpage temporel imposé par le cahier des charges
TRAIN_STEPS = (1, 34)
TEST_STEPS = (35, 49)

# Spark
SPARK_APP_NAME = "AML-Chain"
SPARK_DRIVER_MEMORY = "4g"
SHUFFLE_PARTITIONS = 8   # petit jeu de données : inutile de garder 200
GRAPHFRAMES_PACKAGE = "graphframes:graphframes:0.8.4-spark3.5-s_2.12"