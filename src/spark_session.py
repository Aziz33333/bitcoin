import os
import sys

# Spark doit lancer ses workers avec l'interpréteur du venv
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Windows : Spark/Hadoop a besoin de winutils.exe et hadoop.dll
if sys.platform.startswith("win"):
    hadoop_home = os.environ.get("HADOOP_HOME", r"C:\hadoop")
    os.environ["HADOOP_HOME"] = hadoop_home
    hadoop_bin = os.path.join(hadoop_home, "bin")
    if hadoop_bin not in os.environ.get("PATH", ""):
        os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ.get("PATH", "")

from pyspark.sql import SparkSession

from src.config import (
    CHECKPOINT_DIR,
    GRAPHFRAMES_PACKAGE,
    SHUFFLE_PARTITIONS,
    SPARK_APP_NAME,
    SPARK_DRIVER_MEMORY,
)


def get_spark(app_name: str = SPARK_APP_NAME, graphframes: bool = True) -> SparkSession:
    """Crée (ou récupère) la session Spark locale.

    graphframes=False évite de télécharger le JAR GraphFrames : utile pour
    l'ingestion et le SQL, qui n'en ont pas besoin.
    """
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[4]")
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
    )
    if graphframes:
        builder = builder.config("spark.jars.packages", GRAPHFRAMES_PACKAGE)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # Obligatoire pour connectedComponents de GraphFrames
    spark.sparkContext.setCheckpointDir(str(CHECKPOINT_DIR))
    return spark
