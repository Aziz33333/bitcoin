import os
import sys

# Évite l'erreur "Python worker failed to connect" sous Windows
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# Windows : Spark/Hadoop a besoin de winutils.exe et hadoop.dll
if sys.platform.startswith("win"):
    hadoop_home = os.environ.get("HADOOP_HOME", r"C:\hadoop")
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["hadoop.home.dir"] = hadoop_home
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


def get_spark(app_name: str = SPARK_APP_NAME) -> SparkSession:
    """Crée (ou récupère) la session Spark locale avec GraphFrames."""
    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", GRAPHFRAMES_PACKAGE)
        .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # Obligatoire pour connectedComponents de GraphFrames
    spark.sparkContext.setCheckpointDir(str(CHECKPOINT_DIR))
    return spark