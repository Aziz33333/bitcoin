from src.config import CLASSES_CSV, EDGELIST_CSV, FEATURES_CSV, SEED
from src.spark_session import get_spark


def main():
    spark = get_spark("check-env")
    print(f"Spark {spark.version} OK | graine globale = {SEED}")

    # 1. GraphFrames s'importe et fonctionne sur un mini-graphe
    from graphframes import GraphFrame

    v = spark.createDataFrame([("a",), ("b",), ("c",)], ["id"])
    e = spark.createDataFrame([("a", "b"), ("b", "c")], ["src", "dst"])
    g = GraphFrame(v, e)
    print("GraphFrames OK, degrés entrants :")
    g.inDegrees.show()

    # 2. Les trois CSV sont lisibles
    classes = spark.read.csv(str(CLASSES_CSV), header=True)
    edges = spark.read.csv(str(EDGELIST_CSV), header=True)
    features = spark.read.csv(str(FEATURES_CSV), header=False)

    print(f"classes  : {classes.count():>8} lignes (attendu 203 769)")
    print(f"edgelist : {edges.count():>8} lignes (attendu 234 355)")
    print(f"features : {features.count():>8} lignes, {len(features.columns)} colonnes (attendu 203 769 x 167)")

    spark.stop()


if __name__ == "__main__":
    main()