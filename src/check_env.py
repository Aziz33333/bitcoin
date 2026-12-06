
"""Vérification de l'environnement AML-Chain."""

from src.config import (
    CLASSES_CSV,
    EDGELIST_CSV,
    FEATURES_CSV,
    SEED
)
from src.spark_session import get_spark


def main():

    spark = get_spark("check-env")

    print(f"Spark {spark.version} OK | SEED = {SEED}")

    # 1. Test GraphFrames
    try:
        from graphframes import GraphFrame

        v = spark.sql("""
            SELECT * FROM VALUES
            ('a'), ('b'), ('c')
            AS t(id)
        """)

        e = spark.sql("""
            SELECT * FROM VALUES
            ('a', 'b'), ('b', 'c')
            AS t(src, dst)
        """)

        g = GraphFrame(v, e)

        print("GraphFrames import et création OK")

        g.inDegrees.show()

        print("GraphFrames execution OK")

    except Exception as ex:
        print("ERREUR GraphFrames :", str(ex)[:1000])

    # 2. Vérification des fichiers CSV
    for name, path, header in [
        ("classes", CLASSES_CSV, True),
        ("edgelist", EDGELIST_CSV, True),
        ("features", FEATURES_CSV, False),
    ]:

        try:
            if not path.exists():
                print(f"{name} : fichier absent -> {path}")
                continue

            df = spark.read.csv(
                str(path),
                header=header,
                inferSchema=False
            )

            print(
                f"{name} : {df.count()} lignes, "
                f"{len(df.columns)} colonnes"
            )

        except Exception as ex:
            print(f"Erreur fichier {name} :", str(ex)[:500])

    # 3. Test Python Worker
    try:
        result = (
            spark.sparkContext
            .parallelize(range(4), 1)
            .map(lambda x: x * 2)
            .collect()
        )

        print("Python Workers OK :", result)

    except Exception as ex:
        print("Python Workers KO :", str(ex)[:500])

    spark.stop()


if __name__ == "__main__":
    main()
