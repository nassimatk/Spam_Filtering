"""Test de Spark pour le projet Spam Filtering - E4."""

from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("SpamFiltering_E4_Test")
        .getOrCreate()
    )

    try:
        df = spark.range(10)
        count = df.count()

        print(f"SPARK_E4_TEST_OK: {count} lignes traitees")

        assert count == 10

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
