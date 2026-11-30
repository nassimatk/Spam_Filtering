"""Vérification rapide de la zone Bronze (outil de test, pas un job du pipeline)."""

from lakehouse import config
from lakehouse.spark_conf import get_spark

spark = get_spark("check_bronze")
df = spark.read.parquet(config.s3a("bronze", "messages"))

print("TOTAL BRONZE:", df.count())
df.groupBy("kafka_partition").count().orderBy("kafka_partition").show()
df.select("raw_value", "kafka_offset", "ingest_date").show(3, truncate=70)

spark.stop()
