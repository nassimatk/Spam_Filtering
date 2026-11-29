"""Vérification rapide de messages_scored (outil de test, pas un job du pipeline)."""

from lakehouse.hudi_writer import read_snapshot
from lakehouse.spark_conf import get_spark

spark = get_spark("check_scored")
df = read_snapshot(spark, "messages_scored")

print("TOTAL SCORED:", df.count())
df.groupBy("true_label", "predicted_label").count().orderBy("true_label", "predicted_label").show()
df.select("message_id", "body", "prediction", "probability", "true_label").show(5, truncate=50)

spark.stop()
