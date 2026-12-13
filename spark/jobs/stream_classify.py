"""
Propriétaire : E3
Streaming : classification des messages Kafka avec le modèle promu (latest).

Le modèle ne reçoit que body. label n'est conservé que comme vérité terrain
(true_label) pour mesurer la qualité, jamais comme entrée du modèle.
"""

import argparse

from bronze_to_silver import unescape_html
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from features import clean_text
from lakehouse import config
from lakehouse.hudi_writer import upsert
from lakehouse.schemas import MESSAGE_SCHEMA
from lakehouse.spark_conf import get_spark

# Extrait P(spam) du vecteur de probabilités [P(ham), P(spam)]
# (UDF simple : pyspark.ml.functions.vector_to_array exige pandas, absent de l'image)
spam_probability = F.udf(lambda v: float(v[1]) if v is not None else None, DoubleType())


def parse_args():
    parser = argparse.ArgumentParser(description="Classification en streaming (Kafka vers messages_scored)")
    parser.add_argument("--starting-offsets", default="earliest",
                        help="earliest ou latest (utilisé seulement au premier lancement du checkpoint)")
    parser.add_argument("--trigger-seconds", type=int, default=30, help="durée d'un micro-lot")
    parser.add_argument("--max-offsets", type=int, default=2000,
                        help="nombre maximal de messages Kafka par micro-lot")
    parser.add_argument("--once", action="store_true",
                        help="traite ce qui est disponible puis s'arrête (tests, Airflow)")
    return parser.parse_args()


def make_batch_writer(model):
    """Fonction appelée pour chaque micro-lot : classer puis écrire dans Hudi."""

    def process(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        scored = model.transform(clean_text(batch_df.dropDuplicates(["message_id"])))
        out = scored.select(
            "message_id",
            "sender",
            "body",
            F.col("prediction").cast("int").alias("prediction"),
            spam_probability("probability").alias("probability"),  # P(spam)
            F.when(F.col("prediction") == 1.0, "spam").otherwise("ham").alias("predicted_label"),
            F.col("label").alias("true_label"),
            F.current_timestamp().alias("scored_ts"),
            "event_date",
        ).cache()

        print(f"[classify] micro-lot {batch_id} : {out.count()} messages")
        upsert(out, "messages_scored")
        out.unpersist()

    return process


def main():
    args = parse_args()
    spark = get_spark("stream_classify")

    # 1. Chargement du modèle promu
    model_path = config.s3a("models", "spam", "latest")
    print(f"Chargement du modèle : {model_path}")
    model = PipelineModel.load(model_path)

    # 2. Lecture continue de Kafka
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("maxOffsetsPerTrigger", args.max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    
    # 3. JSON -> colonnes, nettoyage identique à Silver
    messages = (
        raw.select(F.col("value").cast("string").alias("raw_value"))
        .withColumn("m", F.from_json("raw_value", MESSAGE_SCHEMA))
        .select("m.*")
        .withColumn("body", F.trim(unescape_html(F.col("body"))))
        .withColumn("label", F.lower(F.trim(F.col("label"))))
        .withColumn(
            "label",
            F.when(F.col("label").isin("spam", "ham"), F.col("label"))
        )
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .filter(F.col("message_id").isNotNull())
        .filter(F.col("body").isNotNull() & (F.length("body") > 0))
        .filter(F.col("event_ts").isNotNull())
        .withColumn("event_date", F.date_format("event_ts", "yyyy-MM-dd"))
    )

    # 4. Classification + écriture Hudi à chaque micro-lot
    writer = (
        messages.writeStream.foreachBatch(make_batch_writer(model))
        .option("checkpointLocation", config.s3a("checkpoints", "classify_messages"))
    )
    if args.once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{args.trigger_seconds} seconds")

    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
