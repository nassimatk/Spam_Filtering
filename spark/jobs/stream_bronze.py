"""
Propriétaire : E3
Streaming : Kafka vers Bronze (données brutes, jamais modifiées).
"""

import argparse

from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.spark_conf import get_spark


def parse_args():
    parser = argparse.ArgumentParser(description="Streaming Kafka vers Bronze")
    parser.add_argument("--starting-offsets", default="earliest",
                        help="earliest ou latest (utilisé seulement au premier lancement)")
    parser.add_argument("--trigger-seconds", type=int, default=10,
                        help="durée d'un micro-lot")
    parser.add_argument("--once", action="store_true",
                        help="traite ce qui est disponible puis s'arrête (tests, Airflow)")
    return parser.parse_args()


def main():
    args = parse_args()
    spark = get_spark("stream_bronze")

    # 1. Lecture continue du topic Kafka
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2. Format Bronze : le message tel que reçu + métadonnées Kafka
    bronze = (
        raw.select(
            F.col("value").cast("string").alias("raw_value"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("ingest_date", F.to_date("ingest_ts"))
    )

    # 3. Écriture Parquet partitionnée par date, avec checkpoint (reprise après arrêt)
    writer = (
        bronze.writeStream.format("parquet")
        .option("path", config.s3a("bronze", "messages"))
        .option("checkpointLocation", config.s3a("checkpoints", "bronze_messages"))
        .partitionBy("ingest_date")
        .outputMode("append")
    )

    if args.once:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=f"{args.trigger_seconds} seconds")

    query = writer.start()
    query.awaitTermination()


if __name__ == "__main__":
    main()
