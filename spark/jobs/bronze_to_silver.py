"""
Propriétaire : E3
Batch : Bronze vers Silver (nettoyage, dédoublonnage, upsert Hudi).

Idempotent : relancer le job ne crée pas de doublons (upsert sur message_id).
"""

import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse import config
from lakehouse.hudi_writer import read_snapshot, upsert
from lakehouse.schemas import MESSAGE_SCHEMA
from lakehouse.spark_conf import get_spark


def parse_args():
    parser = argparse.ArgumentParser(description="Bronze vers Silver")
    parser.add_argument(
        "--date",
        default=None,
        help="Date d'ingestion à traiter (AAAA-MM-JJ). Par défaut : tout le Bronze.",
    )
    return parser.parse_args()


def unescape_html(col):
    """Décode les entités HTML les plus courantes (&amp; en dernier)."""
    for entity, char in (("&lt;", "<"), ("&gt;", ">"), ("&quot;", '"'), ("&#39;", "'"), ("&amp;", "&")):
        col = F.regexp_replace(col, entity, char)
    return col


def main():
    args = parse_args()
    spark = get_spark("bronze_to_silver")

    try:
        # 1. Lecture du Bronze (filtrée sur la date si demandée)
        bronze = spark.read.parquet(config.s3a("bronze", "messages"))
        if args.date:
            bronze = bronze.filter(F.col("ingest_date") == F.lit(args.date).cast("date"))

        # 2. JSON -> colonnes (schéma du contrat)
        parsed = (
            bronze.withColumn("m", F.from_json("raw_value", MESSAGE_SCHEMA))
            .select("m.*", "ingest_ts", "kafka_offset")
        )

        # 3. Nettoyage
        clean = (
            parsed.withColumn("body", F.trim(unescape_html(F.col("body"))))
            .withColumn("sender", F.trim(F.col("sender")))
            .withColumn("source", F.lower(F.trim(F.col("source"))))
            .withColumn("label", F.lower(F.trim(F.col("label"))))
            .withColumn("label", F.when(F.col("label").isin("spam", "ham"), F.col("label")))
            .withColumn("event_ts", F.to_timestamp("event_ts"))
            .filter(F.col("message_id").isNotNull())
            .filter(F.col("body").isNotNull() & (F.length("body") > 0))
            .filter(F.col("event_ts").isNotNull())
            .withColumn("event_date", F.date_format("event_ts", "yyyy-MM-dd"))
        )

        # 4. Variables dérivées (jamais calculées à partir de label ni de sender)
        enriched = (
            clean.withColumn("body_length", F.length("body"))
            .withColumn("nb_words", F.size(F.split("body", r"\s+")))
            .withColumn("nb_digits", F.length(F.regexp_replace("body", r"\D", "")))
            .withColumn("nb_exclamations", F.length("body") - F.length(F.regexp_replace("body", "!", "")))
            .withColumn("has_url", F.col("body").rlike(r"(?i)(https?://|www\.)"))
            .withColumn(
                "uppercase_ratio",
                F.length(F.regexp_replace("body", r"[^A-Z]", "")) / F.greatest(F.length("body"), F.lit(1)),
            )
        )

        # 5. Dédoublonnage : une ligne par message_id (la plus récente gagne)
        w = Window.partitionBy("message_id").orderBy(F.col("ingest_ts").desc(), F.col("kafka_offset").desc())
        silver = (
            enriched.withColumn("rn", F.row_number().over(w))
            .filter(F.col("rn") == 1)
            .drop("rn", "kafka_offset")
        )

        n = silver.count()
        print(f"Messages prêts pour Silver : {n}")

        # 6. Upsert Hudi (outil d'E2)
        upsert(silver, "messages_silver")

        # 7. Vérification
        total = read_snapshot(spark, "messages_silver").count()
        print(f"Total dans messages_silver : {total}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
