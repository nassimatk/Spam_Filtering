"""
Propriétaire : E3
Batch : indicateurs de spam par jour et par expéditeur (Gold) à partir de messages_scored.

Idempotent : recalculer une date remplace les lignes de cette date (upsert).
"""

import argparse

from pyspark.sql import functions as F

from lakehouse.gold_export import export_to_postgres
from lakehouse.hudi_writer import read_snapshot, upsert
from lakehouse.spark_conf import get_spark


def parse_args():
    parser = argparse.ArgumentParser(description="Calcul du Gold (spam par jour et par expéditeur)")
    parser.add_argument("--date", default=None,
                        help="Date à recalculer (AAAA-MM-JJ). Par défaut : toutes les dates.")
    parser.add_argument("--export", action="store_true",
                        help="Copie ensuite le Gold vers PostgreSQL (base warehouse)")
    return parser.parse_args()


def drop_hudi_columns(df):
    """Retire les colonnes techniques _hoodie_* avant export."""
    return df.select([c for c in df.columns if not c.startswith("_hoodie")])


def main():
    args = parse_args()
    spark = get_spark("build_gold")

    try:
        # 1. Lecture des prédictions
        scored = read_snapshot(spark, "messages_scored")
        if args.date:
            scored = scored.filter(F.col("event_date") == args.date)

        # 2. Agrégation par jour et par expéditeur
        gold = (
            scored.groupBy("event_date", "sender")
            .agg(
                F.count("*").alias("nb_messages"),
                F.sum("prediction").cast("long").alias("nb_spam"),
            )
            .withColumn("taux_spam", F.round(F.col("nb_spam") / F.col("nb_messages"), 4))
            .withColumn("computed_at", F.current_timestamp())
        )

        n = gold.count()
        print(f"[gold] lignes calculées : {n}")

        # 3. Écriture Hudi (outil d'E2)
        upsert(gold, "gold_spam_daily_sender")

        # 4. Vérification
        stored = read_snapshot(spark, "gold_spam_daily_sender")
        print(f"[gold] total dans gold_spam_daily_sender : {stored.count()}")
        (
            stored.select("event_date", "sender", "nb_messages", "nb_spam", "taux_spam")
            .orderBy(F.desc("taux_spam"), F.desc("nb_messages"))
            .show(10, truncate=False)
        )

        # 5. Copie vers PostgreSQL pour Superset (optionnelle)
        if args.export:
            export_to_postgres(drop_hudi_columns(stored), "gold_spam_daily_sender")
            metrics = drop_hudi_columns(read_snapshot(spark, "gold_model_metrics"))
            export_to_postgres(metrics, "gold_model_metrics")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
