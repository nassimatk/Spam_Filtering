"""
Propriétaire : E3
Contrôles qualité sur Silver, Scored et Gold.

Sort avec le code 1 si un contrôle échoue (Airflow marque alors la tâche en échec).
Avec --export, les résultats sont aussi écrits dans PostgreSQL (data_quality_checks).
"""

import argparse
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

from lakehouse.gold_export import export_to_postgres
from lakehouse.hudi_writer import read_snapshot
from lakehouse.spark_conf import get_spark

RESULT_SCHEMA = "checked_at timestamp, check_name string, status string, detail string"


def parse_args():
    parser = argparse.ArgumentParser(description="Contrôles qualité des données")
    parser.add_argument("--date", default=None,
                        help="Limiter les contrôles à une date (AAAA-MM-JJ)")
    parser.add_argument("--export", action="store_true",
                        help="Écrire les résultats dans PostgreSQL (data_quality_checks)")
    return parser.parse_args()


def count_if(condition):
    """Compte les lignes qui vérifient une condition."""
    return F.sum(F.when(condition, 1).otherwise(0))


def load(spark, table, date):
    df = read_snapshot(spark, table)
    return df.filter(F.col("event_date") == date) if date else df


def run_checks(spark, date):
    results = []

    def add(name, ok, detail):
        results.append((name, "OK" if ok else "FAIL", detail))

    # ---- Silver ----
    silver = load(spark, "messages_silver", date)
    s = silver.agg(
        F.count("*").alias("n"),
        F.countDistinct("message_id").alias("n_distinct"),
        count_if(F.col("body").isNull() | (F.length(F.trim("body")) == 0)).alias("bad_body"),
        count_if(F.col("label").isNull() | ~F.col("label").isin("spam", "ham")).alias("bad_label"),
        count_if(F.col("sender").isNull()).alias("null_sender"),
        count_if(
            F.col("event_ts").isNull()
            | (F.col("event_ts") > F.current_timestamp() + F.expr("INTERVAL 1 DAY"))
        ).alias("bad_ts"),
    ).first()
    n = int(s["n"] or 0)
    add("silver_not_empty", n > 0, f"{n} lignes")
    add("silver_message_id_unique", n == int(s["n_distinct"] or 0),
        f"{n} lignes, {int(s['n_distinct'] or 0)} message_id distincts")
    add("silver_body_valid", int(s["bad_body"] or 0) == 0, f"{int(s['bad_body'] or 0)} body vides ou nuls")
    add("silver_label_valid", int(s["bad_label"] or 0) == 0, f"{int(s['bad_label'] or 0)} labels invalides")
    add("silver_sender_not_null", int(s["null_sender"] or 0) == 0, f"{int(s['null_sender'] or 0)} sender nuls")
    add("silver_event_ts_valid", int(s["bad_ts"] or 0) == 0, f"{int(s['bad_ts'] or 0)} event_ts invalides")

    # ---- Scored ----
    scored = load(spark, "messages_scored", date)
    sc = scored.agg(
        F.count("*").alias("n"),
        F.countDistinct("message_id").alias("n_distinct"),
        count_if(
            F.col("prediction").isNull()
            | ~F.col("prediction").isin(0, 1)
            | F.col("probability").isNull()
            | (F.col("probability") < 0)
            | (F.col("probability") > 1)
        ).alias("bad_pred"),
    ).first()
    n_scored = int(sc["n"] or 0)
    add("scored_message_id_unique", n_scored == int(sc["n_distinct"] or 0),
        f"{n_scored} lignes, {int(sc['n_distinct'] or 0)} message_id distincts")
    add("scored_prediction_valid", int(sc["bad_pred"] or 0) == 0, f"{int(sc['bad_pred'] or 0)} prédictions invalides")

    # ---- Gold ----
    gold = load(spark, "gold_spam_daily_sender", date)
    g = gold.agg(
        F.sum("nb_messages").alias("total"),
        count_if(
            (F.col("nb_spam") > F.col("nb_messages"))
            | (F.col("taux_spam") < 0)
            | (F.col("taux_spam") > 1)
        ).alias("bad_rows"),
    ).first()
    total_gold = int(g["total"] or 0)
    add("gold_values_valid", int(g["bad_rows"] or 0) == 0, f"{int(g['bad_rows'] or 0)} lignes incohérentes")
    add("gold_matches_scored", total_gold == n_scored,
        f"Gold = {total_gold} messages, Scored = {n_scored} messages")

    return results


def main():
    args = parse_args()
    spark = get_spark("quality_checks")
    failed = 0

    try:
        results = run_checks(spark, args.date)

        print("\n========== CONTRÔLES QUALITÉ ==========")
        for name, status, detail in results:
            print(f"[{status}] {name} : {detail}")
        failed = sum(1 for _, status, _ in results if status == "FAIL")
        print(f"{len(results) - failed}/{len(results)} contrôles OK")
        print("=======================================\n")

        if args.export:
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            rows = [(now, name, status, detail) for name, status, detail in results]
            export_to_postgres(spark.createDataFrame(rows, RESULT_SCHEMA), "data_quality_checks", mode="append")
    finally:
        spark.stop()

    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
