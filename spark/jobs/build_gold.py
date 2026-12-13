"""
Propriétaire : E3
Batch : indicateurs de spam par jour et par expéditeur (Gold) à partir de messages_scored.

Idempotent : recalculer une date remplace les lignes de cette date (upsert).

Codes de retour (utilisés par Airflow) :
    0  succès, y compris pour une journée sans message (rien à calculer : ce n'est pas une erreur)
    1  erreur inattendue (exception, par exemple PostgreSQL injoignable)
    2  entrée absente : messages_scored n'existe pas (stream_classify n'a jamais tourné)
    3  journée sans message, uniquement avec --fail-on-empty
"""

import argparse
import sys
from datetime import datetime

from pyspark.sql import functions as F

from lakehouse.gold_export import export_to_postgres
from lakehouse.hudi_writer import read_snapshot, upsert
from lakehouse.spark_conf import get_spark
from lakehouse.tables import TABLES

EXIT_OK = 0
EXIT_MISSING_INPUT = 2
EXIT_EMPTY_DAY = 3

# Schémas utilisés pour créer des tables PostgreSQL vides quand le Gold Hudi n'existe pas encore
GOLD_SCHEMA = (
    "event_date string, sender string, nb_messages long, nb_spam long, taux_spam double, computed_at timestamp"
)
METRICS_SCHEMA = (
    "run_id string, model_version string, algo string, created_at string, n_train long, n_test long, "
    "accuracy double, precision_spam double, recall_spam double, f1_spam double, auc double, is_promoted boolean"
)
EXPORTED_TABLES = (("gold_spam_daily_sender", GOLD_SCHEMA), ("gold_model_metrics", METRICS_SCHEMA))

def valid_date(value):
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise argparse.ArgumentTypeError(f"date invalide : {value!r} (format attendu AAAA-MM-JJ)") from None
    return value

def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Calcul du Gold (spam par jour et par expéditeur)")
    parser.add_argument("--date", type=valid_date, default=None,
                        help="Date des messages à recalculer (AAAA-MM-JJ). Par défaut : toutes les dates.")
    parser.add_argument("--export", action="store_true",
                        help="Copie ensuite le Gold vers PostgreSQL (base warehouse)")
    parser.add_argument("--fail-on-empty", action="store_true",
                        help="Sort avec le code 3 si la date demandée ne contient aucun message")
    return parser.parse_args(argv)

def hudi_table_exists(spark, table):
    """Vrai si la table Hudi a déjà été écrite (présence du dossier .hoodie dans MinIO)."""
    path = spark._jvm.org.apache.hadoop.fs.Path(TABLES[table].path + "/.hoodie")
    return path.getFileSystem(spark._jsc.hadoopConfiguration()).exists(path)

def drop_hudi_columns(df):
    """Retire les colonnes techniques _hoodie_* avant export."""
    return df.select([c for c in df.columns if not c.startswith("_hoodie")])

def compute_gold(scored, date=None):
    """Agrégation par jour et par expéditeur ; renvoie un DataFrame vide si la date n'a aucun message."""
    if date:
        scored = scored.filter(F.col("event_date") == date)
    return (
        scored.groupBy("event_date", "sender")
        .agg(
            F.count("*").alias("nb_messages"),
            F.sum("prediction").cast("long").alias("nb_spam"),
        )
        .withColumn("taux_spam", F.round(F.col("nb_spam") / F.col("nb_messages"), 4))
        .withColumn("computed_at", F.current_timestamp())
    )

def describe_available_dates(scored):
    """Phrase de diagnostic : quelles dates contiennent des messages ?"""
    r = scored.agg(
        F.min("event_date").alias("first"),
        F.max("event_date").alias("last"),
        F.countDistinct("event_date").alias("n"),
    ).first()
    if not r["n"]:
        return "messages_scored est vide"
    return f"dates disponibles : {r['n']} jour(s), du {r['first']} au {r['last']}"

def show_top_senders(spark):
    """Contrôle visuel du Gold (uniquement s'il existe)."""
    if not hudi_table_exists(spark, "gold_spam_daily_sender"):
        return
    stored = read_snapshot(spark, "gold_spam_daily_sender")
    print(f"[gold] total dans gold_spam_daily_sender : {stored.count()}")
    (
        stored.select("event_date", "sender", "nb_messages", "nb_spam", "taux_spam")
        .orderBy(F.desc("taux_spam"), F.desc("nb_messages"))
        .show(10, truncate=False)
    )

def export_gold(spark):
    """Copie le Gold et les métriques vers PostgreSQL. Une table Hudi absente donne une table PostgreSQL vide."""
    for table, schema in EXPORTED_TABLES:
        if hudi_table_exists(spark, table):
            df = drop_hudi_columns(read_snapshot(spark, table))
        else:
            print(f"[export] {table} n'existe pas encore dans Hudi : export d'une table vide")
            df = spark.createDataFrame([], schema)
        export_to_postgres(df, table)

def run(spark, args):
    """Logique du job ; renvoie le code de retour. N'arrête pas la SparkSession (pratique pour les tests)."""
    # 1. L'entrée doit exister : sinon c'est une vraie panne en amont (stream_classify)
    if not hudi_table_exists(spark, "messages_scored"):
        print("[gold] ERREUR : messages_scored n'existe pas. Lancer stream_classify.py avant build_gold.py.")
        return EXIT_MISSING_INPUT

    scored = read_snapshot(spark, "messages_scored")
    label = args.date or "toutes les dates"

    # 2. Calcul (le cache fige computed_at entre le test de vacuité et l'écriture)
    gold = compute_gold(scored, args.date).cache()
    n = gold.count()

    if n == 0:
        # Journée sans message : situation normale, on n'écrit rien et on ne lit pas un Gold qui peut ne pas exister
        print(f"[gold] aucun message pour {label} : rien à calculer ({describe_available_dates(scored)})")
    else:
        print(f"[gold] lignes calculées pour {label} : {n}")
        upsert(gold, "gold_spam_daily_sender")
    gold.unpersist()

    if n == 0 and args.fail_on_empty:
        return EXIT_EMPTY_DAY

    # 3. Contrôle visuel puis export PostgreSQL (dans tous les cas : l'export reflète l'état complet du Gold)
    show_top_senders(spark)
    if args.export:
        export_gold(spark)
    return EXIT_OK

def main():
    args = parse_args()
    spark = get_spark("build_gold")
    try:
        code = run(spark, args)
    finally:
        spark.stop()
    sys.exit(code)

if __name__ == "__main__":
    main()