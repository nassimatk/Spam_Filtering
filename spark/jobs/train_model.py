"""
Propriétaire : E3
Entraînement et évaluation du modèle de détection de spam avec Spark MLlib.

Le modèle n'utilise que le texte (body). label sert uniquement de vérité terrain.
"""

import argparse
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, NaiveBayes
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import functions as F

from features import build_feature_pipeline, clean_text
from lakehouse import config
from lakehouse.hudi_writer import read_snapshot, upsert
from lakehouse.spark_conf import get_spark

METRICS_SCHEMA = (
    "run_id string, model_version string, algo string, created_at string, "
    "n_train long, n_test long, accuracy double, precision_spam double, "
    "recall_spam double, f1_spam double, auc double, is_promoted boolean"
)


def parse_args():
    parser = argparse.ArgumentParser(description="Entraîner le modèle spam")
    parser.add_argument("--algo", choices=["nb", "lr"], default="nb",
                        help="nb = Naive Bayes, lr = régression logistique")
    parser.add_argument("--version", default=None,
                        help="Version du modèle (défaut : AAAAMMJJHHMMSS)")
    parser.add_argument("--source", choices=["silver", "jsonl"], default="silver",
                        help="Origine des données d'entraînement")
    parser.add_argument("--data", default="/opt/app/data/processed/train.jsonl",
                        help="Fichier JSONL (utilisé seulement avec --source jsonl)")
    parser.add_argument("--test-ratio", type=float, default=0.20)
    parser.add_argument("--seed", type=int, default=42)
    return parser.parse_args()


def load_data(spark, args):
    if args.source == "silver":
        df = read_snapshot(spark, "messages_silver")
    else:
        df = spark.read.json(args.data)
    return df.select("body", "label")


def build_classifier(algo):
    if algo == "nb":
        return NaiveBayes(labelCol="label_index", featuresCol="features", modelType="multinomial")
    return LogisticRegression(labelCol="label_index", featuresCol="features", maxIter=50, regParam=0.01)


def main():
    args = parse_args()
    if not 0 < args.test_ratio < 1:
        raise ValueError("test-ratio doit être compris entre 0 et 1.")

    version = args.version or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    run_id = f"{version}-{args.algo}"
    spark = get_spark("Spam-Model-Training")

    try:
        print("1. Chargement des données...")
        df = clean_text(load_data(spark, args))
        df = df.withColumn("label_normalized", F.lower(F.trim(F.col("label"))))
        df = df.filter(F.col("label_normalized").isin("ham", "spam"))
        df = df.withColumn("label_index", F.when(F.col("label_normalized") == "spam", 1.0).otherwise(0.0))

        total = df.count()
        if total < 10:
            raise ValueError(f"Données insuffisantes : {total}")
        print(f"Messages valides : {total}")
        df.groupBy("label_normalized").count().show()

        print("2. Séparation entraînement / test...")
        train_df, test_df = df.randomSplit([1.0 - args.test_ratio, args.test_ratio], seed=args.seed)
        n_train, n_test = train_df.count(), test_df.count()
        if n_train == 0 or n_test == 0:
            raise ValueError("Séparation train/test impossible.")
        print(f"Entraînement : {n_train} | Test : {n_test}")

        print(f"3. Pipeline TF-IDF + {args.algo}...")
        stages = build_feature_pipeline().getStages() + [build_classifier(args.algo)]
        pipeline = Pipeline(stages=stages)

        print("4. Entraînement...")
        model = pipeline.fit(train_df)

        print("5. Évaluation sur le jeu de test...")
        predictions = model.transform(test_df).cache()

        c = predictions.agg(
            F.sum(F.when((F.col("label_index") == 1.0) & (F.col("prediction") == 1.0), 1).otherwise(0)).alias("tp"),
            F.sum(F.when((F.col("label_index") == 0.0) & (F.col("prediction") == 1.0), 1).otherwise(0)).alias("fp"),
            F.sum(F.when((F.col("label_index") == 1.0) & (F.col("prediction") == 0.0), 1).otherwise(0)).alias("fn"),
            F.sum(F.when(F.col("label_index") == F.col("prediction"), 1).otherwise(0)).alias("correct"),
        ).first()
        tp, fp, fn, correct = (int(c[k] or 0) for k in ("tp", "fp", "fn", "correct"))

        accuracy = correct / n_test
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        auc = BinaryClassificationEvaluator(
            labelCol="label_index", rawPredictionCol="probability", metricName="areaUnderROC"
        ).evaluate(predictions)

        print("\n========== RÉSULTATS ==========")
        print(f"Algo           : {args.algo}")
        print(f"Accuracy       : {accuracy:.4f}")
        print(f"Precision spam : {precision:.4f}")
        print(f"Recall spam    : {recall:.4f}")
        print(f"F1 spam        : {f1:.4f}")
        print(f"AUC            : {auc:.4f}")
        print(f"TP={tp} | FP={fp} | FN={fn}")
        print("===============================\n")
        predictions.groupBy("label_index", "prediction").count().orderBy("label_index", "prediction").show()

        output_path = config.s3a("models", "spam", run_id)
        print(f"6. Sauvegarde du modèle : {output_path}")
        model.write().overwrite().save(output_path)

        print("7. Enregistrement des métriques (gold_model_metrics)...")
        created_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        metrics = spark.createDataFrame(
            [(run_id, version, args.algo, created_at, n_train, n_test,
              accuracy, precision, recall, f1, auc, False)],
            METRICS_SCHEMA,
        )
        upsert(metrics, "gold_model_metrics")
        print(f"Terminé : run_id = {run_id}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
