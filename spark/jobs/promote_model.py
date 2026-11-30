"""
Propriétaire : E3
Promotion du meilleur modèle vers s3a://models/spam/latest.

Règle : on promeut le modèle au meilleur F1 spam (départage : AUC).
Si un modèle est déjà promu, on ne le remplace que si le nouveau est meilleur.
"""

import argparse

from lakehouse import config
from lakehouse.hudi_writer import read_snapshot, upsert
from lakehouse.spark_conf import get_spark

COLS = [
    "run_id", "model_version", "algo", "created_at", "n_train", "n_test",
    "accuracy", "precision_spam", "recall_spam", "f1_spam", "auc", "is_promoted",
]

METRICS_SCHEMA = (
    "run_id string, model_version string, algo string, created_at string, "
    "n_train long, n_test long, accuracy double, precision_spam double, "
    "recall_spam double, f1_spam double, auc double, is_promoted boolean"
)


def parse_args():
    parser = argparse.ArgumentParser(description="Promouvoir le meilleur modèle vers latest")
    parser.add_argument("--run-id", default=None,
                        help="Forcer la promotion d'un run précis (ex. 20261129123810-nb)")
    parser.add_argument("--min-gain", type=float, default=0.0,
                        help="Gain minimal de F1 exigé pour remplacer le modèle promu")
    parser.add_argument("--dry-run", action="store_true",
                        help="Affiche la décision sans rien modifier")
    return parser.parse_args()


def score(row):
    """Clé de tri : F1 spam d'abord, puis AUC, puis le plus récent."""
    return (row["f1_spam"] or 0.0, row["auc"] or 0.0, row["created_at"] or "")


def copy_model(spark, run_id):
    """Copie s3a://models/spam/<run_id> vers s3a://models/spam/latest."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    Path = jvm.org.apache.hadoop.fs.Path

    src = Path(config.s3a("models", "spam", run_id))
    dst = Path(config.s3a("models", "spam", "latest"))
    src_fs = src.getFileSystem(conf)
    dst_fs = dst.getFileSystem(conf)

    if not src_fs.exists(src):
        raise FileNotFoundError(f"Modèle introuvable : {src}")
    if dst_fs.exists(dst):
        dst_fs.delete(dst, True)

    ok = jvm.org.apache.hadoop.fs.FileUtil.copy(src_fs, src, dst_fs, dst, False, conf)
    if not ok:
        raise RuntimeError("La copie vers latest a échoué")
    print(f"Modèle copié : {src} -> {dst}")


def main():
    args = parse_args()
    spark = get_spark("promote_model")

    try:
        rows = [r.asDict() for r in read_snapshot(spark, "gold_model_metrics").select(*COLS).collect()]
        if not rows:
            raise RuntimeError("gold_model_metrics est vide : lancer train_model.py d'abord.")

        promoted = [r for r in rows if r["is_promoted"]]
        current = max(promoted, key=score) if promoted else None

        # 1. Choix du candidat
        if args.run_id:
            matches = [r for r in rows if r["run_id"] == args.run_id]
            if not matches:
                raise ValueError(f"run_id inconnu : {args.run_id}")
            candidate = matches[0]
        else:
            candidate = max(rows, key=score)

        print(f"Candidat : {candidate['run_id']} (F1={candidate['f1_spam']:.4f}, AUC={candidate['auc']:.4f})")
        if current:
            print(f"Promu actuel : {current['run_id']} (F1={current['f1_spam']:.4f}, AUC={current['auc']:.4f})")
        else:
            print("Aucun modèle promu pour l'instant.")

        # 2. Décision
        if current and candidate["run_id"] == current["run_id"]:
            print("Décision : le modèle promu est déjà le meilleur. Rien à faire.")
            return
        if current and not args.run_id and candidate["f1_spam"] <= current["f1_spam"] + args.min_gain:
            print("Décision : le candidat n'est pas assez meilleur. On garde le modèle actuel.")
            return

        print(f"Décision : promotion de {candidate['run_id']}")
        if args.dry_run:
            print("(dry-run : aucune modification)")
            return

        # 3. Copie vers latest (avant de toucher aux métriques)
        copy_model(spark, candidate["run_id"])

        # 4. Mise à jour de is_promoted : un seul modèle promu à la fois
        changed = []
        for r in rows:
            should_be = r["run_id"] == candidate["run_id"]
            if r["is_promoted"] != should_be:
                r["is_promoted"] = should_be
                changed.append(tuple(r[c] for c in COLS))

        if changed:
            upsert(spark.createDataFrame(changed, METRICS_SCHEMA), "gold_model_metrics")

        print("Terminé : latest =", candidate["run_id"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
