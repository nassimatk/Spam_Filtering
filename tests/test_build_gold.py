"""Tests de build_gold.py (propriétaire : E3) : avec données, sans données, premier lancement.

Spark local uniquement : Hudi, MinIO et PostgreSQL sont remplacés par des simulacres (mock).

Lancement (depuis la racine du projet, PowerShell) :
    docker compose stop spark-stream-bronze spark-stream-classify producer
    docker compose cp tests/test_build_gold.py spark-client:/tmp/test_build_gold.py
    docker compose exec spark-client /opt/spark/bin/spark-submit --master local[1] --driver-memory 512m /tmp/test_build_gold.py
"""

import sys
import unittest
from pathlib import Path
from unittest import mock

# Racine du dépôt, ou /opt/app dans le conteneur spark-client
ROOT = Path(__file__).resolve().parents[1]
for candidate in (ROOT, ROOT / "spark" / "jobs", Path("/opt/app"), Path("/opt/app/jobs")):
    if candidate.exists() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))

import build_gold  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

DAY = "2026-10-15"
OTHER_DAY = "2026-10-16"
EMPTY_DAY = "2026-12-04"  # aucun message ce jour-là (les données de démo datent d'octobre 2026)
SCORED = [(DAY, "A", 1), (DAY, "A", 1), (DAY, "A", 0), (DAY, "B", 0), (OTHER_DAY, "A", 1)]
GOLD_COLUMNS = ["event_date", "sender", "nb_messages", "nb_spam", "taux_spam", "computed_at"]

class BuildGoldTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("tests_build_gold")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    # ---- utilitaires -------------------------------------------------
    def scored_df(self):
        return self.spark.createDataFrame(SCORED, "event_date string, sender string, prediction int")

    def run_job(self, argv, existing, tables=None):
        """Lance run() avec un faux lac. `existing` : tables Hudi présentes ; lire une table absente échoue."""
        frames = {"messages_scored": self.scored_df(), **(tables or {})}

        def fake_exists(spark, table):
            return table in existing

        def fake_read(spark, table):
            if table not in existing:
                raise FileNotFoundError(f"No such file or directory: s3a://gold/{table}")
            return frames[table]

        with mock.patch.object(build_gold, "hudi_table_exists", side_effect=fake_exists), \
                mock.patch.object(build_gold, "read_snapshot", side_effect=fake_read), \
                mock.patch.object(build_gold, "upsert") as upsert, \
                mock.patch.object(build_gold, "export_to_postgres") as export, \
                mock.patch.object(build_gold, "show_top_senders"):
            code = build_gold.run(self.spark, build_gold.parse_args(argv))
        return code, upsert, export

    @staticmethod
    def stable_rows(df):
        """Lignes sans computed_at (qui change à chaque calcul), pour comparer deux exécutions."""
        return sorted(tuple(r)[:5] for r in df.collect())

    # ---- compute_gold ------------------------------------------------
    def test_compute_gold_avec_donnees(self):
        rows = {(r.event_date, r.sender): r for r in build_gold.compute_gold(self.scored_df(), DAY).collect()}
        self.assertEqual(set(rows), {(DAY, "A"), (DAY, "B")})
        a = rows[(DAY, "A")]
        self.assertEqual((a.nb_messages, a.nb_spam), (3, 2))
        self.assertAlmostEqual(a.taux_spam, 0.6667, places=4)
        self.assertEqual(rows[(DAY, "B")].nb_spam, 0)

    def test_compute_gold_sans_date_prend_tous_les_jours(self):
        self.assertEqual(build_gold.compute_gold(self.scored_df()).count(), 3)

    def test_compute_gold_journee_vide(self):
        gold = build_gold.compute_gold(self.scored_df(), EMPTY_DAY)
        self.assertEqual(gold.count(), 0)
        self.assertEqual(gold.columns, GOLD_COLUMNS)

    def test_compute_gold_est_deterministe(self):
        first = self.stable_rows(build_gold.compute_gold(self.scored_df(), DAY))
        second = self.stable_rows(build_gold.compute_gold(self.scored_df(), DAY))
        self.assertEqual(first, second)

    def test_describe_available_dates(self):
        self.assertIn(DAY, build_gold.describe_available_dates(self.scored_df()))
        self.assertIn(OTHER_DAY, build_gold.describe_available_dates(self.scored_df()))
        empty = self.spark.createDataFrame([], "event_date string, sender string, prediction int")
        self.assertIn("vide", build_gold.describe_available_dates(empty))

    # ---- run : avec données ------------------------------------------
    def test_avec_donnees_premier_lancement(self):
        code, upsert, export = self.run_job(["--date", DAY], existing={"messages_scored"})
        self.assertEqual(code, 0)
        upsert.assert_called_once()
        self.assertEqual(upsert.call_args[0][1], "gold_spam_daily_sender")
        self.assertEqual(upsert.call_args[0][0].count(), 2)
        export.assert_not_called()

    def test_deux_lancements_donnent_les_memes_lignes(self):
        _, upsert_1, _ = self.run_job(["--date", DAY], existing={"messages_scored"})
        _, upsert_2, _ = self.run_job(["--date", DAY], existing={"messages_scored"})
        self.assertEqual(self.stable_rows(upsert_1.call_args[0][0]), self.stable_rows(upsert_2.call_args[0][0]))

    # ---- run : sans données (le cas du bug) ---------------------------
    def test_journee_vide_au_premier_lancement_ne_plante_pas(self):
        code, upsert, export = self.run_job(["--date", EMPTY_DAY], existing={"messages_scored"})
        self.assertEqual(code, 0)
        upsert.assert_not_called()
        export.assert_not_called()

    def test_journee_vide_avec_export_cree_des_tables_vides(self):
        code, upsert, export = self.run_job(["--date", EMPTY_DAY, "--export"], existing={"messages_scored"})
        self.assertEqual(code, 0)
        upsert.assert_not_called()
        self.assertEqual([c[0][1] for c in export.call_args_list], ["gold_spam_daily_sender", "gold_model_metrics"])
        gold_export, metrics_export = (c[0][0] for c in export.call_args_list)
        self.assertEqual(gold_export.count(), 0)
        self.assertEqual(gold_export.columns, GOLD_COLUMNS)
        self.assertEqual(metrics_export.count(), 0)
        self.assertIn("is_promoted", metrics_export.columns)

    def test_journee_vide_avec_fail_on_empty(self):
        code, upsert, export = self.run_job(
            ["--date", EMPTY_DAY, "--export", "--fail-on-empty"], existing={"messages_scored"}
        )
        self.assertEqual(code, 3)
        upsert.assert_not_called()
        export.assert_not_called()

    # ---- run : entrée absente ----------------------------------------
    def test_messages_scored_absent_est_une_erreur(self):
        code, upsert, export = self.run_job(["--date", DAY, "--export"], existing=set())
        self.assertEqual(code, 2)
        upsert.assert_not_called()
        export.assert_not_called()

    # ---- run : export avec Gold existant -----------------------------
    def test_export_avec_gold_existant_retire_les_colonnes_hoodie(self):
        gold = self.spark.createDataFrame(
            [("20261205", DAY, "A", 3, 2, 0.6667)],
            "_hoodie_commit_time string, event_date string, sender string, "
            "nb_messages long, nb_spam long, taux_spam double",
        )
        metrics = self.spark.createDataFrame([("20261205", "run1")], "_hoodie_commit_time string, run_id string")
        existing = {"messages_scored", "gold_spam_daily_sender", "gold_model_metrics"}
        code, upsert, export = self.run_job(
            ["--date", DAY, "--export"],
            existing=existing,
            tables={"gold_spam_daily_sender": gold, "gold_model_metrics": metrics},
        )
        self.assertEqual(code, 0)
        upsert.assert_called_once()
        self.assertEqual(export.call_count, 2)
        for call in export.call_args_list:
            self.assertFalse([c for c in call[0][0].columns if c.startswith("_hoodie")])

    # ---- arguments ----------------------------------------------------
    def test_date_invalide_est_refusee(self):
        for bad in ("04/12/2026", "2026-13-01", "demain"):
            with self.assertRaises(SystemExit):
                build_gold.parse_args(["--date", bad])
        self.assertEqual(build_gold.parse_args(["--date", EMPTY_DAY]).date, EMPTY_DAY)

if __name__ == "__main__":
    unittest.main(verbosity=2)