"""Tests de features.py et de unescape_html (propriétaire : E3).

Aucune dépendance à Kafka, MinIO ou Hudi : une SparkSession locale suffit.

Lancement (depuis la racine du projet, PowerShell) :
    docker compose stop spark-stream-bronze spark-stream-classify producer
    docker compose cp tests/test_features.py spark-client:/tmp/test_features.py
    docker compose exec spark-client /opt/spark/bin/spark-submit --master local[1] --driver-memory 512m /tmp/test_features.py
"""


import sys
import unittest
from pathlib import Path

# Racine du dépôt, ou /opt/app dans le conteneur spark-client
ROOT = Path(__file__).resolve().parents[1]

for candidate in (
    ROOT,
    ROOT / "spark" / "jobs",
    Path("/opt/app"),
    Path("/opt/app/jobs"),
):
    if candidate.exists() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))


from bronze_to_silver import unescape_html  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from features import build_feature_pipeline, clean_text  # noqa: E402

NUM_FEATURES = 64

NUM_FEATURES = 64


class FeaturesTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("tests_features")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
        docs = [("FREE prize a",), ("this is the free prize",), ("see you later",)]
        df = cls.spark.createDataFrame(docs, "body string")
        model = build_feature_pipeline(NUM_FEATURES).fit(df)
        cls.rows = {r.body: r for r in model.transform(df).collect()}

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    # ---- clean_text -------------------------------------------------
    def test_clean_text_trim_et_valeurs_nulles(self):
        df = self.spark.createDataFrame([("  hello  ",), (None,)], "body string")
        bodies = [r.body for r in clean_text(df).collect()]
        self.assertCountEqual(bodies, ["hello", ""])

    def test_clean_text_exige_la_colonne_body(self):
        df = self.spark.createDataFrame([("x",)], "text string")
        with self.assertRaises(ValueError):
            clean_text(df)

    def test_clean_text_ne_touche_pas_aux_autres_colonnes(self):
        df = self.spark.createDataFrame([("  a ", "spam")], "body string, label string")
        out = clean_text(df)
        self.assertEqual(out.columns, ["body", "label"])
        self.assertEqual(out.first().label, "spam")

    # ---- unescape_html (Silver) --------------------------------------
    def test_unescape_html_decode_les_entites(self):
        df = self.spark.createDataFrame([("a &lt;#&gt; b",), ("AT&amp;T",), ("&amp;lt;",)], "body string")
        out = [r.b for r in df.select(unescape_html(F.col("body")).alias("b")).collect()]
        # &amp; est décodé en dernier : "&amp;lt;" devient "&lt;" et non "<"
        self.assertCountEqual(out, ["a <#> b", "AT&T", "&lt;"])

    # ---- pipeline TF-IDF ---------------------------------------------
    def test_pipeline_etapes_dans_le_bon_ordre(self):
        names = [type(s).__name__ for s in build_feature_pipeline(NUM_FEATURES).getStages()]
        self.assertEqual(names, ["RegexTokenizer", "StopWordsRemover", "HashingTF", "IDF"])

    def test_pipeline_refuse_un_nombre_de_features_invalide(self):
        for bad in (0, -5):
            with self.assertRaises(ValueError):
                build_feature_pipeline(bad)

    def test_tokens_en_minuscules_et_longueur_minimale(self):
        tokens = self.rows["FREE prize a"].tokens
        self.assertIn("free", tokens)
        self.assertNotIn("FREE", tokens)
        self.assertNotIn("a", tokens)  # minTokenLength = 2

    def test_mots_vides_retires(self):
        filtered = self.rows["this is the free prize"].filtered_tokens
        self.assertIn("free", filtered)
        self.assertIn("prize", filtered)
        for stop_word in ("this", "is", "the"):
            self.assertNotIn(stop_word, filtered)

    def test_vecteur_features_a_la_bonne_taille(self):
        for row in self.rows.values():
            self.assertEqual(row.features.size, NUM_FEATURES)


if __name__ == "__main__":
    unittest.main(verbosity=2)
