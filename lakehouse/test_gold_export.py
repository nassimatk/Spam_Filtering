"""Test d'intégration E2 : Hudi (Gold) -> PostgreSQL (base warehouse), pour Superset.

  docker compose exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
      /opt/app/lakehouse/test_gold_export.py

Vérifie : (1) clé composite Hudi (event_date,sender) : un doublon de clé = une seule ligne ;
(2) la copie dans PostgreSQL contient les mêmes lignes ; (3) aucune colonne technique _hoodie_* n'est exportée.
Sortie en erreur (code 1) si un test échoue.
"""

import sys

from lakehouse import config
from lakehouse.gold_export import export_to_postgres
from lakehouse.hudi_writer import read_snapshot, upsert
from lakehouse.spark_conf import get_spark
from lakehouse.tables import HudiTable

TEST_TABLE = HudiTable("_test_gold", "gold", "event_date,sender", "computed_at", "event_date")
PG_TABLE = "_test_gold_export"
SCHEMA = "event_date string, sender string, spam_count int, computed_at string"


def check(name, ok, detail=""):
    print(f"[{'OK' if ok else 'KO'}] {name} {detail}")
    return ok


def main():
    spark = get_spark("test_gold_export")
    results = []

    # 1. Gold Hudi avec clé composite : (d1,s1) écrit deux fois => une seule ligne, valeur la plus récente
    upsert(spark.createDataFrame([("2026-11-20", "s1", 1, "2026-11-20 10:00:00")], SCHEMA), TEST_TABLE)
    upsert(
        spark.createDataFrame(
            [("2026-11-20", "s1", 5, "2026-11-20 11:00:00"), ("2026-11-20", "s2", 2, "2026-11-20 11:00:00")], SCHEMA
        ),
        TEST_TABLE,
    )
    gold = read_snapshot(spark, TEST_TABLE)
    n_gold = gold.count()
    results.append(
        check("Gold Hudi : clé composite => 2 lignes (s1 mis à jour, s2)", n_gold == 2, f"({n_gold} lignes)")
    )
    s1 = gold.filter("sender = 's1'").collect()
    results.append(check("Gold Hudi : s1 a la valeur la plus récente", len(s1) == 1 and s1[0]["spam_count"] == 5))

    # 2. Export vers PostgreSQL : on passe le Gold tel quel (avec _hoodie_*), c'est export_to_postgres qui les retire
    export_to_postgres(gold, PG_TABLE)
    back = (
        spark.read.format("jdbc")
        .option("url", config.JDBC_URL)
        .option("dbtable", PG_TABLE)
        .option("user", config.POSTGRES_USER)
        .option("password", config.POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )
    n_pg = back.count()
    results.append(check("PostgreSQL : même nombre de lignes que le Gold", n_pg == n_gold, f"({n_pg} lignes)"))
    parasites = [c for c in back.columns if c.startswith("_hoodie")]
    results.append(check("PostgreSQL : pas de colonne _hoodie_*", not parasites, str(parasites) if parasites else ""))

    spark.stop()
    print("TOUS LES TESTS OK" if all(results) else "ECHEC : voir les [KO] ci-dessus")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())