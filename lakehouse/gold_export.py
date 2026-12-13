"""Copie du Gold vers PostgreSQL pour Superset.

Le Gold de reference reste dans Hudi.
PostgreSQL est utilise pour le dashboard.
Proprietaire : E2.
"""

from pyspark.sql import functions as F

from lakehouse import config


def export_to_postgres(df, table, mode="overwrite"):
    """Exporte les donnees Gold vers PostgreSQL."""

    # Supprimer les colonnes techniques Hudi
    df = df.drop(
        *[c for c in df.columns if c.startswith("_hoodie")]
    )

    # Corriger le type event_date pour PostgreSQL
    if table == "gold_spam_daily_sender":

        if "event_date" not in df.columns:
            raise ValueError(
                "La colonne event_date est absente"
            )

        df = df.withColumn(
            "event_date",
            F.to_date(
                F.col("event_date"),
                "yyyy-MM-dd"
            )
        )

        # Verifier les dates invalides
        invalid_dates = df.filter(
            F.col("event_date").isNull()
        ).count()

        if invalid_dates > 0:
            raise ValueError(
                f"{invalid_dates} dates invalides"
            )

    
    # Corriger le type created_at pour les metriques ML
    if table == "gold_model_metrics":

        if "created_at" not in df.columns:
            raise ValueError(
                "La colonne created_at est absente"
            )

        df = df.withColumn(
            "created_at",
            F.to_timestamp(
                F.col("created_at"),
                "yyyy-MM-dd HH:mm:ss"
            )
        )

        invalid_timestamps = df.filter(
            F.col("created_at").isNull()
        ).count()

        if invalid_timestamps > 0:
            raise ValueError(
                f"{invalid_timestamps} timestamps invalides"
            )


    writer = (
        df.write.format("jdbc")
        .option("url", config.JDBC_URL)
        .option("dbtable", table)
        .option("user", config.POSTGRES_USER)
        .option("password", config.POSTGRES_PASSWORD)
        .option("driver", "org.postgresql.Driver")
    )

    if mode == "overwrite":
        writer = writer.option("truncate", "true")

    writer.mode(mode).save()

    print(
        f"[export] table PostgreSQL {table} ({mode})",
        flush=True
    )
