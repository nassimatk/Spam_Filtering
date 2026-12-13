from build_gold import export_gold, hudi_table_exists

from lakehouse.spark_conf import get_spark

spark = get_spark("e4_diagnostic_export")

try:
    for table in ("gold_spam_daily_sender", "gold_model_metrics"):
        print(f"[diagnostic] {table} existe dans Hudi : {hudi_table_exists(spark, table)}", flush=True)

    print("[diagnostic] début export PostgreSQL", flush=True)
    export_gold(spark)
    print("[diagnostic] export terminé", flush=True)
finally:
    spark.stop()
