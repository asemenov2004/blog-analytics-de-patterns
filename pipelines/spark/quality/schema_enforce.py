"""Schema Compatibility Enforcer, неявный режим (гл. 9, с. 320, примеры 9.14–9.15): Delta сверяет схему при записи.

На копии витрины (1000 строк) пробуются изменения, которые встречаются в нашем потоке визитов:
  extra_column      лишняя колонка ad_id (как в примере 9.15)            → запись отклонена;
  extra_with_merge  та же колонка с mergeSchema                          → схема расширена, это эволюция;
  type_change       user_id строкой (как в версии u-123 из битых записей) → отклонено даже с mergeSchema;
  rename            article_id → content_id (изменение схемы v3)         → отклонено: content_id неизвестна;
  missing_column    без колонки device_type (схема v1)                   → записано, пропуск = NULL.
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--source", default=f"{LAKE}/gold/visits_enriched")
p.add_argument("--table", default=f"{LAKE}/quality/schema_demo")
args = p.parse_args()

spark = spark_session("schema_enforce")
base = spark.read.format("delta").load(args.source).where("date = '2026-12-17'").limit(1000) \
    .drop("category", "blog_name", "country", "user_version_from").cache()
base.count()
dst = f"{args.table}_{int(time.time())}"
base.write.format("delta").save(dst)

cases = [
    ("extra_column", base.withColumn("ad_id", F.lit(7)), {}),
    ("extra_with_merge", base.withColumn("ad_id", F.lit(7)), {"mergeSchema": "true"}),
    ("type_change", base.withColumn("user_id", F.concat(F.lit("u-"), F.col("user_id"))), {"mergeSchema": "true"}),
    ("rename", base.withColumnRenamed("article_id", "content_id"), {}),
    ("missing_column", base.drop("device_type"), {}),
]
out = []
for name, df, opts in cases:
    before = DeltaTable.forPath(spark, dst).history(1).first()["version"]
    try:
        df.write.format("delta").mode("append").options(**opts).save(dst)
        outcome, error = "записано", None
    except Exception as e:  # noqa: BLE001 - ожидаемый отказ
        outcome = "отклонено"
        msg = str(e)
        error = next((c for c in ("DELTA_METADATA_MISMATCH", "DELTA_FAILED_TO_MERGE_FIELDS",
                                  "_LEGACY_ERROR_TEMP_DELTA_0007", "A schema mismatch detected")
                      if c in msg), msg.splitlines()[0][:160])
    after = DeltaTable.forPath(spark, dst).history(1).first()["version"]
    out.append({"case": name, "options": opts, "outcome": outcome, "error": error,
                "version_before": before, "version_after": after,
                "columns": len(spark.read.format("delta").load(dst).columns)})
emit({"pattern": "schema_compatibility_delta", "table": dst.rsplit("/", 1)[1], "cases": out,
      "final_columns": spark.read.format("delta").load(dst).columns})
