"""Data Overwrite (гл. 4, с. 112) и Transactional Writer (с. 133): час визитов → silver.

Одна часовая партиция landing/visits/date=/hour= разбирается и пишется в Delta silver/visits.
  --mode overwrite  перезапись только своей партиции (replaceWhere): повтор часа даёт тот же результат;
  --mode append     наивная дозапись для сравнения: каждый повтор добавляет копию часа.
Агрегат часа по статьям кладётся обычными CSV-файлами в staging в режиме overwrite (пример 4.5):
его забирает DAG visits_dwh_hourly и грузит в Postgres.
--fail-task роняет одну задачу записи в Delta: остальные задачи свои файлы уже записали, но коммита
в _delta_log нет, и читатель их не видит (Transactional Writer на уровне задания).
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, LANDING, STAGING, emit, list_files, spark_session, timer  # noqa: E402

SCHEMA = ("event_id STRING, event_time TIMESTAMP, user_id BIGINT, article_id INT, blog_id INT, "
          "event_type STRING, ip STRING, user_agent STRING, referrer STRING, schema_version INT")

p = argparse.ArgumentParser()
p.add_argument("--date", required=True)
p.add_argument("--hour", required=True)
p.add_argument("--mode", choices=["overwrite", "append"], default="overwrite")
p.add_argument("--fail-task", action="store_true", help="уронить одну задачу записи в Delta")
p.add_argument("--output", default=f"{LAKE}/silver/visits")
p.add_argument("--staging", default=f"{STAGING}/lab03/article_hourly")
args = p.parse_args()
hour = f"{int(args.hour):02d}"
part = f"date = '{args.date}' AND hour = '{hour}'"

spark = spark_session("visits_silver")
src = f"{LANDING}/visits/date={args.date}/hour={hour}/"
input_bytes = sum(size for path, size in list_files(spark, src) if path.endswith(".jsonl"))
t: dict = {}

visits = (spark.read.schema(SCHEMA).json(src)
          .withColumn("date", F.lit(args.date))
          .withColumn("hour", F.lit(hour)))
if args.fail_task:
    # 4 задачи записи, последняя падает: Spark в local-режиме задачу не повторяет, задание обрывается
    visits = (visits.repartition(4)
              .withColumn("event_id", F.when(F.spark_partition_id() == 3,
                                             F.raise_error(F.lit("сбой задачи записи (--fail-task)")))
                          .otherwise(F.col("event_id"))))

before = DeltaTable.forPath(spark, args.output).history(1).first()["version"] \
    if DeltaTable.isDeltaTable(spark, args.output) else None
writer = visits.write.format("delta").partitionBy("date", "hour")
failed = None
with timer(t, "write_silver_s"):
    try:
        if args.mode == "overwrite":
            writer.mode("overwrite").option("replaceWhere", part).save(args.output)
        else:
            writer.mode("append").save(args.output)
    except Exception as e:  # noqa: BLE001 — для демо транзакции фиксируем, что видно после сбоя
        msg = str(e)
        failed = "сбой задачи записи (--fail-task)" if "--fail-task" in msg else msg.splitlines()[0][:300]

table = DeltaTable.forPath(spark, args.output)
last = table.history(1).first()
silver = spark.read.format("delta").load(args.output)
in_log = {f.split("/")[-1] for f in silver.where(part).inputFiles()}
on_s3 = [path.split("/")[-1] for path, _ in list_files(spark, f"{args.output}/date={args.date}/hour={hour}")
         if path.endswith(".parquet")]
result = {"pattern": "data_overwrite" if not args.fail_task else "transactional_writer",
          "partition": f"date={args.date}/hour={hour}", "mode": args.mode, "input_bytes": input_bytes,
          "version_before": before, "version_after": last["version"], "operation": last["operation"],
          "silver_rows": silver.where(part).count(), "files_in_log": len(in_log),
          "parquet_on_s3": len(on_s3), "orphan_files": len(set(on_s3) - in_log), "failed": failed, **t}

if failed is None:
    # агрегат часа: обычные файлы без транзакций, перезапись каталога целиком (режим overwrite)
    agg = (silver.where(part).groupBy("article_id")
           .agg(F.count("*").alias("visits"), F.countDistinct("user_id").alias("users"))
           .withColumn("hour", F.lit(int(hour))))
    out = f"{args.staging}/date={args.date}/hour={hour}"
    with timer(t, "write_staging_s"):
        agg.select("article_id", "hour", "visits", "users").coalesce(1) \
            .write.mode("overwrite").option("header", "true").csv(out)
    result.update({"staging": out, "staging_rows": agg.count(), **t})
emit(result)
if failed:
    sys.exit(1)
