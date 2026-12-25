"""Static Joiner (гл. 5, с. 144) + Metadata Decorator для пакета (с. 158): обогащение визитов за сутки.

Визиты дня из landing соединяются:
  с dim_articles  по article_id, left join, справочник маленький → broadcast (без перемешивания визитов);
  с users_scd2    по user_id и времени визита (пример 5.1): версия, действовавшая в event_time.
                  --users-mode current берёт текущую версию (is_current) - так делать не надо,
                  режим нужен для сравнения: повтор после изменений справочника даёт другой результат.
Запись: Delta gold/visits_enriched, перезапись партиции дня (replaceWhere), в коммит пишется
userMetadata с версией задания и временем запуска - метаданные лежат рядом с данными, а не в них.
--truth сверяет висячие ссылки с журналом генератора (defects.jsonl) по event_id.
"""
import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, LANDING, emit, executed_plan, list_files, measured, spark_session  # noqa: E402

JOB_VERSION = "lab04-1.0"
SCHEMA = ("event_id STRING, event_time TIMESTAMP, user_id BIGINT, article_id INT, blog_id INT, "
          "event_type STRING, ip STRING, user_agent STRING, referrer STRING, device_type STRING, "
          "schema_version INT")

p = argparse.ArgumentParser()
p.add_argument("--date", required=True)
p.add_argument("--users-mode", choices=["scd2", "current"], default="scd2")
p.add_argument("--run-id", default="manual")
p.add_argument("--truth", help="s3a://truth/runs/<run>/defects.jsonl")
p.add_argument("--output", default=f"{LAKE}/gold/visits_enriched")
p.add_argument("--articles", default=f"{LAKE}/silver/dim_articles")
p.add_argument("--users", default=f"{LAKE}/silver/users_scd2")
args = p.parse_args()

spark = spark_session("enrich_visits")
src = f"{LANDING}/visits/date={args.date}/"
input_bytes = sum(s for path, s in list_files(spark, src) if path.endswith(".jsonl"))
visits = spark.read.schema(SCHEMA).json(src)

articles = spark.read.format("delta").load(args.articles).select("article_id", "category", "blog_name")
users = spark.read.format("delta").load(args.users)
if args.users_mode == "current":
    users = users.where("is_current")
    user_cond = F.col("v.user_id") == F.col("u.user_id")
else:
    user_cond = ((F.col("v.user_id") == F.col("u.user_id"))
                 & (F.col("v.event_time") >= F.col("u.valid_from")) & (F.col("v.event_time") < F.col("u.valid_to")))

enriched = (visits.alias("v")
            .join(F.broadcast(articles).alias("a"), "article_id", "left")
            .join(users.alias("u"), user_cond, "left")
            .select("v.*", "a.category", "a.blog_name", F.col("u.country"),
                    F.col("u.valid_from").alias("user_version_from"))
            .withColumn("date", F.lit(args.date)))

meta = {"job_version": JOB_VERSION, "run_id": args.run_id, "users_mode": args.users_mode,
        "loaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
writer = (enriched.write.format("delta").mode("overwrite").partitionBy("date")
          .option("replaceWhere", f"date = '{args.date}'").option("userMetadata", json.dumps(meta)))
m = measured(spark, lambda: writer.save(args.output))

out = spark.read.format("delta").load(args.output).where(F.col("date") == args.date).cache()
plan = executed_plan(enriched)
stats = out.agg(F.count("*").alias("rows"),
                F.sum(F.col("category").isNull().cast("int")).alias("no_article"),
                F.sum(F.col("country").isNull().cast("int")).alias("no_user"),
                F.countDistinct("event_id").alias("distinct_events")).first().asDict()
# отпечаток результата: страна каждого визита (для сравнения повторов)
pairs = out.select(F.sha2(F.concat_ws("|", "event_id", F.coalesce("country", F.lit("-"))), 256).alias("h"))
fingerprint = hashlib.sha256("".join(sorted(r.h for r in pairs.collect())).encode()).hexdigest()[:16]
by_country = {r["country"] or "null": r["count"] for r in out.groupBy("country").count().collect()}
res = {"pattern": "static_joiner", "date": args.date, "users_mode": args.users_mode, "input_bytes": input_bytes,
       **stats, "fingerprint": fingerprint,
       "top_countries": dict(sorted(by_country.items(), key=lambda kv: -kv[1])[:5]),
       "broadcast_join": "BroadcastHashJoin" in plan, "write_s": m["seconds"],
       "shuffle_write_bytes": m["shuffleWriteBytes"],
       "delta_version": DeltaTable.forPath(spark, args.output).history(1).first()["version"],
       "user_metadata": json.loads(DeltaTable.forPath(spark, args.output).history(1).first()["userMetadata"])}
if args.truth:
    truth = spark.read.json(args.truth).where(F.array_contains("defects", "orphan_article")).select("event_id")
    orphan_ids = out.where(F.col("category").isNull()).select("event_id")
    res["truth_orphans_in_day"] = truth.join(out.select("event_id"), "event_id").count()
    res["orphans_not_in_truth"] = orphan_ids.join(truth, "event_id", "left_anti").count()
    res["truth_orphans_matched"] = truth.join(out.where(F.col("category").isNotNull()), "event_id").count()
emit(res)
