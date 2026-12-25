"""Замер лабы 4: обогащение и агрегация в зависимости от объёма (таблицы silver лабы 3, 24–384 часа).

  --mode broadcast  Static Joiner: справочники статей и пользователей (SCD2, версия на момент визита)
                    рассылаются на все задачи, большая таблица визитов не перемешивается;
  --mode shuffle    то же соединение с запретом broadcast: обе стороны перемешиваются по ключу (SortMergeJoin);
  --mode cube       Distributed Aggregator: куб дата × страна × категория × тип события
                    поверх обогащения broadcast.
Один запуск = один размер и один режим, чтобы пик памяти контейнера относился к одному замеру.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, executed_plan, measured, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--hours", type=int, required=True)
p.add_argument("--mode", choices=["broadcast", "shuffle", "cube"], required=True)
p.add_argument("--table", default=f"{LAKE}/bench03/silver_{{h}}h")
p.add_argument("--articles", default=f"{LAKE}/silver/dim_articles")
p.add_argument("--users", default=f"{LAKE}/silver/users_scd2")
args = p.parse_args()

spark = spark_session(f"bench_static_{args.mode}")
if args.mode == "shuffle":
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
path = args.table.format(h=args.hours)
detail = DeltaTable.forPath(spark, path).detail().first()
visits = spark.read.format("delta").load(path)
articles = spark.read.format("delta").load(args.articles).select("article_id", "category")
users = spark.read.format("delta").load(args.users)
hint = F.broadcast if args.mode != "shuffle" else (lambda df: df)
enriched = (visits.alias("v")
            .join(hint(articles).alias("a"), "article_id", "left")
            .join(hint(users).alias("u"), (F.col("v.user_id") == F.col("u.user_id"))
                  & (F.col("v.event_time") >= F.col("u.valid_from"))
                  & (F.col("v.event_time") < F.col("u.valid_to")), "left")
            .select("v.event_id", "v.event_time", "v.event_type", "v.date", "a.category", "u.country"))
df = enriched if args.mode != "cube" else \
    enriched.groupBy("date", "country", "category", "event_type").agg(F.count("*").alias("visits"))
m = measured(spark, lambda: df.write.format("noop").mode("overwrite").save())
plan = executed_plan(df)
emit({"bench": "static", "mode": args.mode, "hours": args.hours, "rows": visits.count(),
      "table_bytes": detail["sizeInBytes"], "files": detail["numFiles"], "seconds": m["seconds"],
      "input_bytes": m["inputBytes"], "shuffle_write_bytes": m["shuffleWriteBytes"],
      "broadcast_join": "BroadcastHashJoin" in plan, "sort_merge_join": "SortMergeJoin" in plan})
