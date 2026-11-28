"""Почасовая витрина визитов — нагрузка для интеграторов запоздалых данных (гл. 3, с. 83–95).

--hour: час времени события; --cutoff: «момент запуска» — учитываются только записи, доставленные
(kafka_ts) раньше него. Так бэкфилл воспроизводит то, что конвейер знал бы, работая в реальном времени.
Без --with-late — обычная обработка текущего часа (только своевременные визиты).
С --with-late — интеграция: своевременные ∪ опоздавшие, без повторов по event_id.
Результат часа заменяется целиком (replaceWhere), повторный запуск ничего не задваивает.
"""
import argparse
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--table", required=True, choices=["static", "dynamic"])
p.add_argument("--hour", required=True, help="начало часа, ISO 8601")
p.add_argument("--cutoff", required=True, help="учитывать записи, доставленные до этого момента")
p.add_argument("--with-late", action="store_true")
p.add_argument("--base", default=f"{LAKE}/errors")
args = p.parse_args()

hour = datetime.fromisoformat(args.hour)
date_s, hour_s = f"{hour:%Y-%m-%d}", f"{hour:%H}"
spark = spark_session(f"hourly_stats_{args.table}")


def part(name: str):
    return (spark.read.format("delta").load(f"{args.base}/{name}")
            .where((F.col("event_date") == date_s) & (F.col("event_hour") == hour_s))
            .where(F.col("kafka_ts") < F.lit(args.cutoff).cast("timestamp"))
            .select("event_id", "user_id"))


rows = part("visits_clean")
if args.with_late:
    rows = rows.unionByName(part("visits_late")).dropDuplicates(["event_id"])
stats = (rows.agg(F.count("*").alias("visits"), F.countDistinct("user_id").alias("unique_users"))
         .withColumn("event_hour", F.lit(f"{date_s} {hour_s}:00:00").cast("timestamp"))
         .withColumn("mode", F.lit("integrated" if args.with_late else "current"))
         .withColumn("cutoff", F.lit(args.cutoff).cast("timestamp"))
         .withColumn("computed_at", F.current_timestamp()))
target = f"{args.base}/gold_visits_hourly_{args.table}"
(stats.write.format("delta").mode("overwrite")
 .option("replaceWhere", f"event_hour = '{date_s} {hour_s}:00:00'").save(target))
r = stats.first()
emit({"pattern": "hourly_stats", "table": args.table, "hour": f"{date_s}T{hour_s}", "mode": r["mode"],
      "cutoff": args.cutoff, "visits": r["visits"]})
