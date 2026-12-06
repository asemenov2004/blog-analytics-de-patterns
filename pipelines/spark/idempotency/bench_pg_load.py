"""Замер лабы 3, подготовка: сутки визитов из landing → таблицы bench.visits_dYYYYMMDD в базе dwh.

Каждые сутки — своя таблица (раскладка Fast Metadata Cleaner). Монолитную таблицу bench.visits_all
из них собирает bench.py средствами самого Postgres.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import LANDING, emit, jdbc_options, spark_session  # noqa: E402

SCHEMA = ("event_id STRING, event_time TIMESTAMP, user_id BIGINT, article_id INT, blog_id INT, "
          "event_type STRING, ip STRING, user_agent STRING, referrer STRING, schema_version INT")
p = argparse.ArgumentParser()
p.add_argument("--days", nargs="+", required=True, help="YYYY-MM-DD")
args = p.parse_args()
spark = spark_session("bench_pg_load")
jdbc = jdbc_options()
jdbc["url"] = jdbc["url"].rsplit("/", 1)[0] + "/dwh"
out = {}
for day in args.days:
    df = spark.read.schema(SCHEMA).json(f"{LANDING}/visits/date={day}/").withColumn("day", F.lit(day).cast("date"))
    table = f"bench.visits_d{day.replace('-', '')}"
    (df.repartition(4).write.format("jdbc").options(**jdbc).option("dbtable", table)
     .option("batchsize", 20000).option("truncate", "true").mode("overwrite").save())
    out[table] = spark.read.format("jdbc").options(**jdbc).option("query", f"SELECT count(*) AS n FROM {table}") \
        .load().first()["n"]
    print(table, out[table], flush=True)
emit({"pattern": "bench_pg_load", "tables": out})
