"""Начальный снимок users для лабы 3: Postgres → Delta bronze/users_snapshot (полная перезапись).

Debezium в лабе 1 стартовал без снимка существующих строк, поэтому в CDC есть только изменения.
Слияние стартует с этого снимка, а изменения берёт с момента snapshot_ts.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, jdbc_options, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--output", default=f"{LAKE}/bronze/users_snapshot")
args = p.parse_args()

spark = spark_session("users_snapshot")
# время снимка берём у самой базы в том же запросе, что и строки
users = (spark.read.format("jdbc").options(**jdbc_options())
         .option("query", "SELECT user_id, email, first_name, last_name, country::text AS country, "
                          "now() AS snapshot_ts FROM users").load()
         .withColumn("country", F.trim("country")))
users.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(args.output)
r = spark.read.format("delta").load(args.output).agg(F.count("*").alias("n"), F.max("snapshot_ts").alias("ts")).first()
emit({"pattern": "users_snapshot", "rows": r["n"], "snapshot_ts": r["ts"].isoformat()})
