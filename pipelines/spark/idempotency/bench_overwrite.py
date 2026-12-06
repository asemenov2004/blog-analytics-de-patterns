"""Замер лабы 3: сколько стоит перезапуск одного часа в silver в зависимости от размера таблицы.

Для каждого размера H (часов данных, начиная с 2026-12-01 00:00) строится Delta-таблица, затем час 00
перезаписывается тремя способами:
  replace_where  Data Overwrite: перезапись только партиции часа;
  merge          Merger по event_id (условие без партиции, как в простом upsert);
  full_rebuild   перезапись всей таблицы из всех H часов landing.
После каждого способа число строк в таблице сверяется с исходным (идемпотентность не нарушена).
"""
import argparse
import statistics
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, LANDING, emit, list_files, spark_session  # noqa: E402

SCHEMA = ("event_id STRING, event_time TIMESTAMP, user_id BIGINT, article_id INT, blog_id INT, "
          "event_type STRING, ip STRING, user_agent STRING, referrer STRING, schema_version INT")
p = argparse.ArgumentParser()
p.add_argument("--hours", type=int, nargs="+", default=[24, 48, 96, 192, 384])
p.add_argument("--repeats", type=int, default=2)
p.add_argument("--base", default=f"{LAKE}/bench03")
args = p.parse_args()
spark = spark_session("bench_overwrite")
T0 = datetime(2026, 12, 1)


def parts(h: int) -> list[tuple[str, str]]:
    return [((T0 + timedelta(hours=i)).strftime("%Y-%m-%d"), (T0 + timedelta(hours=i)).strftime("%H")) for i in range(h)]


def read(hours: list[tuple[str, str]]):
    paths = [f"{LANDING}/visits/date={d}/hour={h}/" for d, h in hours]
    return (spark.read.schema(SCHEMA).json(paths)
            .withColumn("date", F.regexp_extract(F.input_file_name(), r"date=([0-9-]+)", 1))
            .withColumn("hour", F.regexp_extract(F.input_file_name(), r"hour=([0-9]+)", 1)))


def raw_bytes(hours: list[tuple[str, str]]) -> int:
    return sum(s for d, h in hours for path, s in list_files(spark, f"{LANDING}/visits/date={d}/hour={h}/")
               if path.endswith(".jsonl"))


def timed(fn) -> float:
    t = time.perf_counter()
    fn()
    return round(time.perf_counter() - t, 3)


hour0 = [("2026-12-01", "00")]
hour0_bytes = raw_bytes(hour0)
out = []
for h in args.hours:
    path = f"{args.base}/silver_{h}h"
    hs = parts(h)
    build_s = timed(lambda: read(hs).write.format("delta").mode("overwrite").option("overwriteSchema", "true")
                    .partitionBy("date", "hour").save(path))
    rows = spark.read.format("delta").load(path).count()
    detail = DeltaTable.forPath(spark, path).detail().first()
    methods = {
        "replace_where": lambda: read(hour0).write.format("delta").mode("overwrite")
        .option("replaceWhere", "date = '2026-12-01' AND hour = '00'").save(path),
        "merge": lambda: DeltaTable.forPath(spark, path).alias("t").merge(read(hour0).alias("s"), "t.event_id = s.event_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute(),
        "full_rebuild": lambda: read(hs).write.format("delta").mode("overwrite").partitionBy("date", "hour").save(path),
    }
    res = {"hours": h, "rows": rows, "raw_bytes": raw_bytes(hs), "delta_bytes": detail["sizeInBytes"],
           "delta_files": detail["numFiles"], "build_s": build_s, "hour_raw_bytes": hour0_bytes}
    for name, fn in methods.items():
        times = []
        for _ in range(args.repeats):
            times.append(timed(fn))
            after = spark.read.format("delta").load(path).count()
            if after != rows:
                raise RuntimeError(f"{name}: строк {after} вместо {rows}")
        res[name] = {"median_s": statistics.median(times), "runs": times}
    print(h, res, flush=True)
    out.append(res)
emit({"pattern": "bench_overwrite", "results": out})
