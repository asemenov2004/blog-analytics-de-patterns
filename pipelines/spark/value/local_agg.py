"""Local Aggregator (гл. 5, с. 166, примеры 5.17–5.18) против Distributed Aggregator на тех же данных.

Продюсер пишет визиты в Kafka с ключом user_id, поэтому все события пользователя лежат в одном разделе
топика. Spark читает раздел Kafka как свой раздел, значит агрегат по пользователю можно посчитать внутри
раздела, без перемешивания:
  local        sortWithinPartitions(user_id, event_time) + mapPartitions с буфером «текущего» пользователя
               (как KafkaWriter в примере 5.18): пользователь сменился - его итог отдаётся дальше;
  distributed  groupBy(user_id): Exchange hashpartitioning, строки пользователя собираются по сети.
Итог по пользователю: визиты, уникальные статьи, первый и последний визит. Результаты сравниваются.
--messages N читает только первые N сообщений (смещения делятся между разделами пропорционально).
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import KAFKA, emit, executed_plan, kafka_end_offsets, measured, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--topic", default="lab04_visits")
p.add_argument("--messages", type=int, default=0, help="0 — весь топик")
p.add_argument("--only", choices=["local", "distributed"], help="только один способ (замер памяти)")
args = p.parse_args()

spark = spark_session("local_agg")
ends = kafka_end_offsets(spark, args.topic)
total = sum(ends.values())
take = args.messages or total
ending = {args.topic: {str(k): (v if take >= total else int(v * take / total)) for k, v in ends.items()}}

raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", args.topic)
       .option("startingOffsets", "earliest").option("endingOffsets", json.dumps(ending)).load())
visits = (raw.select("partition", F.length("value").alias("bytes"),
                     F.from_json(F.col("value").cast("string"),
                                 "user_id BIGINT, article_id INT, event_time TIMESTAMP").alias("v"))
          .select("partition", "bytes", "v.*").where("user_id IS NOT NULL"))

base = raw.select(F.length("value").alias("b"), "partition", "key").cache()
info = base.agg(F.count("*").alias("messages"), F.sum("b").alias("bytes")).first()
spread = base.groupBy("key").agg(F.countDistinct("partition").alias("n")).agg(F.max("n")).first()[0]
res = {"pattern": "local_aggregator", "topic": args.topic, "messages": info["messages"], "bytes": info["bytes"],
       "spark_partitions": raw.rdd.getNumPartitions(), "max_partitions_per_user": spread}
base.unpersist()


def aggregate_partition(rows):
    """Строки раздела отсортированы по (user_id, event_time): держим в памяти только одного пользователя."""
    cur = None
    for r in rows:
        if cur is None or r.user_id != cur["user_id"]:
            if cur is not None:
                yield Row(user_id=cur["user_id"], visits=cur["visits"], articles=len(cur["articles"]),
                          first_visit=cur["first"], last_visit=cur["last"])
            cur = {"user_id": r.user_id, "visits": 0, "articles": set(), "first": r.event_time, "last": None}
        cur["visits"] += 1
        cur["articles"].add(r.article_id)
        cur["last"] = r.event_time
    if cur is not None:
        yield Row(user_id=cur["user_id"], visits=cur["visits"], articles=len(cur["articles"]),
                  first_visit=cur["first"], last_visit=cur["last"])


SCHEMA = "user_id BIGINT, visits BIGINT, articles BIGINT, first_visit TIMESTAMP, last_visit TIMESTAMP"
local = spark.createDataFrame(
    visits.sortWithinPartitions("user_id", "event_time").rdd.mapPartitions(aggregate_partition), SCHEMA)
distributed = visits.groupBy("user_id").agg(
    F.count("*").alias("visits"), F.countDistinct("article_id").alias("articles"),
    F.min("event_time").alias("first_visit"), F.max("event_time").alias("last_visit"))

for name, df in (("local", local), ("distributed", distributed)):
    if args.only and args.only != name:
        continue
    m = measured(spark, lambda df=df: df.write.format("noop").mode("overwrite").save())
    res[name] = {"seconds": m["seconds"], "shuffle_write_bytes": m["shuffleWriteBytes"],
                 "input_bytes": m["inputBytes"]}
res["exchange_in_distributed_plan"] = "Exchange" in executed_plan(distributed)
if not args.only:
    # план local до mapPartitions: чтение Kafka и сортировка внутри разделов, без Exchange
    sorted_df = visits.sortWithinPartitions("user_id", "event_time")
    sorted_df.write.format("noop").mode("overwrite").save()
    res["exchange_in_local_plan"] = "Exchange" in executed_plan(sorted_df)
    res["users"] = distributed.count()
    res["local_rows"] = local.count()
    res["results_equal"] = local.exceptAll(distributed).count() == 0 and distributed.exceptAll(local).count() == 0
emit(res)
