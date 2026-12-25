"""Dynamic Joiner (гл. 5, с. 150, пример 5.5): поток просмотров × поток показов рекламы.

Показ относится к просмотру, если пользователь и статья те же, а время показа попадает в окно
[event_time, event_time + 2 минуты]. Оба потока буферизуются в состоянии, водяной знак (--watermark)
решает, сколько ждать опоздавшую сторону: больше ожидание → больше состояние, но больше пар найдено.
Visits LEFT JOIN ads, как в книге: просмотр без показа выйдет с пустыми полями рекламы.

Оба потока лежат в одном топике в порядке доставки (генератор: ads.topic = топик визитов), задание делит
его на два потока по полям сообщения и ставит каждому свой водяной знак. Так повторное чтение сохраняет
главное свойство работы вживую: микропакет берёт один и тот же отрезок времени доставки из обоих потоков.
Из двух отдельных топиков maxOffsetsPerTrigger брал бы одинаковую долю сообщений, а поток показов растянут
во времени иначе (разгон в начале, дослив в конце) и уходил бы вперёд на минуты.
--truth сверяет найденные пары с журналом генератора ads.jsonl.
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import KAFKA, emit, kafka_end_offsets, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--topic", default="lab04_events", help="визиты и показы в порядке доставки")
p.add_argument("--watermark", default="5 minutes")
p.add_argument("--batches", type=int, default=80, help="на сколько микропакетов поделить топики")
p.add_argument("--output", required=True)
p.add_argument("--truth", help="s3a://truth/runs/<run>/ads.jsonl")
args = p.parse_args()

spark = spark_session("ads_join")
spark.conf.set("spark.sql.streaming.numRecentProgressUpdates", "10000")
total = sum(kafka_end_offsets(spark, args.topic).values())
per_trigger = max(1, total // args.batches)

raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", args.topic)
       .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", per_trigger).load()
       .select(F.col("value").cast("string").alias("json")))
visits = (raw.where(F.get_json_object("json", "$.event_id").isNotNull())
          .select(F.from_json("json", "event_id STRING, event_time TIMESTAMP, user_id BIGINT, article_id INT, "
                                      "event_type STRING").alias("v")).select("v.*")
          .where("event_type = 'page_view'").drop("event_type")
          .withWatermark("event_time", args.watermark))
ads = (raw.where(F.get_json_object("json", "$.impression_id").isNotNull())
       .select(F.from_json("json", "impression_id STRING, ad_id INT, user_id BIGINT, article_id INT, "
                                   "display_time TIMESTAMP").alias("a"))
       .select("a.impression_id", "a.ad_id", F.col("a.user_id").alias("ad_user_id"),
               F.col("a.article_id").alias("ad_article_id"), "a.display_time")
       .withWatermark("display_time", args.watermark))
joined = visits.join(ads, F.expr("""
    user_id = ad_user_id AND article_id = ad_article_id AND
    display_time BETWEEN event_time AND event_time + INTERVAL 2 MINUTES"""), "leftOuter") \
    .select("event_id", "event_time", "user_id", "article_id", "impression_id", "ad_id", "display_time")

t0 = time.perf_counter()
q = (joined.writeStream.format("delta").option("checkpointLocation", f"{args.output}/_checkpoint")
     .trigger(availableNow=True).start(args.output))
q.awaitTermination()
seconds = round(time.perf_counter() - t0, 3)

progress = [x if isinstance(x, dict) else json.loads(x.json) for x in q.recentProgress]
state = [pr["stateOperators"][0] for pr in progress if pr.get("stateOperators")]
batch_rows = [pr["numInputRows"] for pr in progress]
res = {"pattern": "dynamic_joiner", "watermark": args.watermark, "messages": total,
       "batches": len(progress), "seconds": seconds, "max_offsets_per_trigger": per_trigger,
       "input_rows": sum(batch_rows),
       "state_rows_max": max((s["numRowsTotal"] for s in state), default=0),
       "state_memory_max_bytes": max((s["memoryUsedBytes"] for s in state), default=0),
       "dropped_by_watermark": sum(s.get("numRowsDroppedByWatermark", 0) for s in state),
       "state_timeline": [[s["numRowsTotal"], s["memoryUsedBytes"]] for s in state],
       # водяной знак и максимум времени событий в каждом микропакете
       "event_time_timeline": [[pr.get("eventTime", {}).get("watermark"), pr.get("eventTime", {}).get("max")]
                               for pr in progress]}

# сообщения и байты по видам (значения сообщений)
kind = F.when(F.get_json_object(F.col("value").cast("string"), "$.impression_id").isNotNull(), "ads") \
    .otherwise("visits")
size = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", args.topic).load()
        .groupBy(kind.alias("k")).agg(F.count("*").alias("n"), F.sum(F.length("value")).alias("b")).collect())
res["topic_bytes"] = {r["k"]: r["b"] for r in size}
res.update({f"{r['k']}_messages": r["n"] for r in size})

out = spark.read.format("delta").load(args.output)
pairs = out.where("impression_id IS NOT NULL").select("impression_id", "event_id").cache()
res["output_rows"] = out.count()
res["pairs_found"] = pairs.count()
if args.truth:
    truth = spark.read.json(args.truth).withColumnRenamed("event_id", "truth_event_id")
    res["truth_pairs"] = truth.count()
    chk = pairs.join(truth, "impression_id", "left")
    res["pairs_correct"] = chk.where("event_id = truth_event_id").count()
    res["pairs_wrong"] = chk.where("truth_event_id IS NULL OR event_id <> truth_event_id").count()
    res["match_pct"] = round(100 * res["pairs_correct"] / max(res["truth_pairs"], 1), 2)
emit(res)
