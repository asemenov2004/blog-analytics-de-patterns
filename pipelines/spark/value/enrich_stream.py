"""Metadata Decorator (гл. 5, с. 158, пример 5.10) + Static Joiner поток × таблица (пример 5.3).

Поток визитов из Kafka обогащается справочником статей (Delta, left join) и пишется в топик
visits_enriched. Техническая информация идёт не в тело сообщения, а в заголовки Kafka:
  job_version    версия кода задания;
  batch_version  номер микропакета, который записал сообщение;
  source         топик/раздел/смещение исходного сообщения (откуда пришла запись).
Потребителю тело не меняется, а при разборе инцидента видно, каким кодом и в каком пакете
сделана запись. --no-headers пишет то же самое без заголовков (для замера накладных расходов).
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import KAFKA, LAKE, emit, kafka_end_offsets, spark_session  # noqa: E402

JOB_VERSION = "lab04-1.0"

p = argparse.ArgumentParser()
p.add_argument("--input-topic", default="lab04_visits")
p.add_argument("--output-topic", default="lab04_visits_enriched")
p.add_argument("--articles", default=f"{LAKE}/silver/dim_articles")
p.add_argument("--checkpoint", required=True)
p.add_argument("--batches", type=int, default=10)
p.add_argument("--no-headers", action="store_true")
args = p.parse_args()

spark = spark_session("enrich_stream")
total = sum(kafka_end_offsets(spark, args.input_topic).values())
articles = spark.read.format("delta").load(args.articles).select("article_id", "category", "blog_name")

visits = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
          .option("subscribe", args.input_topic).option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", max(1, total // args.batches)).load()
          .select("key", "topic", "partition", "offset",
                  F.from_json(F.col("value").cast("string"),
                              "event_id STRING, event_time STRING, user_id BIGINT, article_id INT, "
                              "event_type STRING, device_type STRING").alias("v"))
          .select("key", "topic", "partition", "offset", "v.*"))
enriched = visits.join(F.broadcast(articles), "article_id", "left")
body = F.to_json(F.struct("event_id", "event_time", "user_id", "article_id", "event_type", "device_type",
                          "category", "blog_name"))


def write_batch(df, batch_id: int) -> None:
    out = df.select("key", body.alias("value"))
    if not args.no_headers:
        out = df.select("key", body.alias("value"), F.array(
            F.struct(F.lit("job_version").alias("key"), F.lit(JOB_VERSION).cast("binary").alias("value")),
            F.struct(F.lit("batch_version").alias("key"), F.lit(str(batch_id)).cast("binary").alias("value")),
            F.struct(F.lit("source").alias("key"),
                     F.concat_ws("/", "topic", "partition", "offset").cast("binary").alias("value")),
        ).alias("headers"))
    (out.write.format("kafka").option("kafka.bootstrap.servers", KAFKA)
     .option("topic", args.output_topic).option("includeHeaders", "true").save())


t0 = time.perf_counter()
q = (enriched.writeStream.foreachBatch(write_batch).option("checkpointLocation", args.checkpoint)
     .trigger(availableNow=True).start())
q.awaitTermination()
seconds = round(time.perf_counter() - t0, 3)

res_df = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA)
          .option("subscribe", args.output_topic).option("includeHeaders", "true").load())
hdr = F.map_from_entries("headers")
stats = res_df.agg(
    F.count("*").alias("messages"),
    F.sum(F.length("value")).alias("value_bytes"),
    F.sum(F.aggregate(F.coalesce("headers", F.array().cast("array<struct<key:string,value:binary>>")),
                      F.lit(0), lambda acc, h: acc + F.length(h.key) + F.length(h.value))).alias("header_bytes"),
    F.sum(F.when(hdr["job_version"].isNotNull(), 1).otherwise(0)).alias("with_job_version"),
    F.sum(F.col("value").cast("string").contains('"category"').cast("int")).alias("with_category"),
).first().asDict()
per_batch = {r["b"]: r["count"] for r in res_df.select(hdr["batch_version"].cast("string").alias("b"))
             .groupBy("b").count().collect()}
sample = res_df.select(F.col("value").cast("string").alias("value"),
                       F.transform("headers", lambda h: F.concat_ws("=", h.key, h.value.cast("string")))
                       .alias("headers")).first()
emit({"pattern": "metadata_decorator", "input_messages": total, "headers": not args.no_headers,
      "seconds": seconds, **{k: int(v or 0) for k, v in stats.items()},
      "batches": len(per_batch), "per_batch": dict(sorted(per_batch.items(), key=lambda kv: int(kv[0] or -1))),
      "sample": {"value": sample["value"], "headers": sample["headers"]} if sample else None})
