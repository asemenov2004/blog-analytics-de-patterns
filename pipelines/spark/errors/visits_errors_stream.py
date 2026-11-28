"""Обработка ошибок в потоке визитов (гл. 3): Dead-Letter, Filter Interceptor, Late Data Detector,
Windowed Deduplicator, Checkpointer — в одном стриминговом задании Spark.

Kafka (visits_lab02) → разбор → withWatermark → foreachBatch:
  1. Dead-Letter: запись, которую нельзя разобрать, уходит в Delta dead_letter и топик <topic>_dlq
     с исходным текстом, причиной и метаданными задания (Metadata Decorator). Если доля брака в батче
     выше порога, задание останавливается («Ошибка или отказ?», с. 68).
  2. Filter Interceptor: каждое условие фильтра — отдельный флаг, по флагам считается статистика
     на каждый батч (пример 3.24, вариант с CASE).
  3. Late Data Detector: watermark = MAX(event_time) − допустимая задержка. Spark поздние записи
     молча отбрасывает (с. 78), поэтому значение watermark для батча берём из offset-лога checkpoint —
     ровно то, которое Spark применил к этому батчу, — и складываем опоздавших в visits_late.
  4. Windowed Deduplicator: ключи хранятся в Delta-таблице dedup_state (удалённое хранилище состояний,
     с. 72–73) и удаляются, когда их время уходит за watermark — состояние не растёт бесконечно.
  5. Checkpointer: прогресс чтения — checkpointLocation Spark. Повтор батча после сбоя не задваивает
     Delta-таблицы: запись идёт с txnAppId/txnVersion, состояние дедупликации учитывает номер батча.
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import KAFKA, LAKE, emit, jdbc_options, spark_session  # noqa: E402

JOB = {"name": "lab02-visits-errors", "version": "1.0.0"}
SCHEMA = ("event_id STRING, event_time STRING, user_id STRING, article_id STRING, blog_id STRING, "
          "event_type STRING, ip STRING, user_agent STRING, referrer STRING, schema_version STRING, "
          "device_type STRING")
VISIT_COLS = ["event_id", "event_time", "user_id", "article_id", "blog_id", "event_type", "user_agent",
              "referrer", "schema_version", "kafka_partition", "kafka_offset", "kafka_ts"]

p = argparse.ArgumentParser()
p.add_argument("--topic", default="visits_lab02")
p.add_argument("--base", default=f"{LAKE}/errors")
p.add_argument("--watermark", default="5 minutes", help="допустимая задержка (allowed lateness)")
p.add_argument("--trigger", default="5 seconds")
p.add_argument("--idle-seconds", type=int, default=60, help="остановиться, если новых данных нет N секунд")
p.add_argument("--max-dlq-ratio", type=float, default=0.2, help="доля брака в батче, при которой стоп")
args = p.parse_args()

T = {n: f"{args.base}/{n}" for n in
     ("visits_clean", "visits_late", "dead_letter", "filter_stats", "batch_metrics", "dedup_state")}
CHECKPOINT = f"{args.base}/_checkpoint"

spark = spark_session("lab02_visits_errors")
if not DeltaTable.isDeltaTable(spark, T["dedup_state"]):
    spark.createDataFrame([], "event_id STRING, event_time TIMESTAMP, first_batch_id LONG") \
        .write.format("delta").save(T["dedup_state"])

# справочник статей для фильтра unknown_article (статический, читается один раз)
known_articles = F.broadcast(
    spark.read.format("jdbc").options(**jdbc_options()).option("query", "SELECT article_id FROM articles").load()
    .select(F.col("article_id").cast("long").alias("article_id"), F.lit(True).alias("known_article")).cache())
known_articles.count()

# ------------------------------------------------------------------ разбор потока
value = F.col("value").cast("string")
j = F.from_json(value, SCHEMA)
parsed = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", KAFKA).option("subscribe", args.topic)
          .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 20000).load()
          .select(value.alias("value"),
                  F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                  F.col("timestamp").alias("kafka_ts"),
                  F.from_json(value, "MAP<STRING,STRING>").isNotNull().alias("json_ok"),  # NULL — битый JSON
                  j.event_id.alias("event_id"), j.event_time.alias("event_time_raw"),
                  j.event_time.cast("timestamp").alias("event_time"),
                  j.user_id.cast("long").alias("user_id"), j.article_id.cast("long").alias("article_id"),
                  j.blog_id.cast("long").alias("blog_id"), j.event_type.alias("event_type"),
                  j.user_agent.alias("user_agent"), j.referrer.alias("referrer"),
                  j.schema_version.cast("int").alias("schema_version"))
          .withWatermark("event_time", args.watermark))

# Dead-Letter: место сбоя — разбор; защитный механизм — if-else по результату разбора
DLQ_REASON = (F.when(~F.col("json_ok"), "invalid_json")
              .when(F.col("event_id").isNull(), "missing_event_id")
              .when(F.col("event_time_raw").isNull(), "missing_event_time")
              .when(F.col("event_time").isNull(), "invalid_event_time")
              .when(F.col("user_id").isNull(), "invalid_user_id")
              .when(F.col("article_id").isNull(), "invalid_article_id"))

# Filter Interceptor: каждое условие — свой флаг; NULL — запись прошла все фильтры
FILTER_FLAG = (F.when(F.lower(F.col("user_agent")).rlike("bot|python-requests"), "bot_user_agent")
               .when(F.col("known_article").isNull(), "unknown_article")
               .when(~F.col("schema_version").isin(1, 2), "unsupported_schema_version"))


def batch_watermark(batch_id: int) -> int:
    """Watermark, который Spark применил к батчу: строка метаданных в checkpoint/offsets/<id>."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(f"{CHECKPOINT}/offsets/{batch_id}")
    stream = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).open(path)
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream))
    reader.readLine()  # "v1"
    meta = json.loads(reader.readLine())
    reader.close()
    return int(meta["batchWatermarkMs"])


def append(df, name: str, batch_id: int, partitioned: bool = False) -> None:
    """Идемпотентная запись: при повторе того же батча Delta пропустит уже зафиксированную транзакцию."""
    w = (df.write.format("delta").mode("append")
         .option("txnAppId", JOB["name"]).option("txnVersion", batch_id))
    (w.partitionBy("event_date", "event_hour") if partitioned else w).save(T[name])


def with_partition(df):
    return (df.withColumn("event_date", F.date_format("event_time", "yyyy-MM-dd"))
            .withColumn("event_hour", F.date_format("event_time", "HH")))


def process(batch, batch_id: int) -> None:
    batch = batch.persist()
    total = batch.count()
    if total == 0:
        batch.unpersist()
        return
    wm_ms = batch_watermark(batch_id)
    watermark = F.lit(wm_ms / 1000).cast("timestamp")

    # 1. Dead-Letter
    classified = batch.withColumn("dlq_reason", DLQ_REASON)
    dead = classified.where("dlq_reason IS NOT NULL")
    n_dead = dead.count()
    if total >= 100 and n_dead / total > args.max_dlq_ratio:
        raise RuntimeError(f"батч {batch_id}: брака {n_dead}/{total} — выше порога {args.max_dlq_ratio}, стоп")

    # 2. Filter Interceptor
    valid = (classified.where("dlq_reason IS NULL").join(known_articles, "article_id", "left")
             .withColumn("filter_flag", FILTER_FLAG))
    flags = {r["flag"]: r["count"] for r in
             valid.groupBy(F.coalesce("filter_flag", F.lit("passed")).alias("flag")).count().collect()}
    passed = valid.where("filter_flag IS NULL")

    # 3. Late Data Detector
    late = passed.where(F.col("event_time") < watermark)
    ontime = passed.where(F.col("event_time") >= watermark)

    # 4. Windowed Deduplicator: внутри батча — первая доставка по offset, между батчами — по dedup_state
    ranked = ontime.withColumn("rn", F.row_number().over(
        Window.partitionBy("event_id").orderBy("kafka_partition", "kafka_offset")))
    firsts = ranked.where("rn = 1").drop("rn")
    # ключи из ПРЕДЫДУЩИХ батчей: при повторе этого же батча его собственные ключи не считаются дублями
    seen = DeltaTable.forPath(spark, T["dedup_state"]).toDF() \
        .where(F.col("first_batch_id") < batch_id).select("event_id")
    unique = firsts.join(seen, "event_id", "left_anti")
    dup_in_batch = ranked.where("rn > 1").count()
    dup_across = firsts.join(seen, "event_id", "left_semi").count()

    meta = F.struct(F.lit(JOB["name"]).alias("job"), F.lit(JOB["version"]).alias("version"),
                    F.lit(batch_id).alias("batch_id"), F.current_timestamp().alias("processed_at"))
    append(with_partition(unique.select(*VISIT_COLS)).withColumn("batch_id", F.lit(batch_id)),
           "visits_clean", batch_id, partitioned=True)
    append(with_partition(late.select(*VISIT_COLS)).withColumn("watermark", watermark)
           .withColumn("batch_id", F.lit(batch_id)), "visits_late", batch_id, partitioned=True)
    append(dead.select("value", "dlq_reason", "kafka_partition", "kafka_offset", "kafka_ts", meta.alias("meta")),
           "dead_letter", batch_id)
    append(spark.createDataFrame([(batch_id, k, v) for k, v in flags.items()],
                                 "batch_id LONG, filter_flag STRING, rows LONG")
           .withColumn("processed_at", F.current_timestamp()), "filter_stats", batch_id)
    n_late, n_clean = late.count(), unique.count()
    append(spark.createDataFrame([(batch_id, total, n_dead, total - n_dead - flags.get("passed", 0), n_late,
                                   dup_in_batch, dup_across, n_clean, wm_ms)],
                                 "batch_id LONG, total LONG, dead_letter LONG, filtered LONG, late LONG, "
                                 "dup_in_batch LONG, dup_across LONG, clean LONG, watermark_ms LONG")
           .withColumn("processed_at", F.current_timestamp()), "batch_metrics", batch_id)

    # состояние дедупликации: новые ключи (идемпотентно) и очистка ключей старше watermark
    state = DeltaTable.forPath(spark, T["dedup_state"])
    (state.alias("s").merge(unique.select("event_id", "event_time").alias("n"), "s.event_id = n.event_id")
     .whenNotMatchedInsert(values={"event_id": "n.event_id", "event_time": "n.event_time",
                                   "first_batch_id": F.lit(batch_id)}).execute())
    state.delete(F.col("event_time") < watermark)

    # DLQ в Kafka для мониторинга и повторной обработки (at-least-once: при повторе батча возможен дубль)
    (dead.select(F.concat_ws(":", "kafka_partition", "kafka_offset").alias("key"),
                 F.to_json(F.struct("value", "dlq_reason", "kafka_partition", "kafka_offset",
                                    F.lit(batch_id).alias("batch_id"))).alias("value"))
     .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", f"{args.topic}_dlq").save())
    batch.unpersist()
    print(f"batch {batch_id}: total={total} dlq={n_dead} late={n_late} clean={n_clean} "
          f"dup={dup_in_batch + dup_across} wm={wm_ms}", flush=True)


query = (parsed.writeStream.foreachBatch(process)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime=args.trigger).start())

# Без новых данных Spark батчи не запускает, поэтому «поток иссяк» определяем по времени
last_data, seen_ids = time.time() + args.idle_seconds, set()  # фора на старт: генератор может запуститься позже
while query.isActive:
    time.sleep(2)
    for prog in query.recentProgress:
        if prog["batchId"] not in seen_ids and prog["numInputRows"] > 0:
            seen_ids.add(prog["batchId"])
            last_data = time.time()
    if time.time() - last_data > args.idle_seconds:
        query.stop()
if query.exception():
    raise query.exception()

m = spark.read.format("delta").load(T["batch_metrics"])
totals = m.agg(*[F.sum(c).alias(c) for c in ("total", "dead_letter", "filtered", "late", "dup_in_batch",
                                               "dup_across", "clean")]).first().asDict()
emit({"pattern": "visits_errors_stream", "batches": m.count(), **totals})
