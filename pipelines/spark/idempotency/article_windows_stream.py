"""Keyed Idempotency (гл. 4, с. 127): визиты из Kafka → окна по 5 минут на статью → Postgres.

Ключ строки результата — (article_id, window_start). Оба поля берутся из самого события
(статья и время события, окно фиксированное), поэтому у одной и той же сущности ключ одинаков
при любом числе повторов. Запись — INSERT … ON CONFLICT DO UPDATE (в реляционной БД вставка
с тем же ключом падает, поэтому вместо INSERT нужен MERGE/upsert, с. 130).
Для сравнения тот же результат пишется в таблицу с суррогатным ключом gen_random_uuid().
--fail-after-batch N: батч N записывается в Postgres, после чего задание падает до коммита
в checkpoint. Следующий запуск с тем же checkpoint повторяет батч N целиком.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import KAFKA, LAKE, emit, jdbc_options, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--topic", default="lab03_visits")
p.add_argument("--checkpoint", default=f"{LAKE}/_checkpoints/lab03_article_windows")
p.add_argument("--max-offsets", type=int, default=10000)
p.add_argument("--fail-after-batch", type=int)
args = p.parse_args()

spark = spark_session("article_windows_stream")
jdbc = jdbc_options()
jdbc["url"] = jdbc["url"].rsplit("/", 1)[0] + "/dwh"
UPSERT = ("INSERT INTO dwh.article_windows (article_id, window_start, visits, batch_id) "
          "SELECT article_id, window_start, visits, batch_id FROM dwh.article_windows_stage "
          "ON CONFLICT (article_id, window_start) DO UPDATE SET visits = EXCLUDED.visits, batch_id = EXCLUDED.batch_id")
APPEND_UUID = ("INSERT INTO dwh.article_windows_uuid (row_id, article_id, window_start, visits, batch_id) "
               "SELECT gen_random_uuid(), article_id, window_start, visits, batch_id FROM dwh.article_windows_stage")


def run_sql(*statements: str) -> None:
    jvm = spark.sparkContext._jvm
    jvm.java.lang.Class.forName(jdbc["driver"])
    conn = jvm.java.sql.DriverManager.getConnection(jdbc["url"], jdbc["user"], jdbc["password"])
    try:
        conn.setAutoCommit(False)
        st = conn.createStatement()
        for s in statements:
            st.executeUpdate(s)
        conn.commit()
    finally:
        conn.close()


def write(df, batch_id: int) -> None:
    df = df.persist()  # агрегат со состоянием считаем один раз на батч
    (df.withColumn("batch_id", F.lit(batch_id)).write.format("jdbc").options(**jdbc)
     .option("dbtable", "dwh.article_windows_stage").option("truncate", "true").mode("overwrite").save())
    run_sql(UPSERT, APPEND_UUID)
    print(f"batch {batch_id}: rows {df.count()}", flush=True)
    df.unpersist()
    if args.fail_after_batch == batch_id:
        raise RuntimeError(f"сбой после записи батча {batch_id}, до коммита checkpoint (демо)")


raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", args.topic).option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", args.max_offsets).load())
visits = raw.select(F.from_json(F.col("value").cast("string"),
                                "event_id STRING, event_time TIMESTAMP, article_id INT").alias("v")).select("v.*")
windows = (visits.withWatermark("event_time", "10 minutes")
           .groupBy(F.window("event_time", "5 minutes"), "article_id").count()
           .select("article_id", F.col("window.start").alias("window_start"), F.col("count").alias("visits")))
query = (windows.writeStream.outputMode("update").foreachBatch(write)
         .option("checkpointLocation", args.checkpoint).trigger(availableNow=True).start())
failed = None
try:
    query.awaitTermination()
except Exception as e:  # noqa: BLE001
    failed = str(e).splitlines()[0][:300]

topic = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", args.topic)
         .option("startingOffsets", "earliest").load()
         .agg(F.count("*").alias("n"), F.sum(F.length("value")).alias("bytes")).first())


def q(sql: str):
    return spark.read.format("jdbc").options(**jdbc).option("query", sql).load().first()


k = q("SELECT count(*) AS n, coalesce(sum(visits), 0)::bigint AS visits FROM dwh.article_windows")
u = q("SELECT count(*) AS n, count(DISTINCT (article_id, window_start)) AS keys, "
      "coalesce(sum(visits), 0)::bigint AS visits FROM dwh.article_windows_uuid")
emit({"pattern": "keyed_idempotency", "topic": args.topic, "topic_messages": topic["n"],
      "topic_bytes": topic["bytes"], "last_batch": query.lastProgress["batchId"] if query.lastProgress else None,
      "keyed_rows": k["n"], "keyed_visits": k["visits"], "uuid_rows": u["n"], "uuid_keys": u["keys"],
      "uuid_visits": u["visits"], "failed": failed})
if failed:
    sys.exit(1)
