"""Общее для Spark-джоб: сессия, адреса, вывод результата.

Джоба печатает последней строкой `RESULT {json}`. DockerOperator кладёт последнюю
строку лога в XCom, demo-скрипты вытаскивают её grep'ом.
"""
from __future__ import annotations

import json
import os
import time
from contextlib import contextmanager

from pyspark.sql import SparkSession

LAKE = "s3a://lake"
LANDING = "s3a://landing"
STAGING = "s3a://staging"
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")


def spark_session(app: str) -> SparkSession:
    spark = SparkSession.builder.appName(app).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def jdbc_options() -> dict:
    return {
        "url": os.environ.get("PG_JDBC_URL", "jdbc:postgresql://postgres:5432/blog"),
        "user": os.environ.get("PG_USER", "blog"),
        "password": os.environ.get("PG_PASSWORD", "blog"),
        "driver": "org.postgresql.Driver",
    }


def emit(result: dict) -> None:
    print("RESULT " + json.dumps(result, ensure_ascii=False, default=str), flush=True)


@contextmanager
def timer(store: dict, key: str):
    t = time.perf_counter()
    yield
    store[key] = round(time.perf_counter() - t, 3)


def list_files(spark: SparkSession, path: str) -> list[tuple[str, int]]:
    """Рекурсивный листинг через Hadoop FS: (путь, размер). Служебные _delta_log не считаем."""
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(conf)
    out = []
    it = fs.listFiles(p, True)
    while it.hasNext():
        st = it.next()
        s = st.getPath().toString()
        if "/_delta_log/" not in s:
            out.append((s, st.getLen()))
    return out


def stage_totals(spark: SparkSession) -> dict:
    """Суммы метрик завершённых стадий из REST API Spark UI (байты): вход, перемешивание, выход.

    События о завершении стадий обрабатываются асинхронно, поэтому ждём, пока суммы перестанут меняться.
    """
    import urllib.request

    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
    keys = ("inputBytes", "inputRecords", "shuffleWriteBytes", "shuffleReadBytes", "outputBytes")
    prev = None
    for _ in range(20):
        with urllib.request.urlopen(url, timeout=10) as r:
            stages = json.load(r)
        cur = {k: sum(s.get(k, 0) for s in stages) for k in keys}
        if cur == prev:
            return cur
        prev = cur
        time.sleep(0.3)
    return prev


def measured(spark: SparkSession, action) -> dict:
    """Время действия и метрики только его стадий (разность сумм до и после)."""
    before = stage_totals(spark)
    t = time.perf_counter()
    value = action()
    seconds = round(time.perf_counter() - t, 3)
    after = stage_totals(spark)
    return {"seconds": seconds, "value": value, **{k: after[k] - before[k] for k in after}}


def executed_plan(df) -> str:
    """Физический план после выполнения (с учётом AQE), как в explain()."""
    return df._jdf.queryExecution().executedPlan().toString()


def kafka_end_offsets(spark: SparkSession, topic: str) -> dict[int, int]:
    """Конечные смещения разделов топика (через KafkaConsumer из jar'ов Spark): {раздел: смещение}."""
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", KAFKA)
    props.put("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    props.put("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer")
    consumer = jvm.org.apache.kafka.clients.consumer.KafkaConsumer(props)
    try:
        parts = jvm.java.util.ArrayList()
        for info in consumer.partitionsFor(topic):
            parts.add(jvm.org.apache.kafka.common.TopicPartition(topic, info.partition()))
        ends = consumer.endOffsets(parts)
        return {tp.partition(): ends.get(tp) for tp in ends.keySet()}
    finally:
        consumer.close()
