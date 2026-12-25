"""Distributed Aggregator (гл. 5, с. 162): витрины из обогащённых визитов.

1. Куб за сутки: дата × страна × устройство × категория (visits, users). Строки с одним ключом лежат
   в разных разделах входа, поэтому Spark перемешивает их по ключу: в плане есть Exchange hashpartitioning
   (пример 5.15). До перемешивания идёт частичная агрегация (partial_count), по сети едут уже суммы.
2. Перекос: уникальные пользователи по статьям (у 10 горячих статей 30% сессий). Три способа:
   no_combiner  groupByKey по статье без частичной агрегации: все пары «статья, пользователь» горячей
                статьи едут в одну задачу, она получает в разы больше строк, чем остальные;
   salted       соление (пример 5.13): ключ (статья, соль), потом сумма по статье. Соль берётся из
                user_id, а не rand(): один пользователь всегда в одной части, и сумма уникальных по
                частям равна уникальным по статье;
   partial      countDistinct в DataFrame: Spark сам агрегирует частично до перемешивания.
Объём чтения перемешивания по задачам берётся из REST API Spark (shuffleReadMetrics).
"""
import argparse
import json
import statistics
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, executed_plan, measured, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--input", default=f"{LAKE}/gold/visits_enriched")
p.add_argument("--output", default=f"{LAKE}/gold/visits_cube_daily")
p.add_argument("--salt", type=int, default=8)
p.add_argument("--partitions", type=int, default=200)
args = p.parse_args()

spark = spark_session("cube_daily")
spark.conf.set("spark.sql.shuffle.partitions", args.partitions)
# AQE склеил бы мелкие разделы после перемешивания, и перекос не было бы видно по задачам
spark.conf.set("spark.sql.adaptive.enabled", "false")
sc = spark.sparkContext
visits = spark.read.format("delta").load(args.input)

cube = (visits.groupBy("date", "country", "device_type", "category")
        .agg(F.count("*").alias("visits"), F.countDistinct("user_id").alias("users")))
m_cube = measured(spark, lambda: cube.write.format("delta").mode("overwrite").save(args.output))
plan = executed_plan(cube)
saved = spark.read.format("delta").load(args.output)
res = {"pattern": "distributed_aggregator", "input_rows": visits.count(),
       "cube_rows": saved.count(), "cube_visits_sum": saved.agg(F.sum("visits")).first()[0],
       "cube": {k: m_cube[k] for k in ("seconds", "inputBytes", "shuffleWriteBytes", "shuffleReadBytes")},
       "exchange_in_plan": "Exchange hashpartitioning" in plan,
       "partial_agg_in_plan": "partial_count" in plan,
       "plan_lines": [ln.strip() for ln in plan.splitlines() if "Exchange" in ln or "HashAggregate" in ln][:8]}


def stage_ids() -> set[int]:
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    with urllib.request.urlopen(f"{base}/stages?status=complete", timeout=10) as r:
        return {s["stageId"] for s in json.load(r)}


def heaviest_stage_tasks(before: set[int]) -> list[int]:
    """Байты чтения перемешивания по задачам самой тяжёлой из новых стадий.

    Байты, а не recordsRead: у Python-RDD записью считается упакованная пачка строк, а не строка.
    """
    import time as _t
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    _t.sleep(1)
    with urllib.request.urlopen(f"{base}/stages?status=complete", timeout=10) as r:
        new = [s for s in json.load(r) if s["stageId"] not in before]
    st = max(new, key=lambda s: s["shuffleReadBytes"])
    with urllib.request.urlopen(f"{base}/stages/{st['stageId']}/{st['attemptId']}/taskList?length=1000",
                                timeout=10) as r:
        return sorted((t["taskMetrics"]["shuffleReadMetrics"]["localBytesRead"]
                       + t["taskMetrics"]["shuffleReadMetrics"]["remoteBytesRead"] for t in json.load(r)), reverse=True)


def run(name: str, action) -> dict:
    before = stage_ids()
    m = measured(spark, action)
    tasks = heaviest_stage_tasks(before)
    med = statistics.median(tasks)
    res[name] = {"seconds": m["seconds"], "shuffle_bytes": m["shuffleWriteBytes"], "tasks": tasks,
                 "max": max(tasks), "median": med, "max_to_median": round(max(tasks) / max(med, 1), 2)}
    return m["value"]


hot = visits.groupBy("article_id").count().orderBy(F.desc("count")).limit(10).collect()
res["top_articles"] = [[r["article_id"], r["count"]] for r in hot]
res["top10_share_pct"] = round(100 * sum(r["count"] for r in hot) / res["input_rows"], 1)

pairs = visits.where("article_id IS NOT NULL").select("article_id", "user_id").rdd.map(tuple)
n, salt = args.partitions, args.salt
no_comb = run("no_combiner", lambda: dict(
    pairs.groupByKey(n).mapValues(lambda us: len(set(us))).collect()))
salted = run("salted", lambda: dict(
    pairs.map(lambda kv: ((kv[0], hash(kv[1]) % salt), kv[1])).groupByKey(n)
    .map(lambda kv: (kv[0][0], len(set(kv[1])))).reduceByKey(lambda a, b: a + b, n).collect()))
partial = run("partial", lambda: {r[0]: r[1] for r in visits.where("article_id IS NOT NULL")
                                  .groupBy("article_id").agg(F.countDistinct("user_id")).collect()})
res["salt"] = salt
res["results_equal"] = no_comb == salted == partial
res["articles"] = len(partial)
emit(res)
