"""Merger (гл. 4, с. 115) и Stateful Merger (с. 120): изменения users из CDC → Delta silver/users.

Вход - bronze/cdc (Debezium, лаба 1), срез по времени коммита в Postgres [since, until).
Внутри среза у пользователя может быть несколько изменений, к MERGE идёт последнее (по LSN).
  --mode merger    только MERGE (пример 4.6): удаление → DELETE, вставка только для неудалённых;
  --mode stateful  три шага рисунка 4.5: восстановить таблицу, если это бэкфилл → MERGE →
                   записать версию Delta в таблицу состояний (execution_time → версия).
Если версии предыдущего запуска нет, это первый запуск (или бэкфилл первого): таблица очищается,
в неё заливается начальный снимок users (users_snapshot.py), изменения берутся с момента снимка.
"""
import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import Row, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session, timer  # noqa: E402

COLS = ["user_id", "email", "first_name", "last_name", "country"]
ROW = "user_id BIGINT, email STRING, first_name STRING, last_name STRING, country STRING"

p = argparse.ArgumentParser()
p.add_argument("--mode", choices=["merger", "stateful"], default="stateful")
p.add_argument("--execution-time", required=True, help="начало интервала запуска, ISO 8601")
p.add_argument("--interval-min", type=int, default=2, help="длина интервала DAG в минутах")
p.add_argument("--initial", action="store_true",
               help="merger: начать с начального снимка (в stateful это делается само, если нет прошлой версии)")
p.add_argument("--snapshot", default=f"{LAKE}/bronze/users_snapshot")
p.add_argument("--cdc", default=f"{LAKE}/bronze/cdc")
p.add_argument("--target", default=f"{LAKE}/silver/users")
p.add_argument("--versions", default=f"{LAKE}/silver/users_versions")
args = p.parse_args()

start = datetime.fromisoformat(args.execution_time.replace("Z", "+00:00"))
until = start + timedelta(minutes=args.interval_min)
prev_key = (start - timedelta(minutes=args.interval_min)).isoformat()
key = start.isoformat()

spark = spark_session(f"users_{args.mode}")
t: dict = {}
res: dict = {"pattern": args.mode, "execution_time": key, "until": until.isoformat()}

if not DeltaTable.isDeltaTable(spark, args.target):
    spark.createDataFrame([], f"{ROW}, cdc_lsn BIGINT, cdc_commit_ts TIMESTAMP") \
        .write.format("delta").save(args.target)
target = DeltaTable.forPath(spark, args.target)
since = start.isoformat()


def initial_load() -> str:
    """Очистить таблицу (TRUNCATE из примера 4.13) и залить начальный снимок; вернуть его время."""
    snap = spark.read.format("delta").load(args.snapshot)
    target.delete()
    snap.select(*COLS, F.lit(None).cast("bigint").alias("cdc_lsn"), F.col("snapshot_ts").alias("cdc_commit_ts")) \
        .write.format("delta").mode("append").save(args.target)
    return snap.agg(F.max("snapshot_ts")).first()[0].isoformat()


with timer(t, "restore_s"):
    if args.mode == "stateful":
        if not DeltaTable.isDeltaTable(spark, args.versions):
            spark.createDataFrame([], "execution_time STRING, delta_table_version LONG") \
                .write.format("delta").save(args.versions)
        prev = (spark.read.format("delta").load(args.versions)
                .where(F.col("execution_time") == prev_key).collect())
        current = target.history(1).first()["version"]
        if not prev:
            # нет версии предыдущего запуска: первый запуск или его бэкфилл (пример 4.13, ветка TRUNCATE)
            since = initial_load()
            res["restore"] = "truncate + snapshot"
        elif prev[0].delta_table_version < current:
            target.restoreToVersion(prev[0].delta_table_version)
            res["restore"] = f"restore {current} -> {prev[0].delta_table_version}"
        else:
            res["restore"] = "none"
    elif args.initial:
        since = initial_load()
        res["restore"] = "truncate + snapshot"

with timer(t, "merge_s"):
    cdc = spark.read.format("delta").load(args.cdc).where("table = 'users'") \
        .where(F.col("commit_ts") < F.lit(until.isoformat()).cast("timestamp"))
    cdc = cdc.where(F.col("commit_ts") >= F.lit(since).cast("timestamp"))
    after, before = F.from_json("after", ROW), F.from_json("before", ROW)
    changes = (cdc.select("op", "source_lsn", "commit_ts", after.alias("a"), before.alias("b"))
               .select(F.coalesce("a.user_id", "b.user_id").alias("user_id"),
                       *[F.col(f"a.{c}").alias(c) for c in COLS[1:]],
                       (F.col("op") == "d").alias("is_deleted"),
                       F.col("source_lsn").alias("cdc_lsn"), F.col("commit_ts").alias("cdc_commit_ts")))
    # к MERGE - одно последнее изменение на пользователя, иначе целевая строка совпадёт с несколькими
    last = (changes.withColumn("rn", F.row_number().over(
        Window.partitionBy("user_id").orderBy(F.col("cdc_lsn").desc(), F.col("cdc_commit_ts").desc())))
        .where("rn = 1").drop("rn"))
    by_op = {r["op"]: r["count"] for r in cdc.groupBy("op").count().collect()}
    sets = {c: f"s.{c}" for c in [*COLS, "cdc_lsn", "cdc_commit_ts"]}
    (target.alias("t").merge(last.alias("s"), "t.user_id = s.user_id")
     .whenMatchedDelete(condition="s.is_deleted")
     .whenMatchedUpdate(set=sets)
     .whenNotMatchedInsert(condition="NOT s.is_deleted", values=sets)  # без условия удалённые бы «воскресли»
     .execute())
    m = target.history(1).first()
    res.update({"since": since, "cdc_events": sum(by_op.values()), "cdc_by_op": by_op,
                "merge_version": m["version"], "merge_metrics": {k: m["operationMetrics"].get(k) for k in (
                    "numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted")}})

with timer(t, "record_s"):
    if args.mode == "stateful":
        new = spark.createDataFrame([Row(execution_time=key, delta_table_version=m["version"])])
        (DeltaTable.forPath(spark, args.versions).alias("o")
         .merge(new.alias("n"), "o.execution_time = n.execution_time")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

res.update({"rows": spark.read.format("delta").load(args.target).count(), **t})
emit(res)
