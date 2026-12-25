"""Справочники для Static Joiner (гл. 5, с. 144): Postgres → свой слой данных (Delta).

Книга советует материализовать обогащающий набор в своём слое и вести его как SCD, чтобы повтор
обработки брал тот же самый справочник (с. 146–147).
  silver/dim_articles  статьи + имя блога, перезапись целиком (справочник маленький и только растёт)
  silver/users_scd2    пользователи, SCD типа 2 (рис. 5.1): valid_from / valid_to / is_current.
                       Первый снимок: версии действуют с registered_at. Следующие: изменённая строка
                       закрывается временем снимка, новая версия открывается им же; удалённый
                       пользователь закрывается.
"""
import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, jdbc_options, spark_session  # noqa: E402

JOB_VERSION = "lab04-1.0"
END = "9999-12-31 00:00:00"
ATTRS = ("email", "first_name", "last_name", "country")

p = argparse.ArgumentParser()
p.add_argument("--snapshot-ts", help="время снимка (по умолчанию сейчас, UTC)")
p.add_argument("--articles", default=f"{LAKE}/silver/dim_articles")
p.add_argument("--users", default=f"{LAKE}/silver/users_scd2")
args = p.parse_args()
snap_ts = args.snapshot_ts or datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

spark = spark_session("dims_snapshot")
jdbc = jdbc_options()


def table(sql: str):
    return spark.read.format("jdbc").options(**jdbc).option("query", sql).load()


meta = json.dumps({"job_version": JOB_VERSION, "snapshot_ts": snap_ts})
articles = table("SELECT a.article_id, a.blog_id, a.title, a.category, b.name AS blog_name "
                 "FROM articles a JOIN blogs b USING (blog_id)") \
    .withColumn("snapshot_ts", F.lit(snap_ts).cast("timestamp"))
articles.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .option("userMetadata", meta).save(args.articles)

snap = table("SELECT user_id, email, first_name, last_name, trim(country) AS country, registered_at FROM users") \
    .cache()
res = {"pattern": "static_joiner_dims", "snapshot_ts": snap_ts, "articles": articles.count(),
       "users_in_snapshot": snap.count()}

if not DeltaTable.isDeltaTable(spark, args.users):
    (snap.select("user_id", *ATTRS, F.col("registered_at").alias("valid_from"),
                 F.lit(END).cast("timestamp").alias("valid_to"), F.lit(True).alias("is_current"))
     .write.format("delta").option("userMetadata", meta).save(args.users))
    res.update(mode="initial", new_users=res["users_in_snapshot"], changed=0, deleted=0)
else:
    scd = DeltaTable.forPath(spark, args.users)
    cur = scd.toDF().where("is_current")
    same = F.lit(True)
    for c in ATTRS:
        same = same & F.col(f"s.{c}").eqNullSafe(F.col(f"c.{c}"))
    joined = snap.alias("s").join(cur.alias("c"), "user_id", "left")
    updates = joined.where(F.col("c.user_id").isNull() | ~same) \
        .select("user_id", *[F.col(f"s.{c}").alias(c) for c in ATTRS],
                F.col("c.user_id").isNotNull().alias("existed")).cache()
    # счётчики до MERGE: после него та же выборка пересчиталась бы по уже обновлённой таблице
    n_new, n_changed = updates.where("NOT existed").count(), updates.where("existed").count()
    deleted = cur.join(snap, "user_id", "left_anti").select("user_id").cache()
    n_deleted = deleted.count()
    # приём SCD2 через один MERGE: строка с ключом закрывает текущую версию, строка без ключа вставляет новую
    staged = (updates.withColumn("merge_key", F.col("user_id"))
              .unionByName(updates.where("existed").withColumn("merge_key", F.lit(None).cast("bigint"))))
    new_version = {"user_id": "s.user_id", **{c: f"s.{c}" for c in ATTRS},
                   "valid_from": F.lit(snap_ts).cast("timestamp"), "valid_to": F.lit(END).cast("timestamp"),
                   "is_current": F.lit(True)}
    (scd.alias("t").merge(staged.alias("s"), "t.user_id = s.merge_key AND t.is_current")
     .whenMatchedUpdate(set={"is_current": F.lit(False), "valid_to": F.lit(snap_ts).cast("timestamp")})
     .whenNotMatchedInsert(values=new_version)
     .execute())
    (scd.alias("t").merge(deleted.alias("d"), "t.user_id = d.user_id AND t.is_current")
     .whenMatchedUpdate(set={"is_current": F.lit(False), "valid_to": F.lit(snap_ts).cast("timestamp")})
     .execute())
    res.update(mode="scd2_merge", new_users=n_new, changed=n_changed, deleted=n_deleted)

scd_df = spark.read.format("delta").load(args.users)
res.update(versions_total=scd_df.count(), current_rows=scd_df.where("is_current").count(),
           users_with_history=scd_df.groupBy("user_id").count().where("count > 1").count(),
           delta_version=DeltaTable.forPath(spark, args.users).history(1).first()["version"])
emit(res)
