"""Offline Observer (гл. 9, с. 329) и Online Observer (с. 334): профиль данных без блокировки конвейера.

Наблюдатель, в отличие от аудита, ничего не останавливает: он считает профиль данных и пишет его в
журнал наблюдений (Delta quality/observations), по которому строятся графики и оповещения.
Профиль: строки, NULL по колонкам, примерное число уникальных значений, доли типов событий,
доля визитов без статьи и без страны, минимум и максимум времени событий.

  --mode online   внутри DAG визитов: профиль партиции дня в staging сразу после записи (пример 9.25).
                  Задача идёт с trigger_rule=all_done, поэтому наблюдение пишется и тогда, когда аудит
                  упал: видно, что именно пришло.
  --mode offline  отдельный DAG: читает историю коммитов витрины с версии, на которой остановился в прошлый
                  раз (состояние в quality/observer_state, как first/last row id в примере 9.20), и для каждого
                  нового коммита пишет наблюдение: операция, строки, userMetadata (run_id из Metadata
                  Decorator лабы 4), задержка от коммита до наблюдения и профиль затронутой партиции.
  --mode bench    замер: профиль всей таблицы --table с долей выборки --sample, без записи.
"""
import argparse
import json
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

COLS = ["event_id", "event_time", "user_id", "article_id", "event_type", "device_type", "category", "country"]

p = argparse.ArgumentParser()
p.add_argument("--mode", choices=["online", "offline", "bench"], required=True)
p.add_argument("--date")
p.add_argument("--table", default=f"{LAKE}/quality/staging/visits_enriched")
p.add_argument("--published", default=f"{LAKE}/gold/visits_enriched")
p.add_argument("--observations", default=f"{LAKE}/quality/observations")
p.add_argument("--state", default=f"{LAKE}/quality/observer_state")
p.add_argument("--sample", type=float, default=1.0)
p.add_argument("--run-id", default="manual")
args = p.parse_args()

spark = spark_session(f"observe_{args.mode}")


def profile(df, sample: float = 1.0) -> dict:
    if sample < 1.0:
        df = df.sample(fraction=sample, seed=42)
    cols = [c for c in COLS if c in df.columns]
    aggs = [F.count("*").alias("rows"), F.min("event_time").alias("min_time"), F.max("event_time").alias("max_time")]
    aggs += [F.sum(F.col(c).isNull().cast("int")).alias(f"null__{c}") for c in cols]
    aggs += [F.approx_count_distinct(c).alias(f"distinct__{c}") for c in cols]
    r = df.agg(*aggs).first().asDict()
    rows = r["rows"] or 0
    types = {x["event_type"]: x["count"] for x in df.groupBy("event_type").count().collect()} if rows else {}
    scale = 1 / sample
    return {"rows": round(rows * scale), "sample": sample,
            "min_event_time": str(r["min_time"]), "max_event_time": str(r["max_time"]),
            "null_pct": {c: round(100 * r[f"null__{c}"] / rows, 3) for c in cols if rows and r[f"null__{c}"]},
            "distinct": {c: round(r[f"distinct__{c}"] * (scale if c in ("event_id",) else 1)) for c in cols},
            "event_type_pct": {k: round(100 * v / rows, 2) for k, v in types.items()}}


OBS = [("observer", "STRING"), ("run_id", "STRING"), ("date", "STRING"), ("version", "BIGINT"),
       ("operation", "STRING"), ("observed_at", "TIMESTAMP"), ("lag_s", "DOUBLE"), ("profile", "STRING")]


def save(rows: list[dict]) -> None:
    if rows:
        schema = ", ".join(f"{k} {t}" for k, t in OBS)
        spark.createDataFrame([tuple(r[k] for k, _ in OBS) for r in rows], schema) \
            .write.format("delta").mode("append").save(args.observations)


now = datetime.now(timezone.utc)
if args.mode == "bench":
    d = DeltaTable.forPath(spark, args.table).detail().first()
    t0 = time.perf_counter()
    prof = profile(spark.read.format("delta").load(args.table), args.sample)
    emit({"bench": "observer", "table": args.table.rsplit("/", 1)[1], "sample": args.sample,
          "table_bytes": d["sizeInBytes"], "seconds": round(time.perf_counter() - t0, 3), "profile": prof})

elif args.mode == "online":
    exists = DeltaTable.isDeltaTable(spark, args.table)
    df = spark.read.format("delta").load(args.table).where(F.col("date") == args.date) if exists else None
    prof = profile(df) if df is not None else {"rows": 0}
    save([{"observer": "online", "run_id": args.run_id, "date": args.date, "version": None,
           "operation": "staging", "observed_at": now, "lag_s": None, "profile": json.dumps(prof)}])
    emit({"observer": "online", "date": args.date, "profile": prof})

else:  # offline
    state = DeltaTable.isDeltaTable(spark, args.state) and spark.read.format("delta").load(args.state) \
        .orderBy(F.desc("observed_at")).first()
    last = state["last_version"] if state else -1
    history = (DeltaTable.forPath(spark, args.published).history()
               .where(F.col("version") > last).orderBy("version").collect())
    out = []
    for h in history:
        params = h["operationParameters"] or {}
        m = re.search(r"date = '([0-9-]+)'", params.get("predicate", "") or "")
        date = m.group(1) if m else None
        prof = None
        if date:  # профиль партиции, которую затронул коммит, в той версии таблицы
            prof = profile(spark.read.format("delta").option("versionAsOf", h["version"]).load(args.published)
                           .where(F.col("date") == date))
        out.append({"observer": "offline", "run_id": args.run_id, "date": date, "version": h["version"],
                    "operation": h["operation"], "observed_at": now,
                    "lag_s": round((now - h["timestamp"].replace(tzinfo=timezone.utc)).total_seconds(), 1),
                    "profile": json.dumps({"commit_rows": int((h["operationMetrics"] or {}).get("numOutputRows", 0)),
                                           "user_metadata": h["userMetadata"], **(prof or {})})})
    save(out)
    new_last = history[-1]["version"] if history else last
    spark.createDataFrame([{"last_version": new_last, "observed_at": now, "run_id": args.run_id}]) \
        .write.format("delta").mode("append").save(args.state)
    emit({"observer": "offline", "from_version": last + 1, "to_version": new_last, "commits": len(history),
          "observations": [{k: (json.loads(v) if k == "profile" else v) for k, v in o.items() if k != "observed_at"}
                           for o in out]})
