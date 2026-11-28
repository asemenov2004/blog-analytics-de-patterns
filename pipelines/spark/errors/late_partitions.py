"""Таблица состояний для Dynamic Late Data Integrator (гл. 3, с. 88–95, табл. 3.4, пример 3.16).

Состояние раздела (часа события): время последнего обновления (самое позднее поступление опоздавшей
записи), время последней обработки и флаг «в обработке».

--mode generate: разделы, где последнее обновление позже последней обработки, раздел раньше текущего
                 и ещё не взят в работу → помечаем is_processed = true и возвращаем список.
--mode mark:     после интеграции: last_processed_time = cutoff, is_processed = false.
В DAG задача generate идёт с depends_on_past=True — список выдаёт только один запуск за раз.
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--mode", required=True, choices=["generate", "mark"])
p.add_argument("--cutoff", required=True)
p.add_argument("--current-hour", help="начало текущего часа (для generate)")
p.add_argument("--base", default=f"{LAKE}/errors")
args = p.parse_args()

spark = spark_session(f"late_partitions_{args.mode}")
STATE = f"{args.base}/late_partitions_state"
if not DeltaTable.isDeltaTable(spark, STATE):
    spark.createDataFrame([], "partition TIMESTAMP, last_update_time TIMESTAMP, last_processed_time TIMESTAMP, "
                              "is_processed BOOLEAN").write.format("delta").save(STATE)
state = DeltaTable.forPath(spark, STATE)
cutoff = F.lit(args.cutoff).cast("timestamp")

if args.mode == "generate":
    hour_of = F.to_timestamp(F.concat_ws(" ", "event_date", "event_hour"), "yyyy-MM-dd HH")
    updates = (spark.read.format("delta").load(f"{args.base}/visits_late")
               .where(F.col("kafka_ts") < cutoff)
               .groupBy(hour_of.alias("partition"))
               .agg(F.max("kafka_ts").alias("last_update_time")))
    candidates = (updates.alias("u").join(state.toDF().alias("s"), "partition", "left")
                  .where((F.col("s.last_processed_time").isNull()
                          | (F.col("u.last_update_time") > F.col("s.last_processed_time")))
                         & (F.col("partition") < F.lit(args.current_hour).cast("timestamp"))
                         & ~F.coalesce(F.col("s.is_processed"), F.lit(False)))
                  .select("partition", "u.last_update_time")).cache()
    picked = sorted(r["partition"].isoformat() for r in candidates.collect())
    (state.alias("s").merge(candidates.alias("c"), "s.partition = c.partition")
     .whenMatchedUpdate(set={"is_processed": F.lit(True), "last_update_time": "c.last_update_time"})
     .whenNotMatchedInsert(values={"partition": "c.partition", "last_update_time": "c.last_update_time",
                                   "last_processed_time": F.lit(None).cast("timestamp"),
                                   "is_processed": F.lit(True)}).execute())
    emit({"pattern": "dynamic_late_integrator", "mode": "generate", "cutoff": args.cutoff,
          "partitions": [p_ + "+00:00" for p_ in picked]})
else:
    marked = state.toDF().where("is_processed").count()
    state.update(F.col("is_processed"), {"is_processed": F.lit(False), "last_processed_time": cutoff})
    emit({"pattern": "dynamic_late_integrator", "mode": "mark", "cutoff": args.cutoff, "marked": marked})
