"""Audit-Write-Audit-Publish, шаг 4: публикация проверенной партиции из staging в витрину.

Партиция дня копируется из staging в gold/visits_enriched перезаписью только этой партиции (replaceWhere):
повтор публикации идемпотентен. В коммит пишется userMetadata: run_id и отметка, что данные прошли аудит.
Ограничения витрины (Constraints Enforcer, constraints.py) проверяются здесь же, при записи.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session, timer  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--date", required=True)
p.add_argument("--staging", default=f"{LAKE}/quality/staging/visits_enriched")
p.add_argument("--published", default=f"{LAKE}/gold/visits_enriched")
p.add_argument("--run-id", default="manual")
args = p.parse_args()

spark = spark_session("publish")
t: dict = {}
day = spark.read.format("delta").load(args.staging).where(F.col("date") == args.date)
with timer(t, "publish_s"):
    (day.write.format("delta").mode("overwrite").option("replaceWhere", f"date = '{args.date}'")
     .option("userMetadata", json.dumps({"run_id": args.run_id, "audited": True, "source": "staging"}))
     .save(args.published))
last = DeltaTable.forPath(spark, args.published).history(1).first()
emit({"step": "publish", "date": args.date, "rows": spark.read.format("delta").load(args.published)
      .where(F.col("date") == args.date).count(), "version": last["version"],
      "user_metadata": json.loads(last["userMetadata"]), **t})
