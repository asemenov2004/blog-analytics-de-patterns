"""Сброс витрины к состоянию после лабы 4: снять ограничения и удалить дни лабы 5 (с 2026-12-20)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

spark = spark_session("reset_gold")
gold = f"{LAKE}/gold/visits_enriched"
t = f"delta.`{gold}`"
props = DeltaTable.forPath(spark, gold).detail().first()["properties"]
for k in props:
    if k.startswith("delta.constraints."):
        spark.sql(f"ALTER TABLE {t} DROP CONSTRAINT IF EXISTS {k.split('.', 2)[2]}")
DeltaTable.forPath(spark, gold).delete("date >= '2026-12-20'")
emit({"reset": gold, "dates": sorted(r["date"] for r in spark.read.format("delta").load(gold)
                                     .select("date").distinct().collect())})
