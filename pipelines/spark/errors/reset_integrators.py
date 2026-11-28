"""Сброс результатов интеграторов перед повторным прогоном DAG'ов.

Почасовые витрины и таблица состояний перезаписываются пустыми (история Delta остаётся, файлы
не удаляются). Нужно, если прогон интеграторов прервался: итог часа в Static — то, что записал последний
запуск, а в Dynamic недоработанные разделы остаются помеченными «в обработке».
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--base", default=f"{LAKE}/errors")
args = p.parse_args()
spark = spark_session("reset_integrators")
reset = []
for name in ("gold_visits_hourly_static", "gold_visits_hourly_dynamic", "late_partitions_state"):
    path = f"{args.base}/{name}"
    if DeltaTable.isDeltaTable(spark, path):
        df = spark.read.format("delta").load(path)
        df.limit(0).write.format("delta").mode("overwrite").save(path)
        reset.append(name)
emit({"pattern": "reset_integrators", "reset": reset})
