"""Constraints Enforcer (гл. 9, с. 316, пример 9.6): ограничения витрины в самом хранилище (Delta).

  --action add      семь CHECK: обязательные event_id, event_time, user_id, известный тип события и
                    устройство, положительный user_id, разумное время. Повторный вызов ничего не меняет.
                    NOT NULL в открытом Delta Lake задаётся только при создании таблицы (как в примере 9.6),
                    на готовой колонке ALTER … SET NOT NULL отклоняется, поэтому обязательность - тоже CHECK.
  --action violate  попытки дописать пакет из --rows хороших строк и одной плохой, по одной на каждое
                    ограничение: запись отклоняется целиком (всё или ничего), версия таблицы не меняется.
  --action drop     снять ограничения (сброс лабы).
  --action bench    замер: запись таблицы silver_{h}h лабы 3 в таблицу без ограничений, с ограничениями
                    и с одной плохой строкой в пакете; варианты чередуются --rounds раз в одной сессии
                    после общего прогрева.
"""
import argparse
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

CHECKS = {
    "event_id_present": "event_id IS NOT NULL",
    "event_time_present": "event_time IS NOT NULL",
    "user_id_present": "user_id IS NOT NULL",
    "event_type_known": "event_type IN ('page_view', 'click')",
    "user_id_positive": "user_id > 0",
    "event_time_sane": "event_time >= '2020-01-01' AND event_time < '2030-01-01'",
    "device_type_known": "device_type IS NULL OR device_type IN ('desktop', 'mobile', 'tablet')",
}
# плохая строка для каждого ограничения: колонка, значение, тип
BAD = {"event_id_present": ("event_id", None, "string"),
       "event_time_present": ("event_time", None, "timestamp"),
       "user_id_present": ("user_id", None, "bigint"),
       "event_type_known": ("event_type", "hack", "string"),
       "user_id_positive": ("user_id", -1, "bigint"),
       "event_time_sane": ("event_time", "1999-12-31 00:00:00", "timestamp"),
       "device_type_known": ("device_type", "smart_fridge", "string")}

p = argparse.ArgumentParser()
p.add_argument("--action", choices=["add", "violate", "drop", "bench"], required=True)
p.add_argument("--table", default=f"{LAKE}/gold/visits_enriched")
p.add_argument("--date", default="2026-12-17", help="violate: откуда взять хорошие строки")
p.add_argument("--rows", type=int, default=10_000)
p.add_argument("--hours", type=int)
p.add_argument("--rounds", type=int, default=5)
args = p.parse_args()

spark = spark_session("constraints")


def sql_table(path: str) -> str:
    return f"delta.`{path}`"


def existing(path: str) -> set[str]:
    props = DeltaTable.forPath(spark, path).detail().first()["properties"]
    return {k.split(".", 2)[2] for k in props if k.startswith("delta.constraints.")}


def add(path: str, checks: dict[str, str]) -> list[str]:
    added = []
    have = existing(path)
    for name, expr in checks.items():
        if name not in have:
            spark.sql(f"ALTER TABLE {sql_table(path)} ADD CONSTRAINT {name} CHECK ({expr})")
            added.append(name)
    return added


def error_class(e: Exception) -> str:
    msg = str(e)
    for code in ("DELTA_VIOLATE_CONSTRAINT_WITH_VALUES", "DELTA_NOT_NULL_CONSTRAINT_VIOLATED"):
        if code in msg:
            return code
    return msg.splitlines()[0][:200]


if args.action == "add":
    added = add(args.table, CHECKS)
    emit({"action": "add", "added_checks": added, "constraints": sorted(existing(args.table)),
          "version": DeltaTable.forPath(spark, args.table).history(1).first()["version"]})

elif args.action == "drop":
    for name in existing(args.table):
        spark.sql(f"ALTER TABLE {sql_table(args.table)} DROP CONSTRAINT IF EXISTS {name}")
    emit({"action": "drop", "constraints": sorted(existing(args.table))})

elif args.action == "violate":
    table = DeltaTable.forPath(spark, args.table)
    good = spark.read.format("delta").load(args.table).where(F.col("date") == args.date).limit(args.rows).cache()
    good.count()
    out = []
    for name, (col, value, typ) in BAD.items():
        before_v, before_n = table.history(1).first()["version"], spark.read.format("delta").load(args.table).count()
        bad = good.limit(1).withColumn(col, F.lit(value).cast(typ))
        t0 = time.perf_counter()
        try:
            good.unionByName(bad).write.format("delta").mode("append").save(args.table)
            outcome, fired = "записано", None
        except Exception as e:  # noqa: BLE001 - ожидаемый отказ записи
            outcome = error_class(e)
            m = re.search(r"CHECK constraint (\w+)", str(e))
            fired = m.group(1) if m else None
        out.append({"constraint": name, "bad_value": f"{col} = {bad.select(col).first()[0]}",
                    "batch_rows": args.rows + 1, "outcome": outcome, "fired": fired,
                    "seconds": round(time.perf_counter() - t0, 2),
                    "version_before": before_v, "version_after": table.history(1).first()["version"],
                    "rows_before": before_n, "rows_after": spark.read.format("delta").load(args.table).count()})
    emit({"action": "violate", "attempts": out})

else:  # bench
    src = f"{LAKE}/bench03/silver_{args.hours}h"
    df = spark.read.format("delta").load(src).withColumn("device_type", F.lit("desktop"))
    bad = df.unionByName(df.limit(1).withColumn("event_type", F.lit("hack")))
    stamp = int(time.time())

    tables = {k: f"{LAKE}/quality/bench/constraints_{args.hours}h_{stamp}_{k}" for k in ("plain", "checked")}
    for path in tables.values():
        df.limit(0).write.format("delta").save(path)
    add(tables["checked"], CHECKS)

    def write(kind: str, batch) -> dict:
        """Дозапись пакета в таблицу; время считается только для самой записи."""
        path = tables[kind]
        before = spark.read.format("delta").load(path).count()
        t0 = time.perf_counter()
        try:
            batch.write.format("delta").mode("append").save(path)
            outcome = "записано"
        except Exception as e:  # noqa: BLE001 - для плохого пакета отказ ожидаем
            outcome = error_class(e)
        seconds = round(time.perf_counter() - t0, 3)
        return {"seconds": seconds, "outcome": outcome,
                "rows_written": spark.read.format("delta").load(path).count() - before}

    # прогрев: файлы источника в кэш диска, JVM и оба пути записи на маленьком пакете
    df.write.format("noop").mode("overwrite").save()
    for kind in tables:
        write(kind, df.limit(10_000))
    runs = {"plain": [], "checked": [], "bad": []}
    for i in range(args.rounds):  # порядок вариантов чередуется
        for kind in ("plain", "checked") if i % 2 == 0 else ("checked", "plain"):
            runs[kind].append(write(kind, df))
        runs["bad"].append(write("checked", bad))
    emit({"bench": "constraints", "hours": args.hours, "rows": spark.read.format("delta").load(src).count(),
          "table_bytes": DeltaTable.forPath(spark, src).detail().first()["sizeInBytes"], "runs": runs})
