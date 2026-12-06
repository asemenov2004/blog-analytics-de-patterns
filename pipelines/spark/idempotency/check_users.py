"""Сверка silver/users с эталоном: снимками таблицы users в Postgres (схема lab03_truth).

--pair <путь Delta>@<версия>=<таблица-эталон>: сколько строк совпало, не хватает, лишних и отличается.
--versions <путь>: для каждой записи таблицы состояний сравнить её версию с эталоном
lab03_truth.users_<HHMM> (HHMM — время начала интервала).
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import emit, jdbc_options, spark_session  # noqa: E402

COLS = ["user_id", "email", "first_name", "last_name", "country"]
p = argparse.ArgumentParser()
p.add_argument("--pair", action="append", default=[])
p.add_argument("--versions")
p.add_argument("--target", default="s3a://lake/silver/users")
args = p.parse_args()
spark = spark_session("check_users")


def truth(table: str):
    return spark.read.format("jdbc").options(**jdbc_options()).option("dbtable", table).load().select(*COLS)


def compare(path: str, version: int, table: str) -> dict:
    got = spark.read.format("delta").option("versionAsOf", version).load(path).select(*COLS)
    exp = truth(table)
    j = got.alias("g").join(exp.alias("e"), "user_id", "full_outer")
    diff = [F.coalesce((F.col(f"g.{c}") != F.col(f"e.{c}")), F.lit(False)) for c in COLS[1:]]
    r = j.agg(F.sum(F.when(F.col("e.email").isNull(), 1).otherwise(0)).alias("extra"),
              F.sum(F.when(F.col("g.email").isNull(), 1).otherwise(0)).alias("missing"),
              F.sum(F.when(F.col("g.email").isNotNull() & F.col("e.email").isNotNull()
                           & F.greatest(*diff), 1).otherwise(0)).alias("different")).first()
    return {"path": path, "version": version, "truth": table, "rows": got.count(), "truth_rows": exp.count(),
            "extra": r["extra"], "missing": r["missing"], "different": r["different"]}


out = []
for pair in args.pair:
    left, table = pair.split("=")
    path, version = left.rsplit("@", 1)
    out.append(compare(path, int(version), table))
if args.versions:
    for r in spark.read.format("delta").load(args.versions).orderBy("execution_time").collect():
        hhmm = r.execution_time[11:16].replace(":", "")
        out.append({"execution_time": r.execution_time,
                    **compare(args.target, r.delta_table_version, f"lab03_truth.users_{hhmm}")})
emit({"pattern": "check_users", "checks": out})
