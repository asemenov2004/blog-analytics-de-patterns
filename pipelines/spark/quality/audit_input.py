"""Audit-Write-Audit-Publish, шаг 1 (гл. 9, с. 308, пример 9.2): аудит входных файлов дня до обработки.

Правила (все ошибки собираются в один список, как в примере 9.2):
  hours      есть все 24 часовые партиции с маркером _SUCCESS;
  size       объём JSON не меньше --min-bytes;
  lines      строк не меньше --min-lines;
  json       доля строк, которые не разбираются по схеме визита (event_id, event_time, user_id),
             не больше --max-invalid-pct.
Результат пишется в журнал аудитов (Delta quality/audits). С --fail задание падает при ошибках, и
DAG не доходит до записи. Для замеров --hours N --start берёт N часов подряд вместо одного дня.
"""
import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, LANDING, emit, list_files, spark_session, timer  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--date")
p.add_argument("--start", help="замеры: первый час YYYY-MM-DDTHH")
p.add_argument("--hours", type=int, default=24)
p.add_argument("--min-bytes", type=int, default=30 * 1024 ** 2)
p.add_argument("--min-lines", type=int, default=100_000)
p.add_argument("--max-invalid-pct", type=float, default=1.0)
p.add_argument("--audits", default=f"{LAKE}/quality/audits")
p.add_argument("--run-id", default="manual")
p.add_argument("--fail", action="store_true")
args = p.parse_args()

t0 = datetime.fromisoformat(args.start) if args.start else datetime.fromisoformat(args.date)
hours = [t0 + timedelta(hours=i) for i in range(args.hours)]
dirs = [f"{LANDING}/visits/date={h:%Y-%m-%d}/hour={h:%H}" for h in hours]

spark = spark_session("audit_input")
t: dict = {}
with timer(t, "list_s"):
    files = [(path, size) for d in dirs for path, size in list_files(spark, d)]
data = [(path, size) for path, size in files if path.endswith(".jsonl")]
have_success = {path.rsplit("/", 1)[0] for path, _ in files if path.endswith("_SUCCESS")}
missing = [d.split("visits/")[1] for d in dirs if d not in have_success]
size = sum(s for _, s in data)

with timer(t, "scan_s"):
    raw = spark.read.text([path for path, _ in data]) if data else None
    # строка годится, если разбирается по схеме визита: event_id есть, event_time - время, user_id - число
    v = F.from_json("value", "event_id STRING, event_time TIMESTAMP, user_id BIGINT")
    stats = raw.select(v.alias("v")).select(
        F.count("*").alias("lines"),
        F.sum(F.when(F.col("v.event_id").isNull() | F.col("v.event_time").isNull() | F.col("v.user_id").isNull(), 1)
              .otherwise(0)).alias("invalid"),
    ).first() if raw is not None else {"lines": 0, "invalid": 0}
lines, invalid = int(stats["lines"]), int(stats["invalid"] or 0)
invalid_pct = round(100 * invalid / lines, 3) if lines else 100.0

errors = []
if missing:
    errors.append(f"нет партиций или маркера _SUCCESS: {len(missing)} из {len(dirs)} ({', '.join(missing[:3])}...)")
if size < args.min_bytes:
    errors.append(f"мало данных: {size} байт при минимуме {args.min_bytes}")
if lines < args.min_lines:
    errors.append(f"мало строк: {lines} при минимуме {args.min_lines}")
if invalid_pct > args.max_invalid_pct:
    errors.append(f"строк, которые не разбираются как визит: {invalid} ({invalid_pct}%), "
                  f"допустимо {args.max_invalid_pct}%")

res = {"audit": "input", "date": args.date or args.start, "hours": len(dirs), "files": len(data),
       "bytes": size, "lines": lines, "invalid_lines": invalid, "invalid_pct": invalid_pct,
       "missing_partitions": len(missing), "passed": not errors, "errors": errors, **t}
if args.date:  # замеры в журнал не пишутся
    row = {"run_id": args.run_id, "date": args.date, "stage": "input", "passed": not errors,
           "details": json.dumps(res, ensure_ascii=False), "audited_at": datetime.now(timezone.utc)}
    spark.createDataFrame([row]).write.format("delta").mode("append").save(args.audits)
emit(res)
if errors and args.fail:
    raise SystemExit("аудит входа не пройден:\n- " + "\n- ".join(errors))
