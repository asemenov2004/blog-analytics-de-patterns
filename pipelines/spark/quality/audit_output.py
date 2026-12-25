"""Audit-Write-Audit-Publish, шаг 3 (гл. 9, с. 308, пример 9.3): аудит результата в staging до публикации.

Правила для партиции дня в staging-таблице:
  not_null   в обязательных колонках нет NULL (пример 9.3);
  unique     event_id не повторяется;
  volume     строк не меньше --min-ratio и не больше --max-ratio от медианы опубликованных дней (книга
             приводит именно такую проверку: резкое падение объёма - признак сбоя выше по течению);
  orphans    доля визитов без статьи (category IS NULL) не больше --max-orphan-pct.
Результат пишется в журнал аудитов (Delta quality/audits). С --fail задание падает, публикации не будет.
Для замеров --table <путь> проверяет всю таблицу без даты (volume и orphans пропускаются).
"""
import argparse
import json
import statistics
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session, timer  # noqa: E402

REQUIRED = ["event_id", "event_time", "user_id", "article_id", "event_type"]

p = argparse.ArgumentParser()
p.add_argument("--date")
p.add_argument("--staging", default=f"{LAKE}/quality/staging/visits_enriched")
p.add_argument("--published", default=f"{LAKE}/gold/visits_enriched")
p.add_argument("--table", help="замеры: проверить всю таблицу")
p.add_argument("--min-ratio", type=float, default=0.5)
p.add_argument("--max-ratio", type=float, default=1.5)
p.add_argument("--max-orphan-pct", type=float, default=1.0)
p.add_argument("--audits", default=f"{LAKE}/quality/audits")
p.add_argument("--run-id", default="manual")
p.add_argument("--fail", action="store_true")
args = p.parse_args()

spark = spark_session("audit_output")
t: dict = {}
df = spark.read.format("delta").load(args.table or args.staging)
if args.date:
    df = df.where(F.col("date") == args.date)
has_category = "category" in df.columns

with timer(t, "scan_s"):
    aggs = [F.count("*").alias("rows"), F.countDistinct("event_id").alias("distinct_ids")]
    aggs += [F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in REQUIRED]
    if has_category:
        aggs.append(F.sum(F.col("category").isNull().cast("int")).alias("no_article"))
    s = df.agg(*aggs).first().asDict()

rows = s["rows"]
errors = []
nulls = {c: s[f"null_{c}"] for c in REQUIRED if s[f"null_{c}"]}
if nulls:
    errors.append(f"NULL в обязательных колонках: {nulls}")
if s["distinct_ids"] != rows:
    errors.append(f"повторы event_id: {rows - s['distinct_ids']}")
res = {"audit": "output", "date": args.date, "rows": rows, "duplicates": rows - s["distinct_ids"], "nulls": nulls}
if args.date:
    pub = DeltaTable.isDeltaTable(spark, args.published) and \
        spark.read.format("delta").load(args.published).where(F.col("date") != args.date) \
        .groupBy("date").count().collect()
    ref = statistics.median(r["count"] for r in pub) if pub else None
    res.update(reference_days=len(pub or []), reference_rows=ref, ratio=round(rows / ref, 3) if ref else None)
    if ref and not args.min_ratio <= rows / ref <= args.max_ratio:
        errors.append(f"объём {rows} строк = {rows / ref:.0%} от медианы опубликованных дней ({ref:.0f}), "
                      f"допустимо {args.min_ratio:.0%}–{args.max_ratio:.0%}")
    if has_category:
        pct = round(100 * s["no_article"] / max(rows, 1), 3)
        res.update(no_article=s["no_article"], no_article_pct=pct)
        if pct > args.max_orphan_pct:
            errors.append(f"визитов без статьи {s['no_article']} ({pct}%), допустимо {args.max_orphan_pct}%")
res.update(passed=not errors, errors=errors, **t)
if args.date:
    row = {"run_id": args.run_id, "date": args.date, "stage": "output", "passed": not errors,
           "details": json.dumps(res, ensure_ascii=False, default=str), "audited_at": datetime.now(timezone.utc)}
    spark.createDataFrame([row]).write.format("delta").mode("append").save(args.audits)
emit(res)
if errors and args.fail:
    raise SystemExit("аудит результата не пройден:\n- " + "\n- ".join(errors))
