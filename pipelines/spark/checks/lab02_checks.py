"""Сверка лабы 2 с ground truth генератора. Печатает RESULT {json}.

Ожидаемый исход каждой доставленной записи считается по журналу дефектов blogsim с тем же
приоритетом, что и в обработке: брак → фильтры → опоздание → дубль → чистая.

spark-submit lab02_checks.py --run lab02-stream --base s3a://lake/errors
"""
import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

MALFORMED_TO_REASON = {"truncated_json": "invalid_json", "missing_event_id": "missing_event_id",
                       "missing_event_time": "missing_event_time", "bad_timestamp": "invalid_event_time",
                       "user_id_not_int": "invalid_user_id"}
GRACE = timedelta(minutes=11)

p = argparse.ArgumentParser()
p.add_argument("--run", required=True, help="run_id генератора")
p.add_argument("--base", default=f"{LAKE}/errors")
args = p.parse_args()
spark = spark_session("lab02_checks")
res: dict = {}


def load(name):
    return spark.read.format("delta").load(f"{args.base}/{name}")


summary = json.loads(spark.sparkContext.wholeTextFiles(f"s3a://truth/runs/{args.run}/summary.json").first()[1])
log = spark.read.json(f"s3a://truth/runs/{args.run}/defects.jsonl")
d = F.col("defects")
has = lambda k: F.array_contains(d, k)  # noqa: E731
expected = log.select(
    F.when(has("malformed"), F.concat(F.lit("dlq:"), F.col("malformed_kind")))
    .when(has("bot"), "filtered:bot_user_agent")
    .when(has("orphan_article"), "filtered:unknown_article")
    .when(has("late"), "late")
    .when(has("duplicate"), "duplicate")
    .otherwise("clean").alias("outcome"))
exp = {r["outcome"]: r["count"] for r in expected.groupBy("outcome").count().collect()}
exp_dlq = {MALFORMED_TO_REASON[k[4:]]: v for k, v in exp.items() if k.startswith("dlq:")}
exp_filtered = {k[9:]: v for k, v in exp.items() if k.startswith("filtered:")}
records = summary["records"]
exp_clean = records - sum(exp_dlq.values()) - sum(exp_filtered.values()) - exp.get("late", 0) - exp.get("duplicate", 0)

# ------------------------------------------------------------------ факт
metrics = load("batch_metrics").agg(*[F.sum(c).alias(c) for c in (
    "total", "dead_letter", "filtered", "late", "dup_in_batch", "dup_across", "clean")], F.count("*").alias("batches"))
m = metrics.first().asDict()
dlq = load("dead_letter")
act_dlq = {r["dlq_reason"]: r["count"] for r in dlq.groupBy("dlq_reason").count().collect()}
act_filtered = {r["filter_flag"]: r["rows"] for r in
                load("filter_stats").groupBy("filter_flag").agg(F.sum("rows").alias("rows")).collect()
                if r["filter_flag"] != "passed"}
clean, late = load("visits_clean"), load("visits_late")
res["outcomes"] = {
    "records": {"expected": records, "actual": m["total"]},
    "dead_letter": {"expected": exp_dlq, "actual": act_dlq},
    "filtered": {"expected": exp_filtered, "actual": act_filtered},
    "late": {"expected": exp.get("late", 0), "actual": late.count()},
    "duplicates": {"expected": exp.get("duplicate", 0), "actual": m["dup_in_batch"] + m["dup_across"],
                   "in_batch": m["dup_in_batch"], "across_batches": m["dup_across"]},
    "clean": {"expected": exp_clean, "actual": clean.count()},
}
res["all_match"] = all(v["expected"] == v["actual"] for v in res["outcomes"].values())

# «Опоздание» в журнале генератора — задержка доставки ≥ late_min_delay_s. В обработке — event_time левее
# водяного знака батча. Обычно это одно и то же, но водяной знак двигается только вместе с обработкой:
# после простоя задания первый батч видит застывший водяной знак и принимает часть «опоздавших» как
# своевременные. Поэтому проверяем само правило и отдельно объясняем расхождения с журналом.
wm = load("batch_metrics").select("batch_id", (F.col("watermark_ms") / 1000).cast("timestamp").alias("wm"))
late_truth = (log.where(has("late") & ~has("malformed") & ~has("bot") & ~has("orphan_article"))
              .select("event_id").distinct())
accepted = (clean.join(late_truth, "event_id").join(wm, "batch_id")
            .groupBy("batch_id").count().orderBy("batch_id").collect())
res["watermark_rule"] = {
    "clean_left_of_watermark": clean.join(wm, "batch_id").where(F.col("event_time") < F.col("wm")).count(),
    "late_right_of_watermark": late.join(wm, "batch_id").where(F.col("event_time") >= F.col("wm")).count(),
    "truth_late_accepted_as_ontime": {str(r["batch_id"]): r["count"] for r in accepted},
}
n_acc = sum(res["watermark_rule"]["truth_late_accepted_as_ontime"].values())
out = res["outcomes"]
res["all_match_with_watermark"] = (
    all(v["expected"] == v["actual"] for k, v in out.items() if k not in ("late", "clean"))
    and out["late"]["actual"] == out["late"]["expected"] - n_acc
    and out["clean"]["actual"] == out["clean"]["expected"] + n_acc
    and res["watermark_rule"]["clean_left_of_watermark"] == 0
    and res["watermark_rule"]["late_right_of_watermark"] == 0)
res["integrity"] = {
    "clean_unique_event_ids": clean.select("event_id").distinct().count() == clean.count(),
    "dead_letter_unique_offsets": dlq.select("kafka_partition", "kafka_offset").distinct().count() == dlq.count(),
    "batches": m["batches"],
    "dedup_state_keys_left": load("dedup_state").count(),
}

# ------------------------------------------------------------------ витрины по часам
truth_hours = summary["visits_by_event_hour"]  # "YYYY-MM-DDTHH" → визитов
hour_of = F.date_format(F.to_timestamp(F.concat_ws(" ", "event_date", "event_hour"), "yyyy-MM-dd HH"),
                        "yyyy-MM-dd'T'HH")
online = {}
for h in truth_hours:
    cutoff = datetime.fromisoformat(h + ":00:00+00:00") + timedelta(hours=1) + GRACE
    online[h] = clean.where((hour_of == h) & (F.col("kafka_ts") < F.lit(cutoff.isoformat()).cast("timestamp"))).count()
views = {"expected": truth_hours, "online": online}
for name in ("static", "dynamic"):
    path = f"{args.base}/gold_visits_hourly_{name}"
    try:
        views[name] = {r["h"]: r["visits"] for r in spark.read.format("delta").load(path)
                       .select(F.date_format("event_hour", "yyyy-MM-dd'T'HH").alias("h"), "visits").collect()}
    except Exception:  # noqa: BLE001 — витрины ещё нет (джоба запущена до DAG'ов)
        views[name] = None
res["hourly"] = views


def same_as_truth(view: dict) -> bool:
    """Совпадение по часам эталона; лишние часы (до начала и после конца потока) должны быть нулевыми."""
    return (all(view.get(h, 0) == n for h, n in truth_hours.items())
            and all(n == 0 for h, n in view.items() if h not in truth_hours))


res["hourly_match"] = {k: same_as_truth(v) for k, v in views.items() if k != "expected" and v is not None}
late_delay = late.select(((F.col("kafka_ts").cast("double") - F.col("event_time").cast("double")) / 60).alias("m"))
res["late_delay_min"] = dict(zip(("p50", "p95", "max"), [round(x, 1) for x in
                                                         late_delay.approxQuantile("m", [0.5, 0.95, 1.0], 0.01)]))
emit(res)
