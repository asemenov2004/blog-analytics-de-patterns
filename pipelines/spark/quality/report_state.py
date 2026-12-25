"""Срез состояния лабы 5 для demo/collect_results: журнал аудитов, наблюдения, партиции и история витрины."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import LAKE, emit, spark_session  # noqa: E402

spark = spark_session("report_state")
Q = f"{LAKE}/quality"


def delta(path: str):
    return spark.read.format("delta").load(path) if DeltaTable.isDeltaTable(spark, path) else None


audits = delta(f"{Q}/audits")
obs = delta(f"{Q}/observations")
gold = f"{LAKE}/gold/visits_enriched"
staging = delta(f"{Q}/staging/visits_enriched")
hist = DeltaTable.forPath(spark, gold).history().orderBy("version").collect()
props = DeltaTable.forPath(spark, gold).detail().first()["properties"]
emit({
    "audits": [{**r.asDict(), "details": json.loads(r["details"]), "audited_at": str(r["audited_at"])}
               for r in audits.orderBy("audited_at").collect()] if audits else [],
    "observations": [{**r.asDict(), "profile": json.loads(r["profile"]), "observed_at": str(r["observed_at"])}
                     for r in obs.orderBy("observed_at", "version").collect()] if obs else [],
    "gold_partitions": {r["date"]: r["count"] for r in spark.read.format("delta").load(gold)
                        .groupBy("date").count().orderBy("date").collect()},
    "staging_partitions": {r["date"]: r["count"] for r in staging.groupBy("date").count().orderBy("date").collect()}
    if staging else {},
    "gold_history": [{"version": h["version"], "timestamp": str(h["timestamp"]), "operation": h["operation"],
                      "predicate": (h["operationParameters"] or {}).get("predicate"),
                      "rows": (h["operationMetrics"] or {}).get("numOutputRows"), "user_metadata": h["userMetadata"]}
                     for h in hist],
    "gold_constraints": {k: v for k, v in props.items() if k.startswith("delta.constraints.")},
    "gold_max_event_time": str(spark.read.format("delta").load(gold).agg(F.max("event_time")).first()[0]),
})
