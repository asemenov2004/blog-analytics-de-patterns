"""Сбор результатов лабы 4 и сверка с источниками истины.

python collect_results.py has-batch       есть ли сгенерированные визиты lab04-batch (код возврата)
python collect_results.py dag-xcom <имя>  результаты задач запусков visits_value_daily → runs/<имя>_<дата>.json
python collect_results.py all             итог с проверками → results.json
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
RUNS = HERE / "runs"
sys.path.insert(0, str(ROOT / "generator"))
sys.path.insert(0, str(ROOT / "labs/lab-01-ingestion"))
os.environ.setdefault("S3_ENDPOINT", "http://localhost:18333")
os.environ.setdefault("S3_ACCESS_KEY", "blogdev")
os.environ.setdefault("S3_SECRET_KEY", "blogdev-secret")
import af  # noqa: E402
from blogsim.cli import s3_client  # noqa: E402
from blogsim.config import Connections  # noqa: E402

DAG = "visits_value_daily"


def load(name: str) -> dict:
    return json.loads((RUNS / f"{name}.json").read_text(encoding="utf-8"))


def truth_summary(run: str) -> dict:
    s3 = s3_client(Connections())
    return json.loads(s3.get_object(Bucket="truth", Key=f"runs/{run}/summary.json")["Body"].read())


def has_batch() -> int:
    try:
        return 0 if truth_summary("lab04-batch")["records"] > 0 else 1
    except Exception:  # noqa: BLE001 - нет журнала = данных нет
        return 1


def dag_xcom(name: str) -> None:
    for run in af.runs(DAG):
        date = run["logical_date"][:10]
        out = {"run_id": run["dag_run_id"], "state": run["state"]}
        for task in ("enrich_visits", "cube_daily"):
            line = af.xcom(DAG, run["dag_run_id"], task)
            out[task] = json.loads(line.split("RESULT ", 1)[1]) if line and "RESULT " in str(line) else None
        (RUNS / f"{name}_{date}.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
        print(name, date, run["state"])


def check(checks: list, name: str, ok: bool, detail) -> None:
    checks.append({"check": name, "ok": bool(ok), "detail": detail})


def collect_all() -> None:
    c: list = []
    batch = truth_summary("lab04-batch")
    d1, d2, d2r = load("dims_1"), load("dims_2"), load("dims_2_repeat")
    e1, e2, e2c = load("enrich_1"), load("enrich_2_scd2"), load("enrich_2_current")
    dag17, dag18 = load("dag_2026-12-17"), load("dag_2026-12-18")
    w5, w1 = load("ads_join_5minutes"), load("ads_join_1minute")
    dec, loc = load("decorator"), load("local_agg")
    cube = dag18["cube_daily"]

    check(c, "SCD2: первый снимок — по одной версии на пользователя", d1["versions_total"] == d1["users_in_snapshot"],
          [d1["versions_total"], d1["users_in_snapshot"]])
    check(c, "SCD2: второй снимок добавил версии изменённых и новых",
          d2["versions_total"] == d1["versions_total"] + d2["new_users"] + d2["changed"] and d2["changed"] > 0,
          {k: d2[k] for k in ("new_users", "changed", "deleted", "versions_total", "users_with_history")})
    check(c, "SCD2: повтор того же снимка ничего не меняет",
          (d2r["new_users"], d2r["changed"], d2r["deleted"], d2r["versions_total"]) == (0, 0, 0, d2["versions_total"]),
          {k: d2r[k] for k in ("new_users", "changed", "deleted", "versions_total")})
    check(c, "Static Joiner: висячие ссылки = журнал генератора",
          e1["no_article"] == e1["truth_orphans_in_day"] and e1["orphans_not_in_truth"] == 0
          and e1["truth_orphans_matched"] == 0, {k: e1[k] for k in ("no_article", "truth_orphans_in_day",
                                                                     "orphans_not_in_truth")})
    check(c, "Static Joiner: справочник статей рассылается (BroadcastHashJoin)", e1["broadcast_join"],
          e1["broadcast_join"])
    check(c, "Static Joiner: повтор дня после изменений (SCD2) — тот же результат",
          e2["fingerprint"] == e1["fingerprint"] == dag17["enrich_visits"]["fingerprint"],
          [e1["fingerprint"], e2["fingerprint"], dag17["enrich_visits"]["fingerprint"]])
    check(c, "Static Joiner: текущая версия вместо SCD2 — результат другой",
          e2c["fingerprint"] != e1["fingerprint"], {"no_user_scd2": e2["no_user"], "no_user_current": e2c["no_user"]})
    check(c, "Metadata Decorator: userMetadata в коммите Delta",
          e1["user_metadata"]["run_id"] == "demo-1" and dag18["enrich_visits"]["user_metadata"]["job_version"],
          [e1["user_metadata"], dag18["enrich_visits"]["user_metadata"]])
    rows = dag17["enrich_visits"]["rows"] + dag18["enrich_visits"]["rows"]
    check(c, "Distributed Aggregator: сумма куба = строкам витрины за двое суток",
          cube["cube_visits_sum"] == cube["input_rows"] == rows, [cube["cube_visits_sum"], cube["input_rows"], rows])
    check(c, "Distributed Aggregator: в плане Exchange и частичная агрегация",
          cube["exchange_in_plan"] and cube["partial_agg_in_plan"], cube["plan_lines"][:3])
    check(c, "Перекос: соление выравнивает задачи, результаты трёх способов совпадают",
          cube["results_equal"] and cube["salted"]["max_to_median"] < cube["no_combiner"]["max_to_median"],
          {k: cube[k]["max_to_median"] for k in ("no_combiner", "salted", "partial")})
    st = truth_summary("lab04-events")
    check(c, "Dynamic Joiner: визитов и показов в топике = в журнале генератора",
          w5["ads_messages"] == st["ads"]["impressions"] == w5["truth_pairs"]
          and w5["visits_messages"] == st["records"],
          [w5["visits_messages"], st["records"], w5["ads_messages"], st["ads"]["impressions"]])
    check(c, "Dynamic Joiner: водяной знак 5 мин находит все пары", w5["pairs_correct"] == w5["truth_pairs"],
          {k: w5[k] for k in ("pairs_correct", "truth_pairs", "match_pct", "pairs_wrong")})
    check(c, "Dynamic Joiner: водяной знак 1 мин — меньше пар и меньше состояние",
          w1["match_pct"] < w5["match_pct"] and w1["state_rows_max"] < w5["state_rows_max"],
          {"match_pct": [w1["match_pct"], w5["match_pct"]], "state_rows": [w1["state_rows_max"], w5["state_rows_max"]]})
    check(c, "Metadata Decorator: каждое сообщение с заголовками, пакетов столько же, сколько микропакетов",
          dec["messages"] == dec["input_messages"] == dec["with_job_version"]
          and dec["batches"] == len(dec["per_batch"])
          and sum(dec["per_batch"].values()) == dec["messages"],
          {k: dec[k] for k in ("messages", "input_messages", "with_job_version", "batches")})
    check(c, "Local Aggregator: пользователь ровно в одном разделе Kafka", loc["max_partitions_per_user"] == 1,
          loc["max_partitions_per_user"])
    check(c, "Local Aggregator: без Exchange и без перемешивания, результат = groupBy",
          not loc["exchange_in_local_plan"] and loc["local"]["shuffle_write_bytes"] == 0 and loc["results_equal"]
          and loc["exchange_in_distributed_plan"],
          {"local_shuffle": loc["local"]["shuffle_write_bytes"], "distributed_shuffle":
           loc["distributed"]["shuffle_write_bytes"], "users": loc["users"]})

    out = {"batch": {"records": batch["records"], "orphan_article": batch["defects"].get("orphan_article")},
           "checks": c, "passed": sum(x["ok"] for x in c), "total": len(c)}
    (HERE / "results.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    for x in c:
        print("OK  " if x["ok"] else "FAIL", x["check"])
    print(f"проверок пройдено: {out['passed']} из {out['total']}")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "all"
    if cmd == "has-batch":
        sys.exit(has_batch())
    elif cmd == "dag-xcom":
        dag_xcom(sys.argv[2])
    else:
        collect_all()
