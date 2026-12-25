"""Лаба 4 (гл. 5, ценность данных): суточная витрина визитов.

  enrich_visits  Static Joiner: визиты дня × статьи (broadcast) × пользователи SCD2 на момент визита;
                 в коммит Delta пишется userMetadata (Metadata Decorator): run_id, версия задания.
  cube_daily     Distributed Aggregator: куб дата × страна × устройство × категория и перекос по статьям.
Справочники (silver/dim_articles, silver/users_scd2) обновляет отдельная джоба dims_snapshot.py:
снимок OLTP нельзя сделать «задним числом», поэтому бэкфилл этого DAG только перечитывает SCD2,
а версия пользователя выбирается по времени визита - повтор дня даёт тот же результат.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag

from lab_common.spark import SparkJob


@dag(schedule="@daily", start_date=datetime(2026, 12, 17), end_date=datetime(2026, 12, 18), catchup=False,
     max_active_runs=1, default_args={"retries": 0}, tags=["lab04", "static_joiner", "distributed_aggregator"],
     doc_md=__doc__)
def visits_value_daily():
    enrich = SparkJob(task_id="enrich_visits", script="value/enrich_visits.py",
                      args="--date {{ ds }} --run-id {{ run_id | replace(':', '_') }} "
                           "--truth s3a://truth/runs/lab04-batch/defects.jsonl")
    cube = SparkJob(task_id="cube_daily", script="value/cube_daily.py")
    enrich >> cube


visits_value_daily()
