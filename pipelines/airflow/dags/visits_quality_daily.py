"""Лаба 5 (гл. 9, качество данных): Audit-Write-Audit-Publish для суточной витрины визитов.

  audit_input    аудит файлов дня в landing (партиции, объём, строки, доля битых строк), пример 9.2;
  write_staging  обогащение дня (Static Joiner лабы 4) в staging-таблицу, витрина не трогается;
  audit_output   аудит staging: NULL, повторы event_id, объём к медиане опубликованных дней, висячие ссылки;
  publish        перезапись партиции дня в gold/visits_enriched; ограничения витрины (Constraints
                 Enforcer) проверяются при этой записи;
  observe        Online Observer: профиль staging-партиции параллельно аудиту, trigger_rule=all_done -
                 наблюдение пишется и тогда, когда аудит упал. Отдельная ветка - как в примере 9.25.
Упавший аудит останавливает ветку записи: в витрину попадают только проверенные данные.
Запуски на каждый день создаёт demo.sh, расписания нет. День передаётся параметром date, а не логической
датой: Airflow не запускает задачи с логической датой в будущем, а сутки генератора могут быть и такими.
Без параметра берётся день логической даты.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import Param, dag

from lab_common.spark import SparkJob

DAY = "{{ params.date or ds }}"
RUN = "--run-id {{ run_id | replace(':', '_') | replace('+', '_') }}"


@dag(schedule=None, start_date=datetime(2026, 12, 20), catchup=False,
     max_active_runs=1, default_args={"retries": 0},
     params={"date": Param(None, type=["null", "string"], format="date", description="день визитов")},
     tags=["lab05", "audit_write_audit_publish", "online_observer"], doc_md=__doc__)
def visits_quality_daily():
    audit_in = SparkJob(task_id="audit_input", script="quality/audit_input.py",
                        args=f"--date {DAY} {RUN} --fail")
    write = SparkJob(task_id="write_staging", script="value/enrich_visits.py",
                     args=f"--date {DAY} {RUN} --output s3a://lake/quality/staging/visits_enriched")
    audit_out = SparkJob(task_id="audit_output", script="quality/audit_output.py",
                         args=f"--date {DAY} {RUN} --fail")
    publish = SparkJob(task_id="publish", script="quality/publish.py", args=f"--date {DAY} {RUN}")
    observe = SparkJob(task_id="observe", script="quality/observe.py",
                       args=f"--mode online --date {DAY} {RUN}", trigger_rule="all_done")
    audit_in >> write >> [audit_out, observe]
    audit_out >> publish


visits_quality_daily()
