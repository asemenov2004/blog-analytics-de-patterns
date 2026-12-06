"""Stateful Merger (гл. 4, с. 120): изменения пользователей из CDC → Delta silver/users.

Запуск на каждый двухминутный интервал создаёт демо-скрипт (`airflow dags trigger --logical-date`),
бэкфилл — очистка уже прошедших запусков (`airflow tasks clear`). Расписания нет специально:
интервалы демо привязаны к реальному времени изменений в Postgres, и планировщик не должен
запускать их раньше, чем изменения доедут до bronze.
Шаги рисунка 4.5 выполняет одна Spark-джоба: восстановление при бэкфилле → MERGE → запись версии
в таблицу состояний silver/users_versions. Порядок важен (бэкфилл интервала 2 раньше 3), поэтому
depends_on_past и один активный запуск.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag

from lab_common.spark import SparkJob


@dag(schedule=None, start_date=datetime(2026, 12, 6), catchup=False, max_active_runs=1,
     default_args={"retries": 0, "depends_on_past": True}, tags=["lab03", "stateful_merger"], doc_md=__doc__)
def users_silver_merge():
    SparkJob(task_id="restore_merge_record", script="idempotency/users_merge.py",
             args="--mode stateful --interval-min 2 --execution-time {{ logical_date.isoformat() }}")


users_silver_merge()
