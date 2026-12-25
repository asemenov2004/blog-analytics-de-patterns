"""Лаба 5: Offline Observer (гл. 9, с. 329) - наблюдение за витриной отдельно от конвейера.

Читает историю коммитов gold/visits_enriched с версии, на которой остановился в прошлый раз, и пишет
по наблюдению на каждый коммит: операция, строки, userMetadata (run_id из Metadata Decorator лабы 4),
задержка от коммита до наблюдения, профиль затронутой партиции. Конвейер визитов он не ждёт и не блокирует.
"""
from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag

from lab_common.spark import SparkJob


@dag(schedule=None, start_date=datetime(2026, 12, 20), catchup=False, max_active_runs=1,
     default_args={"retries": 0}, tags=["lab05", "offline_observer"], doc_md=__doc__)
def visits_observer_offline():
    SparkJob(task_id="observe_offline", script="quality/observe.py",
             args="--mode offline --run-id {{ run_id | replace(':', '_') | replace('+', '_') }}")


visits_observer_offline()
