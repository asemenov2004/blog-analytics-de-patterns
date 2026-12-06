"""Интеграторы запоздалых данных (гл. 3): почасовая витрина визитов из лабы 2.

visits_stats_static  — Static Late Data Integrator (с. 83): после текущего часа каждый запуск
                        перерабатывает фиксированное окно LOOKBACK часов назад (Dynamic Task Mapping,
                        примеры 3.12–3.14). Опоздания старше окна теряются — это свойство паттерна.
visits_stats_dynamic — Dynamic Late Data Integrator (с. 88): таблица состояний разделов говорит,
                        какие часы получили опоздавшие записи после последней обработки; перерабатываются
                        только они. Генератор списка — depends_on_past=True (пример 3.20).

Час закрывается, когда watermark (5 минут) гарантированно прошёл его конец: cutoff = конец интервала
+ 11 минут. Все задачи читают только записи, доставленные до cutoff, — поэтому бэкфилл задним числом
ведёт себя так же, как ежечасные запуски в реальном времени.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

from lab_common.spark import SparkJob, parse_result

LOOKBACK = 2
GRACE = timedelta(minutes=11)
HOURLY = CronDataIntervalTimetable("@hourly", timezone="UTC")
HOUR = "{{ data_interval_start.isoformat() }}"
CUTOFF = "{{ (data_interval_end + macros.timedelta(minutes=11)).isoformat() }}"
# Демо-период данных лабы (blogsim stream --start 2026-11-27T00:00Z, 5 модельных часов). end_date не даёт
# планировщику запустить прогон «на сейчас»: иначе динамический интегратор пометил бы все разделы обработанными.
COMMON = {"schedule": HOURLY, "start_date": datetime(2026, 11, 27), "end_date": datetime(2026, 11, 27, 6),
          "catchup": False, "max_active_runs": 1}  # Delta на S3 — один писатель, ADR-0005


def stats_args(table: str, hour: datetime, cutoff: datetime, with_late: bool) -> str:
    return (f"--table {table} --hour {hour.isoformat()} --cutoff {cutoff.isoformat()}"
            + (" --with-late" if with_late else ""))


with DAG("visits_stats_static", tags=["lab02", "static_late_data_integrator"], doc_md=__doc__, **COMMON):
    current = SparkJob(task_id="process_current_hour", script="errors/hourly_stats.py",
                       args=f"--table static --hour {HOUR} --cutoff {CUTOFF}")

    @task
    def generate_backfilling_runs() -> list[str]:
        ctx = get_current_context()
        start, cutoff = ctx["data_interval_start"], ctx["data_interval_end"] + GRACE
        return [stats_args("static", start - timedelta(hours=k), cutoff, True) for k in range(LOOKBACK, 0, -1)]

    runs = generate_backfilling_runs()
    current >> runs
    # max_active_tis_per_dagrun=1: часы пишутся в одну Delta-таблицу на S3, писатель должен быть один (ADR-0005)
    SparkJob.partial(task_id="integrate_late_data", script="errors/hourly_stats.py",
                     max_active_tis_per_dagrun=1).expand(args=runs)


with DAG("visits_stats_dynamic", tags=["lab02", "dynamic_late_data_integrator"], doc_md=__doc__, **COMMON):
    current = SparkJob(task_id="process_current_hour", script="errors/hourly_stats.py",
                       args=f"--table dynamic --hour {HOUR} --cutoff {CUTOFF}")
    late = SparkJob(task_id="get_late_partitions_and_mark_them_as_being_processed",
                    script="errors/late_partitions.py", depends_on_past=True,
                    args=f"--mode generate --current-hour {HOUR} --cutoff {CUTOFF}")

    @task
    def generate_backfilling_runs(result_line: str) -> list[str]:
        cutoff = get_current_context()["data_interval_end"] + GRACE
        return [stats_args("dynamic", datetime.fromisoformat(p), cutoff, True)
                for p in parse_result(result_line)["partitions"]]

    integrate = SparkJob.partial(task_id="integrate_late_data", script="errors/hourly_stats.py",
                                 max_active_tis_per_dagrun=1).expand(args=generate_backfilling_runs(late.output))
    mark = SparkJob(task_id="mark_partitions_processed", script="errors/late_partitions.py",
                    args=f"--mode mark --cutoff {CUTOFF}", trigger_rule="none_failed", depends_on_past=True)
    current >> late
    integrate >> mark
