"""Лаба 3 (гл. 4): часовые визиты → silver (Data Overwrite) → витрина в Postgres.

Fast Metadata Cleaner (с. 106): витрина dwh.article_visits — view над таблицами на сутки
dwh.article_visits_dYYYYMMDD. Запуск за час 00 (ветка BranchPythonOperator, пример 4.1) создаёт
таблицу суток, если её нет, очищает её TRUNCATE и пересобирает view; остальные часы только дописывают.
Гранулярность идемпотентности — сутки: перезапуск начинается с часа 00.
Transactional Writer (с. 133): строки часа и запись в dwh.load_audit уходят одной транзакцией.
Переменная Airflow lab03_load_fault = {"fail_mid_load": true} роняет загрузку между ними,
{"autocommit": true} — та же загрузка без транзакции. Переменная, а не conf запуска: conf остаётся
у запуска навсегда и сработал бы снова при ремонтном перезапуске того же часа.
"""
from __future__ import annotations

import csv
import io
from datetime import datetime

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Variable, dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

from lab_common.spark import SparkJob, parse_result

DATE = "{{ data_interval_start.strftime('%Y-%m-%d') }}"
HOUR = "{{ data_interval_start.strftime('%H') }}"
HOURLY = CronDataIntervalTimetable("@hourly", timezone="UTC")
VIEW = "dwh.article_visits"


def day_table(start) -> str:
    return f"dwh.article_visits_d{start:%Y%m%d}"


# max_active_runs=1: silver — одна Delta-таблица на S3, писатель должен быть один (ADR-0005);
# к тому же часы одних суток пишут в одну таблицу Postgres, и час 00 должен пройти первым
@dag(schedule=HOURLY, start_date=datetime(2026, 12, 1), end_date=datetime(2026, 12, 3), catchup=False,
     max_active_runs=1,
     default_args={"retries": 0}, tags=["lab03", "data_overwrite", "fast_metadata_cleaner", "transactional_writer"],
     doc_md=__doc__)
def visits_dwh_hourly():
    silver = SparkJob(task_id="silver_overwrite", script="idempotency/visits_silver.py",
                      args=f"--date {DATE} --hour {HOUR}")

    @task.branch
    def route_by_hour() -> str:
        start = get_current_context()["data_interval_start"]
        return "prepare_day_table" if start.hour == 0 else "day_table_ready"

    @task
    def prepare_day_table() -> dict:
        table = day_table(get_current_context()["data_interval_start"])
        conn = PostgresHook(postgres_conn_id="dwh").get_conn()
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE TABLE IF NOT EXISTS {table} "
                        "(article_id integer, hour smallint, visits integer, users integer)")
            cur.execute(f"TRUNCATE TABLE {table}")
            cur.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'dwh' "
                        "AND tablename LIKE 'article\\_visits\\_d%' ORDER BY tablename")
            tables = [t for (t,) in cur.fetchall()]
            union = " UNION ALL ".join(
                f"SELECT DATE '{t[-8:-4]}-{t[-4:-2]}-{t[-2:]}' AS day, article_id, hour, visits, users FROM dwh.{t}"
                for t in tables)
            cur.execute(f"CREATE OR REPLACE VIEW {VIEW} AS {union}")
        return {"table": table, "view_tables": tables}

    ready = EmptyOperator(task_id="day_table_ready")

    @task(trigger_rule="none_failed_min_one_success")
    def load_dwh(silver_line: str) -> dict:
        ctx = get_current_context()
        start = ctx["data_interval_start"]
        conf = Variable.get("lab03_load_fault", default={}, deserialize_json=True)  # демо сбоя
        staging = parse_result(silver_line)["staging"]  # s3a://staging/lab03/...
        bucket, prefix = staging.removeprefix("s3a://").split("/", 1)
        s3 = S3Hook(aws_conn_id="lake_s3")
        buf, rows = io.StringIO(), 0
        w = csv.writer(buf)
        for key in s3.list_keys(bucket_name=bucket, prefix=prefix + "/"):
            if key.endswith(".csv"):
                for r in list(csv.reader(io.StringIO(s3.read_key(key, bucket_name=bucket))))[1:]:
                    w.writerow(r)
                    rows += 1
        table = day_table(start)
        conn = PostgresHook(postgres_conn_id="dwh").get_conn()
        conn.autocommit = bool(conf.get("autocommit"))
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass(%s)", (table,))
                if cur.fetchone()[0] is None:
                    raise RuntimeError(f"нет таблицы {table}: перезапуск суток начинается с часа 00")
                with cur.copy(f"COPY {table} (article_id, hour, visits, users) FROM STDIN WITH (FORMAT csv)") as cp:
                    cp.write(buf.getvalue())
                if conf.get("fail_mid_load"):
                    raise RuntimeError("сбой после записи строк часа, до записи в load_audit (демо)")
                cur.execute("INSERT INTO dwh.load_audit (run_id, day_table, hour, rows) VALUES (%s, %s, %s, %s)",
                            (ctx["run_id"], table, start.hour, rows))
            if not conn.autocommit:
                conn.commit()
        except Exception:
            if not conn.autocommit:
                conn.rollback()
            raise
        finally:
            conn.close()
        return {"table": table, "hour": start.hour, "rows": rows, "autocommit": conn.autocommit}

    prepare = prepare_day_table()
    silver >> route_by_hour() >> [prepare, ready]
    # load_dwh не подключён к ветвлению напрямую: иначе ветка пропустила бы его как невыбранный путь
    [prepare, ready] >> load_dwh(silver.output)


visits_dwh_hourly()
