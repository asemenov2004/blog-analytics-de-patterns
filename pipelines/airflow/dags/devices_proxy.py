"""Proxy (гл. 4, с. 138): каждый снимок справочника устройств — новая неизменяемая таблица, читатели
ходят через view dwh.devices.

1. load_version (роль dwh_loader): CREATE TABLE dwh.devices_v<время старта запуска> + COPY снимка.
   Имя берётся из времени старта запуска (пример 4.25), поэтому перезапуск пишет новую таблицу,
   а не перетирает старую.
2. freeze (администратор): владелец таблицы → dwh_archive, загрузчику остаётся только SELECT.
   С этого момента dwh_loader не может ни изменить, ни удалить версию.
3. refresh_view (dwh_loader): CREATE OR REPLACE VIEW dwh.devices на новую версию (пример 4.24).
В отличие от Full Loader из лабы 1 (devices_full_load), старые версии не удаляются.
conf: {"key": "providers/devices/.../devices.jsonl"}; без него берётся последний снимок в landing.
"""
from __future__ import annotations

import csv
import io
import json
from datetime import datetime

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task

BUCKET = "landing"


def version_table() -> str:
    run = get_current_context()["dag_run"]
    return f"dwh.devices_v{run.start_date:%Y%m%d_%H%M%S}"


@dag(schedule=None, start_date=datetime(2026, 12, 1), catchup=False, max_active_runs=1,
     default_args={"retries": 0}, tags=["lab03", "proxy"], doc_md=__doc__)
def devices_proxy():
    @task
    def load_version() -> dict:
        conf = get_current_context()["dag_run"].conf or {}
        s3 = S3Hook(aws_conn_id="lake_s3")
        key = conf.get("key") or max(k for k in s3.list_keys(BUCKET, prefix="providers/devices/")
                                     if k.endswith("devices.jsonl"))
        rows = [json.loads(x) for x in s3.read_key(key, bucket_name=BUCKET).splitlines() if x.strip()]
        buf = io.StringIO()
        w = csv.writer(buf)
        for r in rows:
            w.writerow([r["device_id"], r["type"], r["full_name"], r["version"]])
        table = version_table()
        conn = PostgresHook(postgres_conn_id="dwh_loader").get_conn()
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {table} (device_id bigint, type text, full_name text, version text)")
            with cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT csv)") as cp:
                cp.write(buf.getvalue())
        return {"table": table, "key": key, "rows": len(rows)}

    @task
    def freeze(loaded: dict) -> dict:
        conn = PostgresHook(postgres_conn_id="dwh").get_conn()
        with conn, conn.cursor() as cur:
            cur.execute(f"ALTER TABLE {loaded['table']} OWNER TO dwh_archive")
            cur.execute(f"GRANT SELECT ON {loaded['table']} TO dwh_loader")
        return loaded

    @task
    def refresh_view(frozen: dict) -> dict:
        conn = PostgresHook(postgres_conn_id="dwh_loader").get_conn()
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE OR REPLACE VIEW dwh.devices AS SELECT * FROM {frozen['table']}")
        return frozen

    refresh_view(freeze(load_version()))


devices_proxy()
