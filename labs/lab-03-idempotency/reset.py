"""Сброс состояния лабы 3 перед прогоном demo.sh: только объекты, которые создаёт сама лаба.

S3: silver/visits, silver/users(+versions), снимок users, staging/lab03, checkpoint стрима, временные пути.
Postgres: таблицы суток и view витрины, версии devices в схеме dwh, журнал загрузок, окна статей,
эталонные снимки lab03_truth. Airflow: история запусков DAG'ов лабы.
Сгенерированные визиты в landing не трогаются.
"""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "generator"))
os.environ.setdefault("S3_ENDPOINT", "http://localhost:18333")
os.environ.setdefault("S3_ACCESS_KEY", "blogdev")
os.environ.setdefault("S3_SECRET_KEY", "blogdev-secret")
from blogsim.cli import s3_client  # noqa: E402
from blogsim.config import Connections  # noqa: E402

DC = ["docker", "compose", "-f", str(ROOT / "docker/compose.yml")]
ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}
PREFIXES = [("lake", "silver/visits/"), ("lake", "silver/users/"), ("lake", "silver/users_versions/"),
            ("lake", "bronze/users_snapshot/"), ("lake", "lab03_append/"), ("lake", "lab03_merger/"),
            ("lake", "tmp_lab03/"), ("lake", "_checkpoints/lab03_article_windows/"),
            ("staging", "lab03/"), ("staging", "tmp_lab03/")]
SQL_DWH = """
DO $$ DECLARE r record; BEGIN
  DROP VIEW IF EXISTS dwh.article_visits; DROP VIEW IF EXISTS dwh.devices;
  FOR r IN SELECT tablename FROM pg_tables WHERE schemaname = 'dwh'
           AND (tablename LIKE 'article\\_visits\\_d%' OR tablename LIKE 'devices\\_v%') LOOP
    EXECUTE format('DROP TABLE dwh.%I', r.tablename);
  END LOOP;
END $$;
TRUNCATE dwh.load_audit, dwh.article_windows, dwh.article_windows_uuid;
DROP TABLE IF EXISTS dwh.article_windows_stage;
"""


def psql(db: str, sql: str) -> None:
    subprocess.run([*DC, "exec", "-T", "postgres", "psql", "-U", "blog", "-d", db, "-v", "ON_ERROR_STOP=1", "-q"],
                   input=sql, text=True, check=True, env=ENV)


s3 = s3_client(Connections())
for bucket, prefix in PREFIXES:
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys})
            n += len(keys)
    print(f"s3://{bucket}/{prefix}: удалено объектов {n}")
psql("dwh", SQL_DWH)
psql("blog", "DROP SCHEMA IF EXISTS lab03_truth CASCADE; CREATE SCHEMA lab03_truth;")
for dag in ("visits_dwh_hourly", "users_silver_merge", "devices_proxy"):
    subprocess.run([*DC, "exec", "-T", "airflow", "airflow", "dags", "delete", "-y", dag],
                   capture_output=True, env=ENV)
print("Postgres и история Airflow очищены")
