"""Сброс состояния лабы 4 перед demo.sh: только объекты, которые создаёт сама лаба.

S3: справочники silver/dim_articles и silver/users_scd2, витрины gold/visits_enriched и gold/visits_cube_daily,
служебный префикс lake/lab04/demo/ (выходы и checkpoint потоковых заданий демо).
Kafka: топики демо lab04_visits, lab04_ads, lab04_events, lab04_visits_enriched (пересоздаются).
Airflow: история запусков visits_value_daily. Сгенерированные визиты в landing и топики замеров не трогаются.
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
PREFIXES = ["silver/dim_articles/", "silver/users_scd2/", "gold/visits_enriched/", "gold/visits_cube_daily/",
            "lab04/demo/"]
TOPICS = ["lab04_visits", "lab04_ads", "lab04_events", "lab04_visits_enriched"]

s3 = s3_client(Connections())
for prefix in PREFIXES:
    n = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="lake", Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket="lake", Delete={"Objects": keys})
            n += len(keys)
    print(f"s3://lake/{prefix}: удалено объектов {n}")
rpk = [*DC, "exec", "-T", "redpanda", "rpk", "topic"]
subprocess.run([*rpk, "delete", *TOPICS], capture_output=True, env=ENV)
subprocess.run([*rpk, "create", *TOPICS, "-p", "4"], check=True, capture_output=True, env=ENV)
print("топики пересозданы:", ", ".join(TOPICS))
subprocess.run([*DC, "exec", "-T", "airflow", "airflow", "dags", "delete", "-y", "visits_value_daily"],
               capture_output=True, env=ENV)
print("история visits_value_daily очищена")
