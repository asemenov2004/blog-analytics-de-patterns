"""Сброс состояния лабы 5 перед demo.sh: только объекты, которые создаёт сама лаба.

S3: lake/quality/ (staging, журнал аудитов, наблюдения, состояние наблюдателя, демо-таблицы).
Витрина gold/visits_enriched: ограничения сняты, дни с 2026-12-20 удалены (дни лабы 4 остаются).
Kafka: топик lab05_visits пересоздаётся. Schema Registry: субъект lab05-visits-value удаляется.
Airflow: история запусков DAG'ов лабы. Сгенерированные визиты в landing не трогаются.
"""
import os
import subprocess
import sys
import urllib.request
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

s3 = s3_client(Connections())
n = 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket="lake", Prefix="quality/"):
    keys = [{"Key": o["Key"]} for o in page.get("Contents", []) if not o["Key"].startswith("quality/bench/")]
    if keys:
        s3.delete_objects(Bucket="lake", Delete={"Objects": keys})
        n += len(keys)
print(f"s3://lake/quality/: удалено объектов {n}")
r = subprocess.run([*DC, "run", "--rm", "-q", "spark", "spark-submit", "/opt/pipelines/spark/quality/reset_gold.py"],
                   capture_output=True, text=True, encoding="utf-8", env=ENV)
print(next((x for x in r.stdout.splitlines() if x.startswith("RESULT ")), r.stderr[-1500:]))
rpk = [*DC, "exec", "-T", "redpanda", "rpk", "topic"]
subprocess.run([*rpk, "delete", "lab05_visits"], capture_output=True, env=ENV)
subprocess.run([*rpk, "create", "lab05_visits", "-p", "4"], check=True, capture_output=True, env=ENV)
for q in ("", "?permanent=true"):
    try:
        urllib.request.urlopen(urllib.request.Request(f"http://localhost:18081/subjects/lab05-visits-value{q}",
                                                      method="DELETE"), timeout=10)
    except Exception:  # noqa: BLE001 - субъекта может не быть
        pass
for dag in ("visits_quality_daily", "visits_observer_offline"):
    subprocess.run([*DC, "exec", "-T", "airflow", "airflow", "dags", "delete", "-y", dag], capture_output=True, env=ENV)
print("топик, реестр и история Airflow очищены")
