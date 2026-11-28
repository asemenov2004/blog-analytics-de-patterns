#!/usr/bin/env bash
# Лаба 2 — паттерны обработки ошибок (гл. 3). Запуск из корня репозитория (Git Bash / Linux).
# Около 45 минут: стрим 15 минут (5 модельных часов при --speed 20) с принудительным падением
# задания посередине, затем бэкфилл интеграторов в Airflow по 6 часовым запускам.
set -euo pipefail
export MSYS_NO_PATHCONV=1
DC="docker compose -f docker/compose.yml"
PROFILES="--profile core --profile airflow"
PY=".venv/Scripts/python"; [ -x "$PY" ] || PY=python
AF="$PY labs/lab-01-ingestion/af.py"
LAB=labs/lab-02-errors
RUN=lab02-stream
JOB="spark-submit /opt/pipelines/spark/errors/visits_errors_stream.py --idle-seconds 60"

step() { printf '\n=== %s\n' "$*"; }

step "Стенд: core + airflow, образы"
$DC --profile core --profile spark --profile tools --profile airflow build
$DC $PROFILES up -d --wait
$DC run --rm -q generator bootstrap --skip-pg
for t in visits_lab02:4 visits_lab02_dlq:1; do
  $DC exec -T redpanda rpk topic create "${t%%:*}" -p "${t##*:}" || true
done

step "Стриминговое задание (Dead-Letter, Filter Interceptor, Late Data Detector, Windowed Deduplicator)"
docker rm -f lab02-stream >/dev/null 2>&1 || true
$DC run -d --name lab02-stream spark $JOB

step "Генератор: 15 минут, модельное время 2026-11-27 00:00–05:00, опоздания до 4 часов"
$DC run --rm -q generator stream --start 2026-11-27T00:00:00Z --minutes 15 --speed 20 --run-id $RUN \
  --set storage.visits_topic=visits_lab02 --set defects.late_max_delay_s=14400 > "$LAB/generator.json" &
GEN=$!

step "Checkpointer: через 7 минут задание убивается посреди работы"
sleep 420
docker kill lab02-stream
$PY $LAB/checkpoint_state.py --out "$LAB/checkpoint_at_kill.json"
docker rm lab02-stream
sleep 20
$DC run -d --name lab02-stream spark $JOB   # тот же checkpoint — продолжение с последнего батча

wait $GEN
step "Ждём, пока задание вычитает хвост и остановится само"
while [ -n "$(docker ps -q --filter name=lab02-stream)" ]; do sleep 10; done
docker logs lab02-stream 2>&1 | grep RESULT | tail -1

step "Интеграторы: бэкфилл часов 00–05 (каждый запуск видит только то, что было доставлено к нему)"
# с чистого листа: итог часа в Static — последний записавший запуск, состояние Dynamic — таблица в Delta
$DC run --rm -q spark spark-submit /opt/pipelines/spark/errors/reset_integrators.py
for d in visits_stats_static visits_stats_dynamic; do
  $DC exec -T airflow airflow backfill create --dag-id $d \
    --from-date 2026-11-27T00:00:00+00:00 --to-date 2026-11-27T05:00:00+00:00 --max-active-runs 1 \
    --reprocess-behavior completed  # обязательно для DAG с depends_on_past (Airflow 3)
done
$AF wait visits_stats_static visits_stats_dynamic

step "Сверка и сбор результатов"
$PY $LAB/collect_results.py
