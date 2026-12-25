#!/usr/bin/env bash
# Лаба 4 (гл. 5, ценность данных): полный прогон пяти паттернов с проверками. ~25 минут.
#   bash labs/lab-04-value/demo.sh
# Результаты шагов: labs/lab-04-value/runs/*.json, итог: results.json (collect_results.py).
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1 PYTHONIOENCODING=utf-8
DC="docker compose -f docker/compose.yml"
PY=".venv/Scripts/python"; [ -x "$PY" ] || PY=python
LAB=labs/lab-04-value
RUNS=$LAB/runs
SPARK="$DC run --rm -q spark spark-submit /opt/pipelines/spark/value"
GEN="$DC run --rm -q generator"
NO_DEFECTS="--set defects.duplicates_pct=0 --set defects.late_pct=0 --set defects.out_of_order_pct=0
  --set defects.malformed_pct=0 --set defects.bots_pct=0 --set defects.missing_success_pct=0"
DEMO=s3a://lake/lab04/demo
step() { printf '\n=== %s\n' "$*"; }
result() { grep '^RESULT ' | tail -1 | sed 's/^RESULT //'; }
backfill() {  # backfill <dag> <from> <to>
  local out tries=0
  until out=$($DC exec -T airflow airflow backfill create --dag-id "$1" --from-date "$2" --to-date "$3" \
      --max-active-runs 1 --reprocess-behavior completed 2>&1); do
    echo "$out" | grep -q AlreadyRunningBackfill || { echo "$out" | tail -3; return 1; }
    tries=$((tries + 1)); [ $tries -gt 60 ] && return 1
    sleep 5
  done
  $PY labs/lab-01-ingestion/af.py wait "$1"
}

step "Стенд: core + airflow, образ генератора (поток показов рекламы), сброс состояния лабы"
$DC --profile core --profile airflow up -d --wait
$DC --profile tools build -q generator
$PY $LAB/reset.py
mkdir -p $RUNS && rm -f $RUNS/*.json

step "Данные: двое суток визитов (схема v2, висячие ссылки 0,5%, 10 горячих статей с 30% сессий)"
if ! $PY $LAB/collect_results.py has-batch; then
  $GEN batch --start 2026-12-17T00:00:00Z --hours 48 --run-id lab04-batch --set schema.version=2 $NO_DEFECTS \
    --set defects.orphan_refs_pct=0.5 --set defects.hot_articles=10 --set defects.hot_articles_share=0.3
fi

step "Static Joiner 1/4: справочники в Delta, первый снимок (версии пользователей с даты регистрации)"
$SPARK/dims_snapshot.py --snapshot-ts "2026-12-17 00:00:00" | result > $RUNS/dims_1.json
$SPARK/enrich_visits.py --date 2026-12-17 --run-id demo-1 \
  --truth s3a://truth/runs/lab04-batch/defects.jsonl | result > $RUNS/enrich_1.json

step "Static Joiner 2/4: изменения пользователей в Postgres и второй снимок (SCD2)"
$GEN oltp --ops 3000 --per-second 1000 --seed 404 --run-id lab04-oltp | tail -12 > $RUNS/oltp.json
$SPARK/dims_snapshot.py --snapshot-ts "2026-12-18 00:00:00" | result > $RUNS/dims_2.json
$SPARK/dims_snapshot.py --snapshot-ts "2026-12-18 00:00:00" | result > $RUNS/dims_2_repeat.json

step "Static Joiner 3/4: повтор дня 2026-12-17 — версия на момент визита и текущая версия"
$SPARK/enrich_visits.py --date 2026-12-17 --run-id demo-2 | result > $RUNS/enrich_2_scd2.json
$SPARK/enrich_visits.py --date 2026-12-17 --users-mode current --run-id demo-2-current \
  | result > $RUNS/enrich_2_current.json

step "Static Joiner 4/4 + Distributed Aggregator: DAG visits_value_daily, бэкфилл двух суток"
until $DC exec -T airflow airflow dags details visits_value_daily >/dev/null 2>&1; do sleep 5; done
backfill visits_value_daily 2026-12-17T00:00:00+00:00 2026-12-18T00:00:00+00:00
$PY $LAB/collect_results.py dag-xcom dag

step "Потоки: визиты (lab04_visits) и визиты вместе с показами рекламы в порядке доставки (lab04_events)"
STREAM_ARGS="--start 2026-12-18T00:00:00Z --minutes 0.0004 --speed 100000 --set ads.share_pct=30
  --set traffic.sessions_per_minute=1200 --set schema.version=2 --set defects.orphan_refs_pct=0 $NO_DEFECTS"
$GEN stream $STREAM_ARGS --run-id lab04-stream --set storage.visits_topic=lab04_visits --set ads.topic=lab04_ads \
  | tail -20 > $RUNS/stream.json
$GEN stream $STREAM_ARGS --run-id lab04-events --set storage.visits_topic=lab04_events --set ads.topic=lab04_events \
  | tail -20 > $RUNS/stream_events.json

step "Dynamic Joiner: просмотры × показы рекламы, водяной знак 5 и 1 минута"
for w in "5 minutes" "1 minute"; do
  tag=${w// /}
  $SPARK/ads_join.py --topic lab04_events --watermark "$w" --output $DEMO/ads_join_$tag \
    --truth s3a://truth/runs/lab04-events/ads.jsonl | result > $RUNS/ads_join_$tag.json
done

step "Metadata Decorator: обогащённый поток в Kafka с заголовками job_version / batch_version"
$SPARK/enrich_stream.py --checkpoint $DEMO/_cp_enrich_stream | result > $RUNS/decorator.json

step "Local Aggregator против Distributed Aggregator: активность пользователей из топика"
$SPARK/local_agg.py --topic lab04_visits | result > $RUNS/local_agg.json

step "Итог и проверки"
$PY $LAB/collect_results.py all
