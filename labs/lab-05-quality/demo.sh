#!/usr/bin/env bash
# Лаба 5 (гл. 9, качество данных): полный прогон паттернов с проверками. ~15 минут.
# Нужна лаба 4: справочники silver/dim_articles, silver/users_scd2 и витрина gold/visits_enriched.
#   bash labs/lab-05-quality/demo.sh
# Результаты шагов: labs/lab-05-quality/runs/*.json, итог: results.json (collect_results.py).
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1 PYTHONIOENCODING=utf-8
DC="docker compose -f docker/compose.yml"
PY=".venv/Scripts/python"; [ -x "$PY" ] || PY=python
LAB=labs/lab-05-quality
RUNS=$LAB/runs
SPARK="$DC run --rm -q spark spark-submit /opt/pipelines/spark"
GEN="$DC run --rm -q generator"
CLEAN="--set schema.version=2 --set defects.duplicates_pct=0 --set defects.late_pct=0 --set defects.out_of_order_pct=0
  --set defects.malformed_pct=0 --set defects.bots_pct=0 --set defects.missing_success_pct=0
  --set defects.orphan_refs_pct=0.5 --set defects.hot_articles=10 --set defects.hot_articles_share=0.3"
step() { printf '\n=== %s\n' "$*"; }
result() { grep '^RESULT ' | tail -1 | sed 's/^RESULT //'; }
trigger_wait() {  # trigger_wait <dag> <run-id> [conf]
  $DC exec -T airflow airflow dags trigger "$1" -r "$2" -c "${3:-{\}}" >/dev/null
  sleep 5
  timeout 600 $PY labs/lab-01-ingestion/af.py wait "$1"
}

step "Стенд: core + airflow, образ генератора, сброс состояния лабы"
$DC --profile core --profile airflow up -d --wait
$DC --profile tools build -q generator
$PY $LAB/reset.py
mkdir -p $RUNS && rm -f $RUNS/*.json

step "Данные: 5 суток с 2026-12-20, в трёх из них подложены дефекты"
gen_day() {  # gen_day <день> <run-id> [доп. --set ...]
  local day=$1 run=$2; shift 2
  $PY $LAB/collect_results.py has-run "$run" || \
    $GEN batch --start "${day}T00:00:00Z" --hours 24 --run-id "$run" $CLEAN "$@" | tail -3
}
gen_day 2026-12-20 lab05-d20
gen_day 2026-12-21 lab05-d21 --set defects.malformed_pct=3          # битые строки → аудит входа
gen_day 2026-12-22 lab05-d22 --set traffic.sessions_per_minute=36   # объём 30% → аудит результата
gen_day 2026-12-23 lab05-d23 --set defects.orphan_refs_pct=5        # висячие ссылки 5% → аудит результата
gen_day 2026-12-24 lab05-d24

step "Constraints Enforcer: ограничения витрины и попытки записать плохие строки"
$SPARK/quality/constraints.py --action add | result > $RUNS/constraints_add.json
$SPARK/quality/constraints.py --action add | result > $RUNS/constraints_add_repeat.json
$SPARK/quality/constraints.py --action violate | result > $RUNS/constraints_violate.json

step "Schema Compatibility Enforcer: реестр схем (BACKWARD/FORWARD/FULL) и неявная проверка в Delta"
$PY $LAB/schema_registry.py > /dev/null
$SPARK/quality/schema_enforce.py | result > $RUNS/schema_delta.json

step "Audit-Write-Audit-Publish + Online Observer: DAG visits_quality_daily на 5 суток"
until $DC exec -T airflow airflow dags details visits_quality_daily >/dev/null 2>&1; do sleep 5; done
for d in 20 21 22 23 24; do trigger_wait visits_quality_daily "day-2026-12-$d" "{\"date\": \"2026-12-$d\"}"; done
$PY $LAB/collect_results.py dag-runs awap

step "Offline Observer: два запуска подряд (второй не находит новых коммитов)"
until $DC exec -T airflow airflow dags details visits_observer_offline >/dev/null 2>&1; do sleep 5; done
trigger_wait visits_observer_offline offline-1
trigger_wait visits_observer_offline offline-2
$PY $LAB/collect_results.py dag-runs offline

step "Constraints Enforcer у продюсера: поток с 2% битых сообщений, проверка контракта до отправки"
$GEN stream --start 2026-12-18T01:00:00Z --minutes 1 --speed 100000 --limit 100000 --validate \
  --run-id lab05-validate --set storage.visits_topic=lab05_visits --set defects.malformed_pct=2 >/dev/null
$PY $LAB/collect_results.py producer > $RUNS/producer_validate.json

step "Срез состояния и проверки"
$SPARK/quality/report_state.py | result > $RUNS/state.json
$PY $LAB/collect_results.py all
