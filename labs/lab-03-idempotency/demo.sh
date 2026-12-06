#!/usr/bin/env bash
# Лаба 3 (гл. 4, идемпотентность): полный прогон всех паттернов с проверками. ~45 минут.
#   bash labs/lab-03-idempotency/demo.sh
# Результаты шагов: labs/lab-03-idempotency/runs/*.json, итог: results.json (collect_results.py).
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
DC="docker compose -f docker/compose.yml"
PY=".venv/Scripts/python"; [ -x "$PY" ] || PY=python
AF="$PY labs/lab-01-ingestion/af.py"
LAB=labs/lab-03-idempotency
RUNS=$LAB/runs
SPARK="$DC run --rm -q spark spark-submit /opt/pipelines/spark"
GEN="$DC run --rm -q generator"
NO_DEFECTS="--set defects.duplicates_pct=0 --set defects.late_pct=0 --set defects.out_of_order_pct=0
  --set defects.malformed_pct=0 --set defects.bots_pct=0 --set defects.orphan_refs_pct=0"
step() { printf '\n=== %s\n' "$*"; }
result() { grep '^RESULT ' | tail -1 | sed 's/^RESULT //'; }   # последняя строка RESULT джобы
snap() { $PY $LAB/collect_results.py snap "$1"; }              # срез витрины и silver в runs/<имя>.json
backfill() {  # backfill <dag> <from> <to>
  local out tries=0
  # предыдущий бэкфилл закрывается планировщиком с задержкой: пока он «running», новый не создать
  until out=$($DC exec -T airflow airflow backfill create --dag-id "$1" --from-date "$2" --to-date "$3" \
      --max-active-runs 1 --reprocess-behavior completed 2>&1); do
    echo "$out" | grep -q AlreadyRunningBackfill || { echo "$out" | tail -3; return 1; }
    tries=$((tries + 1)); [ $tries -gt 60 ] && return 1
    sleep 5
  done
  $AF wait "$1"
}
wait_dag() { until $DC exec -T airflow airflow dags details "$1" >/dev/null 2>&1; do sleep 5; done; }

step "Стенд: core + cdc + airflow, коннектор Debezium"
$DC --profile core --profile cdc --profile airflow up -d --wait
curl -fsS -X PUT -H 'Content-Type: application/json' --data @docker/connect/postgres-cdc.json \
  localhost:18083/connectors/blog-postgres-cdc/config >/dev/null
mkdir -p $RUNS && rm -f $RUNS/*.json

step "Данные: 8 суток визитов без дефектов (генерируются один раз)"
if ! $PY $LAB/collect_results.py has-batch; then
  $GEN batch --start 2026-12-01T00:00:00Z --hours 192 --run-id lab03-batch $NO_DEFECTS
fi

step "Сброс состояния лабы"
$PY $LAB/reset.py
for d in visits_dwh_hourly users_silver_merge devices_proxy; do wait_dag $d; done

# ---------------------------------------------------------------- Data Overwrite, Fast Metadata Cleaner
step "visits_dwh_hourly: сутки 1 и 2, часы 00–03"
backfill visits_dwh_hourly 2026-12-01T00:00:00+00:00 2026-12-01T03:00:00+00:00
backfill visits_dwh_hourly 2026-12-02T00:00:00+00:00 2026-12-02T03:00:00+00:00
snap first_load

step "Перезапуск суток 1 целиком (с часа 00): результат не меняется"
backfill visits_dwh_hourly 2026-12-01T00:00:00+00:00 2026-12-01T03:00:00+00:00
snap rerun_day

step "Перезапуск одного часа 02 без часа 00: гранулярность паттерна — сутки"
backfill visits_dwh_hourly 2026-12-01T02:00:00+00:00 2026-12-01T02:00:00+00:00
snap rerun_hour
backfill visits_dwh_hourly 2026-12-01T00:00:00+00:00 2026-12-01T03:00:00+00:00
snap repaired

step "Для сравнения: наивная дозапись того же часа дважды"
for i in 1 2; do
  $SPARK/idempotency/visits_silver.py --date 2026-12-01 --hour 1 --mode append \
    --output s3a://lake/lab03_append/visits --staging s3a://staging/lab03/append | result > $RUNS/append_$i.json
done

# ---------------------------------------------------------------- Transactional Writer
step "Transactional Writer, Postgres: сбой между строками часа и журналом загрузок"
VAR="$DC exec -T airflow airflow variables"
$VAR set lab03_load_fault '{"fail_mid_load": true}' >/dev/null
backfill visits_dwh_hourly 2026-12-02T01:00:00+00:00 2026-12-02T01:00:00+00:00
snap tx_fail
$VAR set lab03_load_fault '{"fail_mid_load": true, "autocommit": true}' >/dev/null
backfill visits_dwh_hourly 2026-12-02T01:00:00+00:00 2026-12-02T01:00:00+00:00
snap autocommit_fail
$VAR delete lab03_load_fault >/dev/null
backfill visits_dwh_hourly 2026-12-02T00:00:00+00:00 2026-12-02T03:00:00+00:00
snap tx_repaired

step "Transactional Writer, Delta: одна задача записи падает"
$SPARK/idempotency/visits_silver.py --date 2026-12-01 --hour 3 --fail-task | result > $RUNS/delta_fail.json || true

# ---------------------------------------------------------------- Merger, Stateful Merger
step "Пользователи: начальный снимок и 4 интервала по 2 минуты с изменениями в Postgres"
now=$(date -u +%s); M0=$(( (now / 120 + 1) * 120 )); [ $((M0 - now)) -lt 60 ] && M0=$((M0 + 120))
$SPARK/idempotency/users_snapshot.py | result > $RUNS/users_snapshot.json
for k in 0 1 2 3; do
  t=$((M0 + k * 120)); hhmm=$(date -u -d @$t +%H%M)
  while [ "$(date -u +%s)" -lt $((t + 5)) ]; do sleep 1; done
  $GEN oltp --ops 200 --per-second 40 --seed $((k + 1)) --run-id lab03-oltp-$hhmm >/dev/null
  sleep 20  # Debezium успевает отдать изменения в Kafka
  $DC exec -T postgres psql -U blog -d blog -qc "CREATE TABLE lab03_truth.users_$hhmm AS
    SELECT user_id, email, first_name, last_name, trim(country) AS country FROM users"
  echo "интервал $k: $(date -u -d @$t +%H:%M), эталон lab03_truth.users_$hhmm"
done
$SPARK/ingestion/cdc_to_bronze.py | result > $RUNS/cdc.json
iso() { date -u -d @$1 +%Y-%m-%dT%H:%M:00+00:00; }
printf '{"m0": "%s", "intervals": ["%s", "%s", "%s", "%s"]}\n' "$(iso $M0)" "$(iso $M0)" \
  "$(iso $((M0 + 120)))" "$(iso $((M0 + 240)))" "$(iso $((M0 + 360)))" > $RUNS/intervals.json

step "Stateful Merger: обычные запуски интервалов 1–4"
for k in 0 1 2 3; do
  $DC exec -T airflow airflow dags trigger users_silver_merge -l "$(iso $((M0 + k * 120)))" >/dev/null
done
$AF wait users_silver_merge
$PY $LAB/collect_results.py users-xcom users_normal
$SPARK/idempotency/check_users.py --versions s3a://lake/silver/users_versions | result > $RUNS/stateful_normal.json

step "Stateful Merger: бэкфилл интервалов 2–4"
$DC exec -T airflow airflow tasks clear users_silver_merge -s "$(iso $((M0 + 120)))" -e "$(iso $((M0 + 360)))" -y >/dev/null
sleep 15
$AF wait users_silver_merge
$PY $LAB/collect_results.py users-xcom users_backfill
$SPARK/idempotency/check_users.py --versions s3a://lake/silver/users_versions | result > $RUNS/stateful_backfill.json

step "Merger без состояния: те же интервалы, потом повтор интервала 2"
MT=s3a://lake/lab03_merger/users
$SPARK/idempotency/users_merge.py --mode merger --initial --execution-time "$(iso $M0)" --target $MT | result > $RUNS/merger_1.json
for k in 1 2 3; do
  $SPARK/idempotency/users_merge.py --mode merger --execution-time "$(iso $((M0 + k * 120)))" --target $MT \
    | result > $RUNS/merger_$((k + 1)).json
done
for k in 1 2 3; do  # повтор интервалов 2–4, как при бэкфилле
  $SPARK/idempotency/users_merge.py --mode merger --execution-time "$(iso $((M0 + k * 120)))" --target $MT \
    | result > $RUNS/merger_rerun_$((k + 1)).json
done
$PY $LAB/collect_results.py check-merger

# ---------------------------------------------------------------- Keyed Idempotency
step "Keyed Idempotency: 60 000 визитов в топик lab03_visits, падение после батча 3 и рестарт"
$DC exec -T redpanda rpk topic delete lab03_visits >/dev/null 2>&1 || true
$DC exec -T redpanda rpk topic create lab03_visits -p 4 >/dev/null
$GEN stream --start 2026-12-01T00:00:00Z --minutes 100000 --speed 10000000 --limit 60000 \
  --run-id lab03-stream --set storage.visits_topic=lab03_visits $NO_DEFECTS >/dev/null
$SPARK/idempotency/article_windows_stream.py --fail-after-batch 3 | result > $RUNS/keyed_fail.json || true
$SPARK/idempotency/article_windows_stream.py | result > $RUNS/keyed_restart.json

# ---------------------------------------------------------------- Proxy
step "Proxy: три снимка справочника устройств, потом перезапуск второго"
for s in 1 2 3; do $GEN provider --no-event --seed $s >/dev/null; done
$PY $LAB/collect_results.py provider-keys > $RUNS/provider_keys.json
for i in 0 1 2 1; do
  key=$($PY -c "import json,sys; print(json.load(open('$RUNS/provider_keys.json'))[$i])")
  $AF trigger devices_proxy "{\"key\": \"$key\"}" >/dev/null
  $AF wait devices_proxy
done

step "Сверка и сбор результатов"
$PY $LAB/collect_results.py all
