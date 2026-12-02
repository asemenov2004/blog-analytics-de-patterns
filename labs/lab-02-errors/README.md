# Лаба 2 — Паттерны обработки ошибок (гл. 3)

Полный прогон — [demo.sh](demo.sh), около 45 минут. Цифры — `results.json`, отчёт — `python reports/lab-02/make_report.py`.
Замеры «объём и размер батча → скорость» — [bench.py](bench.py) (около 45 минут, результаты в `bench.json`).

## Что происходит

```
blogsim stream ──► Kafka visits_lab02 ──► visits_errors_stream.py (Spark, withWatermark + foreachBatch)
  (дубли, опоздания до 4 ч,                  ├─ брак          → Delta dead_letter + топик visits_lab02_dlq
   битые, боты, висячие ссылки)              ├─ фильтры       → filter_stats (счётчик на каждое условие)
                                             ├─ опоздавшие    → visits_late       (event_time < watermark)
                                             ├─ дубли         → отбрасываются по dedup_state
                                             └─ чистые        → visits_clean
                         Airflow: visits_stats_static / visits_stats_dynamic ──► gold_visits_hourly_*
```

| Паттерн | Где | Как |
|---|---|---|
| Dead-Letter | [visits_errors_stream.py](../../pipelines/spark/errors/visits_errors_stream.py) | причина разбора, исходный текст и метаданные задания → Delta + Kafka; при доле брака > 20% задание останавливается |
| Filter Interceptor | там же | условия фильтра — флаги `bot_user_agent`, `unknown_article`, `unsupported_schema_version`; счётчик на каждое условие и батч |
| Late Data Detector | там же | watermark батча из `checkpoint/offsets/<id>`, опоздавшие → `visits_late` ([ADR-0007](../../docs/adr/0007-late-capture-and-dedup-state.md)) |
| Windowed Deduplicator | там же | ключи в Delta `dedup_state`, удаляются за watermark |
| Checkpointer | там же + demo.sh | `checkpointLocation`, падение посреди работы → рестарт; `txnAppId/txnVersion` против задвоения |
| Static Late Data Integrator | [visits_late_integrators.py](../../pipelines/airflow/dags/visits_late_integrators.py) | `visits_stats_static`: текущий час + `.expand` на 2 часа назад |
| Dynamic Late Data Integrator | там же, [late_partitions.py](../../pipelines/spark/errors/late_partitions.py) | `visits_stats_dynamic`: таблица состояний разделов, `depends_on_past` |

Сверка с журналом `blogsim` — [lab02_checks.py](../../pipelines/spark/checks/lab02_checks.py).

## Стенд

```bash
docker compose -f docker/compose.yml --profile core --profile airflow up -d --wait
```

Airflow: http://localhost:18088 (admin / admin), Redpanda Console: http://localhost:18080.
Таблицы — в бакете `lake`, префикс `errors/`.
