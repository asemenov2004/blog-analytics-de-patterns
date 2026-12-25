# Лаба 5. Качество данных (гл. 9)

Решения и раскладка паттернов по проекту: [ADR-0010](../../docs/adr/0010-data-quality-layout.md).
Работает поверх витрины лабы 4 (`gold/visits_enriched` и справочники), поэтому сначала нужен `demo.sh` лабы 4.

| Паттерн | Код | Как проверяется |
|---|---|---|
| Audit-Write-Audit-Publish | DAG `visits_quality_daily`, `pipelines/spark/quality/audit_input.py`, `audit_output.py`, `publish.py` | 5 дней: хорошие опубликованы, день с битыми строками остановлен на входе, дни с провалом объёма и висячими ссылками - на выходе; числа сверены с журналом генератора |
| Constraints Enforcer | `pipelines/spark/quality/constraints.py`, `blogsim stream --validate` | пакет с одной плохой строкой отклоняется целиком; продюсер отклоняет ровно битые записи |
| Schema Compatibility Enforcer | `labs/lab-05-quality/schema_registry.py`, `pipelines/spark/quality/schema_enforce.py` | матрица BACKWARD/FORWARD/FULL, 409 на схему v3; отказы Delta при записи |
| Online Observer | задача `observe` в DAG (`trigger_rule=all_done`) | наблюдение записано для всех дней, и для упавших |
| Offline Observer | DAG `visits_observer_offline`, `observe.py --mode offline` | все коммиты витрины наблюдены один раз, повтор ничего не добавляет |

Запуск:

```bash
bash labs/lab-05-quality/demo.sh       # всё с проверками, ~15 минут → results.json
python labs/lab-05-quality/bench.py    # замеры объём → время и память, ~45 минут → bench.json
python reports/lab-05/make_report.py   # отчёт .docx
```
