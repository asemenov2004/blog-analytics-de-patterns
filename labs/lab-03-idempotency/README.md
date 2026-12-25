# Лаба 3. Идемпотентность (гл. 4)

Решения и раскладка паттернов по проекту: [ADR-0008](../../docs/adr/0008-idempotency-layout.md).

| Паттерн | Код | Как проверяется |
|---|---|---|
| Data Overwrite | `pipelines/spark/idempotency/visits_silver.py` (replaceWhere), DAG `visits_dwh_hourly` | строки часа в silver = строки во входном файле при любом числе перезапусков; `--mode append` для сравнения |
| Fast Metadata Cleaner | DAG `visits_dwh_hourly`: таблица на сутки, ветка в час 00 (TRUNCATE + view) | повтор суток не меняет витрину; повтор одного часа без часа 00 удваивает его |
| Transactional Writer | `load_dwh` в DAG (транзакция Postgres), `visits_silver.py --fail-task` (коммит Delta) | после сбоя витрина и silver не меняются; с autocommit остаются частичные строки |
| Merger | `pipelines/spark/idempotency/users_merge.py --mode merger` | silver/users = таблица users в Postgres; повтор интервала 2 показывает «строки из будущего» |
| Stateful Merger | тот же скрипт `--mode stateful`, DAG `users_silver_merge` | каждая версия из таблицы состояний = снимок users на конце интервала, до и после бэкфилла |
| Keyed Idempotency (в отчёт не вошёл) | `pipelines/spark/idempotency/article_windows_stream.py` | падение после батча и рестарт: сумма визитов = числу сообщений в топике; у таблицы с uuid - лишние строки |
| Proxy | DAG `devices_proxy` | версии не меняются (md5), `dwh_loader` не может их менять и удалять, view = последний снимок |

Запуск:

```bash
bash labs/lab-03-idempotency/demo.sh     # всё с проверками, ~45 минут → results.json
python labs/lab-03-idempotency/bench.py  # замеры объём → время, ~1,5 часа → bench.json
python reports/lab-03/make_report.py     # отчёт .docx
```

Данные: `blogsim batch` за 8 суток с 2026-12-01 без дефектов (≈ 11 МБ JSON в час; для замеров ещё 8 суток с seed 43), `blogsim oltp`
для изменений пользователей, `blogsim stream` на 60 000 визитов, `blogsim provider` для снимков устройств.
Дефекты генератора выключены: любые лишние или пропавшие строки здесь объясняются только перезапусками.
