# План лабораторных

Книга: Б. Конечны «Инженерия данных. Паттерны проектирования».
Все лабы делаются на одном проекте, платформе аналитики блогов из главы 1. Каждая следующая берёт данные и таблицы предыдущих.

| № | Глава книги | Паттерны | Отчёт |
|---|---|---|---|
| 0 | нет | стенд в Docker, генератор данных, CI | без отчёта |
| 1 | 2, приём данных | Full Loader, Incremental Loader, Change Data Capture, Passthrough Replicator, Transformation Replicator, Compactor, Readiness Marker, External Trigger | [reports/lab-01](../reports/lab-01) |
| 2 | 3, обработка ошибок | Dead-Letter, Windowed Deduplicator, Late Data Detector, Static и Dynamic Late Data Integrator, Filter Interceptor, Checkpointer | [reports/lab-02](../reports/lab-02) |
| 3 | 4, идемпотентность | Data Overwrite, Fast Metadata Cleaner, Transactional Writer, Merger, Stateful Merger, Proxy, Keyed Idempotency (в отчёт не вошёл) | [reports/lab-03](../reports/lab-03) |
| 4 | 5, ценность данных | Static Joiner, Dynamic Joiner, Metadata Decorator, Distributed Aggregator, Local Aggregator | [reports/lab-04](../reports/lab-04) |
| 5 | 9, качество данных | Audit-Write-Audit-Publish, Constraints Enforcer, Schema Compatibility Enforcer, Online Observer, Offline Observer | [reports/lab-05](../reports/lab-05) |

## Как данные идут через проект

```
blogsim ─┬─ JSONL в S3 (landing) ──────────► Spark batch ─────┐
         ├─ Kafka (visits) ────────────────► Spark streaming ─┤
         └─ Postgres (users, articles) ─ CDC / JDBC ──────────┤
                                                              ▼
                                      Delta в S3: bronze → silver → gold
                                                              │
                                      Postgres dwh: агрегаты и справочники
```

- bronze: данные как пришли;
- silver: очищенные таблицы и справочники;
- gold: витрины для отчётов.

Загрузки по расписанию и перезапуски делает Airflow.

## Как проверяется результат

Генератор записывает в бакет `truth` каждый внесённый дефект: дубли, опоздания, битые строки, ссылки
на несуществующие статьи. Результат каждой лабы сверяется с этим журналом, итог лежит в `labs/lab-NN/results.json`.
Числа в отчётах берутся из `results.json` и `bench.json`.
