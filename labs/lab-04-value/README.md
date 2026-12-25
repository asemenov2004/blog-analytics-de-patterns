# Лаба 4. Ценность данных (гл. 5)

Решения и раскладка паттернов по проекту: [ADR-0009](../../docs/adr/0009-data-value-layout.md).
Из главы взяты обогащение, декорирование и агрегация; сессии и упорядочивание не делаются (см. ADR).

| Паттерн | Код | Как проверяется |
|---|---|---|
| Static Joiner | `pipelines/spark/value/dims_snapshot.py` (справочники в Delta, пользователи SCD2), `enrich_visits.py`, DAG `visits_value_daily` | висячие ссылки = журнал генератора; повтор дня после изменений пользователей даёт тот же отпечаток, режим `--users-mode current` - другой |
| Dynamic Joiner | `pipelines/spark/value/ads_join.py` (поток × поток, водяные знаки, окно 2 мин) | найденные пары «просмотр → показ» сверяются с `ads.jsonl` генератора |
| Metadata Decorator | `pipelines/spark/value/enrich_stream.py` (заголовки Kafka), `userMetadata` коммитов Delta в `enrich_visits.py` | у каждого сообщения `job_version` и `batch_version`, сумма по пакетам = входу |
| Distributed Aggregator | `pipelines/spark/value/cube_daily.py` (куб, перекос, соление) | сумма куба = строкам витрины; Exchange в плане; три способа подсчёта дают один результат |
| Local Aggregator | `pipelines/spark/value/local_agg.py` (sortWithinPartitions + mapPartitions) | пользователь в одном разделе Kafka; нет Exchange; результат = groupBy |

Запуск:

```bash
bash labs/lab-04-value/demo.sh       # всё с проверками, ~25 минут → results.json
python labs/lab-04-value/bench.py    # замеры объём → время, перемешивание, память, ~2 часа → bench.json
python reports/lab-04/make_report.py # отчёт .docx
```

Данные: `blogsim batch` за двое суток с 2026-12-17 (схема v2, висячие ссылки 0,5%, 10 горячих статей),
`blogsim oltp` для изменений пользователей, `blogsim stream` с новым потоком показов рекламы (`ads.share_pct`).
Для замеров: таблицы silver лабы 3 (до 12,5 млн строк, 2,7 ГБ), потоки 0,1–1,6 млн визитов с показами,
топик `lab04_local` на 4 млн сообщений (1 млн пользователей).
