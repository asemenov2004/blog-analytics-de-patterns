"""Отчёт по лабораторной № 3 «Паттерны идемпотентности» (гл. 4 книги Конечны).

Цифры — из labs/lab-03-idempotency/results.json (demo.sh) и bench.json (bench.py), листинги — из кода
репозитория, скриншоты — reports/lab-03/img/*.png (shots.py). Запуск: python reports/lab-03/make_report.py
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "reports/lib"))
from docx_report import Report  # noqa: E402

IMG = HERE / "img"
OUT = HERE / "Отчет_Лаб3_ТКР_Семенов.docx"
LAB = ROOT / "labs/lab-03-idempotency"
R = json.loads((LAB / "results.json").read_text(encoding="utf-8"))
B = json.loads((LAB / "bench.json").read_text(encoding="utf-8"))
SILVER = "pipelines/spark/idempotency/visits_silver.py"
DWH = "pipelines/airflow/dags/visits_dwh_hourly.py"
MERGE = "pipelines/spark/idempotency/users_merge.py"
STREAM = "pipelines/spark/idempotency/article_windows_stream.py"
PROXY = "pipelines/airflow/dags/devices_proxy.py"
DAY1 = "2026-12-01"


def code(rel: str, start: str, end: str) -> str:
    text = (ROOT / rel).read_text(encoding="utf-8")
    text = re.sub(r'^""".*?"""\n', "", text, count=1, flags=re.S)
    lines = text.splitlines()
    i = next(k for k, s in enumerate(lines) if start in s)
    j = next(k for k, s in enumerate(lines[i:], i) if end in s)
    return "\n".join(lines[i:j + 1])


def n(x) -> str:
    if isinstance(x, float):
        x = round(x, 1) if x >= 10 else round(x, 2)
    return f"{x:,}".replace(",", " ").replace(".", ",")


def mb(b: float) -> str:
    """Байты → «12,3 МБ» / «1,92 ГБ» (1 МБ = 1024² байт)."""
    if b >= 1024 ** 3:
        return f"{b / 1024 ** 3:.2f} ГБ".replace(".", ",")
    return f"{b / 1024 ** 2:.1f} МБ".replace(".", ",")


def mbps(b: float, s: float) -> str:
    return f"{b / 1024 ** 2 / s:.1f}".replace(".", ",")


def save(fig, name: str) -> Path:
    fig.tight_layout()
    path = IMG / f"{name}.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def hour_rows(snap: dict, day: str) -> dict[int, int]:
    return {x["hour"]: x["visits"] for x in R[snap]["dwh"] if x["day"] == day}


def silver(snap: str, day: str, hour: int) -> dict:
    run = next(r for r in R[snap]["runs"] if r["logical_date"].startswith(f"{day}T{hour:02d}"))
    return run["silver"] or {}


def chart_fmc() -> Path:
    truth = {x["hour"]: x["lines"] for x in R["landing"] if x["day"] == DAY1}
    steps = [("first_load", "первая загрузка"), ("rerun_day", "повтор суток"),
             ("rerun_hour", "повтор часа 02"), ("repaired", "повтор суток после него")]
    fig, ax = plt.subplots(figsize=(8, 3.4), dpi=150)
    w = 0.2
    colors = ["#2b7bba", "#16a085", "#c0392b", "#8e44ad"]
    for i, (key, label) in enumerate(steps):
        v = hour_rows(key, DAY1)
        ax.bar([h + (i - 1.5) * w for h in range(4)], [v[h] / 1000 for h in range(4)], w, label=label, color=colors[i])
    for h in range(4):
        ax.hlines(truth[h] / 1000, h - 0.42, h + 0.42, colors="black", linestyles="--", linewidth=1)
    ax.plot([], [], "k--", linewidth=1, label="строк во входном файле")
    ax.set_xticks(range(4), [f"{h:02d}:00" for h in range(4)])
    ax.set_xlabel(f"час суток {DAY1}")
    ax.set_ylabel("визитов в витрине, тыс.")
    ax.legend(fontsize=7, ncol=3, loc="upper left")
    ax.set_ylim(0, max(hour_rows("rerun_hour", DAY1).values()) / 1000 * 1.3)
    return save(fig, "chart_fmc")


def chart_merge() -> Path:
    mc, sb = R["merger_check"], R["stateful_backfill"]["checks"]
    labels = ["после повтора\nинтервала 2", "после повтора\nинтервала 3", "после повтора\nинтервала 4"]
    merger = [mc[k]["extra"] + mc[k]["missing"] + mc[k]["different"]
              for k in ("after_rerun_2", "after_rerun_3", "after_rerun_4")]
    stateful = [c["extra"] + c["missing"] + c["different"] for c in sb[1:]]
    fig, ax = plt.subplots(figsize=(8, 3.2), dpi=150)
    x = range(3)
    b1 = ax.bar([i - 0.18 for i in x], merger, 0.36, label="Merger", color="#c0392b")
    b2 = ax.bar([i + 0.18 for i in x], stateful, 0.36, label="Stateful Merger", color="#2b7bba")
    ax.bar_label(b1, fontsize=8)
    ax.bar_label(b2, fontsize=8)
    ax.set_xticks(list(x), labels)
    ax.set_ylabel("строк не как в эталоне")
    ax.legend(fontsize=8)
    ax.set_ylim(0, max(merger) * 1.25 + 1)
    return save(fig, "chart_merge")


def chart_bench_delta() -> Path:
    d = B["delta"]
    gb = [x["raw_bytes"] / 1024 ** 3 for x in d]
    fig, ax = plt.subplots(figsize=(8, 3.6), dpi=150)
    for key, label, c, m in (("full_rebuild", "полная перезапись таблицы", "#c0392b", "s"),
                             ("merge", "MERGE по event_id", "#8e44ad", "^"),
                             ("replace_where", "replaceWhere по партиции часа", "#2b7bba", "o")):
        ax.plot(gb, [x[key]["median_s"] for x in d], f"{m}-", color=c, label=label)
    ax.set_xlabel("объём таблицы silver, ГБ исходного JSON")
    ax.set_ylabel("время перезапуска одного часа, с")
    ax.set_ylim(0, max(x["full_rebuild"]["median_s"] for x in d) * 1.15)
    ax.set_xlim(left=0)
    for x, g in zip(d, gb, strict=True):
        ax.annotate(f"{x['hours']} ч", (g, x["full_rebuild"]["median_s"]), textcoords="offset points",
                    xytext=(0, 6), ha="center", fontsize=7)
    ax.legend(fontsize=8)
    return save(fig, "chart_bench_delta")


def chart_bench_pg() -> Path:
    p = B["postgres"]
    gb = [x["table_bytes"] / 1024 ** 3 for x in p]
    fig, ax = plt.subplots(figsize=(8, 3.6), dpi=150)
    best = [x["delete"]["min_s"] for x in p]
    ax.vlines(gb, best, [x["delete"]["max_s"] for x in p], color="#c0392b", alpha=0.25, linewidth=6,
              label="DELETE: разброс по 5 повторам")
    for vals, label, c, m in ((best, "DELETE одних суток", "#c0392b", "s"),
                              ([x["vacuum"]["min_s"] for x in p], "VACUUM после DELETE", "#e67e22", "D"),
                              ([x["truncate"]["min_s"] for x in p], "TRUNCATE таблицы суток", "#2b7bba", "o"),
                              ([x["drop"]["min_s"] for x in p], "DROP таблицы суток", "#16a085", "^")):
        ax.plot(gb, vals, f"{m}-", color=c, label=label)
    for x, g, v in zip(p, gb, best, strict=True):
        ax.annotate(f"{x['days']} сут.", (g, v), textcoords="offset points", xytext=(12, -3), fontsize=7)
    ax.set_xlabel("размер таблицы в Postgres, ГБ")
    ax.set_ylabel("время очистки суток, с (лучшее из 5)")
    ax.set_ylim(bottom=0)
    ax.set_xlim(left=0)
    ax.legend(fontsize=7, loc="upper left")
    return save(fig, "chart_bench_pg")


def build() -> None:  # noqa: PLR0915
    IMG.mkdir(exist_ok=True)
    D = Report(lab=3, topic="Паттерны идемпотентности", out=OUT)
    g, g2 = R["generator"]["batch"], R["generator"]["batch2"]
    d192 = next(x for x in B["delta"] if x["hours"] == 192)
    land = {(x["day"], x["hour"]): x for x in R["landing"]}

    D.para("Тема: «Паттерны идемпотентности».")
    D.para("Цель работы: реализовать паттерны из главы 4 книги Б. Конечны «Инженерия данных. Паттерны "
           "проектирования» на проекте платформы аналитики блогов и проверить, что повторный запуск любого "
           "шага конвейера не портит данные. В главе семь паттернов: Fast Metadata Cleaner, Data Overwrite, "
           "Merger, Stateful Merger, Keyed Idempotency, Transactional Writer и Proxy. Идемпотентность здесь "
           "понимается как в книге: сколько раз ни запускай задание, результат один и тот же, без дубликатов.")

    # ---------------------------------------------------------------- стенд
    D.h1("Стенд и данные")
    D.para("Стенд тот же, что в лабораторных № 1 и 2: Postgres 16 как OLTP-источник и хранилище витрин (база "
           "dwh), Redpanda в роли Kafka, Debezium для CDC, SeaweedFS в роли S3, Spark 3.5.8 с Delta Lake 3.3.3 и "
           "Airflow 3.3.2. Для этой работы в базе dwh добавлены две роли: dwh_loader (загрузчик без прав "
           "суперпользователя) и dwh_archive (владелец неизменяемых таблиц, войти под ней нельзя).")
    D.para(f"Данные дал генератор blogsim. Часовые файлы визитов за 8 суток (с 1 по 8 декабря 2026 года): "
           f"{mb(d192['raw_bytes'])} JSON, записей {n(d192['rows'])}, то есть около 11 МБ и 32 тысяч визитов в час. "
           f"Для замеров сгенерированы ещё 8 суток с другим зерном случайности, записей {n(g2['records'])}. "
           "Изменения пользователей шли через blogsim oltp в Postgres и дальше через Debezium в Kafka. Поток "
           "визитов для стриминга дал blogsim stream, снимки справочника устройств дал blogsim provider.")
    D.para("Дефекты генератора (дубли, опоздания, битые записи, боты) в этой работе выключены. Их разбирала "
           "лабораторная № 2, а здесь важно другое: если в результате появилась лишняя строка или пропала нужная, "
           "это может быть только следствием перезапуска. Поэтому каждая проверка сравнивает результат с "
           f"источником, которого конвейер не касается. Раскладка паттернов по проекту приведена в таблице "
           f"{D.next_tab()}, решения записаны в docs/adr/0008-idempotency-layout.md.")
    D.table([["Паттерн", "Где в проекте", "С чем сверяется"],
             ["Data Overwrite", "visits_silver.py: час визитов → Delta silver/visits", "строки во входном файле часа"],
             ["Fast Metadata Cleaner", "DAG visits_dwh_hourly: таблица на сутки + view",
              "строки во входных файлах"],
             ["Transactional Writer", "загрузка часа в Postgres; коммит Delta", "состояние до сбоя"],
             ["Merger", "users_merge.py: CDC users → Delta silver/users", "таблица users в Postgres"],
             ["Stateful Merger", "DAG users_silver_merge + таблица версий", "снимки users на конец интервалов"],
             ["Keyed Idempotency", "article_windows_stream.py: окна статей → Postgres",
              "число сообщений в топике"],
             ["Proxy", "DAG devices_proxy: версии справочника + view", "файлы снимков поставщика"]],
            "Паттерны главы 4 в проекте", widths=[3.6, 7, 5], size=10)

    D.h1("Ход работы")
    # ---------------------------------------------------------------- Data Overwrite
    D.h2("1. Data Overwrite: перезапись данных (с. 112)")
    a1, a2 = R["append_1"], R["append_2"]
    D.para("Задача из книги: ежедневное задание пишет в объектное хранилище, и каждый перезапуск добавляет "
           "копию данных. Метаданных, которые умеют быстро удалять (TRUNCATE, DROP), у объектного хранилища нет, "
           "поэтому замена делается на уровне данных: модуль записи сам удаляет старое перед записью нового.")
    D.para(f"В проекте так работает Spark-задание visits_silver.py (листинг {D.next_lst()}). Оно берёт одну "
           "часовую партицию из landing, разбирает JSON и пишет в Delta-таблицу silver/visits в режиме overwrite "
           "с условием replaceWhere на дату и час. Delta заменяет только эту партицию, остальные часы не "
           "трогает. Агрегат часа по статьям ложится рядом обычными CSV-файлами в staging, тоже в режиме "
           "overwrite, как в примере 4.5 книги. В лабораторной № 1 replaceWhere уже встречался внутри Incremental "
           "Loader, здесь он вынесен в отдельный паттерн и проверен повторами.")
    D.listing(code(SILVER, 'writer = visits.write.format("delta")', "writer.mode(\"append\").save(args.output)"),
              "Перезапись партиции часа в silver")
    rows = [["Час", "Строк во входном файле", "Объём файла", "Silver после загрузки", "После повтора суток",
             "Версия Delta"]]
    for h in range(4):
        L = land[(DAY1, h)]
        rows.append([f"{h:02d}:00", n(L["lines"]), mb(L["bytes"]), n(silver("first_load", DAY1, h)["silver_rows"]),
                     n(silver("rerun_day", DAY1, h)["silver_rows"]),
                     f"{silver('first_load', DAY1, h)['version_after']} → {silver('rerun_day', DAY1, h)['version_after']}"])
    D.para(f"Каждый час первых суток загружался, а потом перезапускался целиком (таблица {D.next_tab()}). Версия "
           "таблицы при повторе растёт, то есть запись действительно была, а число строк остаётся тем же и "
           "совпадает с числом строк во входном файле.")
    D.table(rows, "Data Overwrite: строки часа в silver до и после повтора", widths=[1.6, 3, 2.2, 3, 3, 2.4], size=10)
    D.para(f"Для сравнения тот же час 01:00 записан в отдельную таблицу дважды в режиме append: после первой "
           f"записи в ней {n(a1['silver_rows'])} строк, после второй {n(a2['silver_rows'])}. Ровно вдвое больше, "
           "и отличить копию от оригинала по самим данным нельзя.")

    # ---------------------------------------------------------------- Fast Metadata Cleaner
    D.h2("2. Fast Metadata Cleaner: быстрая очистка метаданных (с. 106)")
    rh, rp = hour_rows("rerun_hour", DAY1), hour_rows("repaired", DAY1)
    D.para("Перезапись через DELETE работает, пока таблица маленькая. DELETE сначала ищет строки, потом "
           "переписывает файлы, и с ростом таблицы становится всё медленнее. Книга предлагает хранить набор "
           "данных в нескольких физических таблицах, а очищать их операциями над метаданными: TRUNCATE или "
           "DROP. Таблицы снаружи собираются в одно представление.")
    D.para(f"Витрина визитов по статьям в Postgres устроена так: на каждые сутки своя таблица "
           f"dwh.article_visits_dYYYYMMDD, а читатели ходят в view dwh.article_visits, где таблицы суток "
           f"объединены через UNION ALL. DAG visits_dwh_hourly запускается каждый час (рисунок {D.next_fig()}). "
           "Первая задача пишет silver (паттерн из пункта 1), вторая смотрит на час запуска, это ветвление "
           f"BranchPythonOperator из примера 4.1 (листинг {D.next_lst()}). В час 00 выполняется ветка "
           "prepare_day_table: создать таблицу суток, если её нет, очистить её TRUNCATE и пересобрать view. В "
           "остальные часы ветка пропускается, и загрузка просто дописывает строки часа.")
    D.figure(IMG / "airflow_visits_dwh.png", "DAG visits_dwh_hourly в Airflow", max_cm=16)
    D.listing(code(DWH, "@task.branch", 'cur.execute(f"CREATE OR REPLACE VIEW {VIEW} AS {union}")'),
              "Ветвление по часу и подготовка таблицы суток")
    D.para("У паттерна есть важное свойство, книга говорит о нём на с. 110: гранулярность идемпотентности "
           "равна гранулярности таблицы. Здесь таблица одна на сутки, значит, перезапускать можно только сутки "
           "целиком, начиная с часа 00. Это видно на рисунке "
           f"{D.next_fig()}. Первые сутки загружены, потом перезапущены целиком: витрина не изменилась и по "
           "каждому часу совпадает со входными файлами. Затем отдельно перезапущен час 02. Очистки в этом "
           f"запуске не было, и визитов за этот час стало {n(rh[2])} вместо {n(land[(DAY1, 2)]['lines'])}. "
           f"Перезапуск суток с часа 00 всё вернул: {n(rp[2])}.")
    D.figure(chart_fmc(), "Визиты по часам первых суток в витрине после каждого шага", max_cm=16)

    # ---------------------------------------------------------------- Transactional Writer
    D.h2("3. Transactional Writer: транзакционный писатель (с. 133)")
    tf, af_, tr = hour_rows("tx_fail", "2026-12-02"), hour_rows("autocommit_fail", "2026-12-02"), \
        hour_rows("tx_repaired", "2026-12-02")
    aud = {k: next((a["loads"] for a in R[k]["audit"] if a["table"].endswith("20261202") and a["hour"] == 1), 0)
           for k in ("first_load", "tx_fail", "autocommit_fail", "tx_repaired")}
    t2 = land[("2026-12-02", 1)]["lines"]
    D.para("Повторы после сбоя опасны тем, что сбой может случиться посреди записи. Часть строк уже записана, "
           "задание перезапускается и пишет их ещё раз. Транзакция решает это по принципу «всё или ничего»: "
           "пока нет фиксации, читатели изменений не видят, а при ошибке они откатываются.")
    D.para(f"В DAG visits_dwh_hourly загрузка часа делает две записи: строки часа в таблицу суток и строку в "
           f"журнал загрузок dwh.load_audit (листинг {D.next_lst()}). Обе идут в одной транзакции. Чтобы "
           "проверить, что это работает, между двумя записями вставлен искусственный сбой. Он включается "
           "переменной Airflow lab03_load_fault. Для сравнения та же загрузка запускалась в режиме autocommit, "
           "когда каждый оператор фиксируется сразу.")
    D.listing(code(DWH, "conn.autocommit = bool(conf.get(\"autocommit\"))", "conn.close()"),
              "Загрузка часа в одной транзакции")
    D.table([["Шаг (час 01:00 вторых суток)", "Визитов в витрине", "Записей в журнале"],
             ["до сбоя", n(hour_rows("first_load", "2026-12-02")[1]), n(aud["first_load"])],
             ["сбой в транзакции", n(tf[1]), n(aud["tx_fail"])],
             ["сбой при autocommit", n(af_[1]), n(aud["autocommit_fail"])],
             ["перезапуск суток после этого", n(tr[1]), n(aud["tx_repaired"])]],
            f"Сбой посреди загрузки часа (строк во входном файле {n(t2)})", widths=[6.5, 4, 4], size=10)
    D.para(f"Итог в таблице {D.tab}. При сбое внутри транзакции витрина и журнал остались такими же, как до "
           "сбоя. В режиме autocommit строки часа записались второй раз, а запись в журнал нет: в витрине "
           "дубль, и по журналу его даже не найти. Перезапуск суток с часа 00 через TRUNCATE вернул всё к норме.")
    df = R["delta_fail"]
    D.para("Вторая реализация, на уровне всего задания, встроена в Delta Lake: файлы данных могут быть "
           "записаны, но читатель их не увидит, пока в журнал _delta_log не попадёт запись о фиксации. Это "
           "проверено флагом --fail-task в visits_silver.py: запись часа 03:00 идёт четырьмя задачами Spark, "
           f"последняя падает. Версия таблицы до и после сбоя одна и та же ({df['version_before']}), читатель "
           f"видит {n(df['silver_rows'])} строк часа, как и до сбоя. При этом в каталоге часа на S3 лежит "
           f"{n(df['parquet_on_s3'])} parquet-файлов, а в текущей версии таблицы только {n(df['files_in_log'])}. "
           f"Из остальных {n(df['orphan_files'])} файлов три записаны упавшим заданием, а ещё "
           f"{n(df['orphan_files'] - 3)} остались от "
           "прошлых перезаписей этого часа (с. 113 книги: перезапись не удаляет данные сразу, они нужны для "
           "time travel). Убирает такие файлы VACUUM.")

    # ---------------------------------------------------------------- Merger
    D.h2("4. Merger: слияние (с. 115)")
    snap, iv = R["users_snapshot"], R["intervals"]["intervals"]
    D.para("Когда приходит не весь набор данных, а только изменения, перезаписать набор нельзя, его "
           "приходится сливать с изменениями. Так устроен поток CDC пользователей: Debezium из лабораторной № 1 "
           "отдаёт в Kafka вставки, обновления и удаления строк таблицы users, а их нужно привести к таблице "
           "silver/users, которая в каждый момент совпадает с источником.")
    D.para(f"Debezium в лабораторной № 1 стартовал без снимка уже существующих строк, поэтому в CDC есть только "
           f"изменения. Начальное состояние снимается отдельно: таблица users читается по JDBC "
           f"(строк в снимке {n(snap['rows'])}). Дальше задание users_merge.py берёт изменения за свой интервал по "
           f"времени коммита в Postgres (листинг {D.next_lst()}). У одного пользователя за интервал бывает "
           "несколько изменений, к MERGE идёт последнее по LSN, иначе целевая строка совпала бы с несколькими "
           "строками источника и MERGE упал бы. Удаление проходит как DELETE, а вставка разрешена только "
           "неудалённым записям. Без этого условия запись, созданная и удалённая в одном интервале, "
           "«воскресла» бы, книга показывает это на рисунке 4.4.")
    D.listing(code(MERGE, "(target.alias(\"t\").merge(last.alias(\"s\")", ".execute())"),
              "MERGE изменений пользователей")
    D.para("Для проверки blogsim oltp делал изменения в Postgres четырьмя пачками по 200 операций, по одной "
           "в каждом двухминутном интервале. В конце каждого интервала таблица users копировалась в схему "
           f"lab03_truth, это эталон. Интервалы начинались в {', '.join(x[11:16] for x in iv)} UTC. Сверка идёт "
           "построчно по ключу: сколько строк лишних, сколько не хватает и сколько отличаются хотя бы одним "
           f"полем. Результат по интервалам в таблице {D.next_tab()}.")
    rows = [["Интервал", "Изменений CDC", "Вставлено", "Обновлено", "Удалено", "Строк в silver"]]
    for k in range(4):
        x = R[f"merger_{k + 1}"]
        mm = x["merge_metrics"]
        rows.append([iv[k][11:16], n(x["cdc_events"]), mm["numTargetRowsInserted"], mm["numTargetRowsUpdated"],
                     mm["numTargetRowsDeleted"], n(x["rows"])])
    D.table(rows, "Merger: четыре интервала изменений", widths=[2.4, 2.8, 2.4, 2.4, 2.2, 2.8], size=10)
    mc = R["merger_check"]
    c4, c2 = mc["after_run_4"], mc["after_rerun_2"]
    D.para(f"После четвёртого интервала silver/users совпала с эталоном полностью: {n(c4['rows'])} строк, "
           f"лишних {c4['extra']}, недостающих {c4['missing']}, отличий {c4['different']}. Повтор любого "
           "интервала на этом месте тоже ничего не ломает: MERGE с теми же изменениями приводит строки к тем "
           "же значениям.")
    D.para("Слабое место паттерна книга показывает на таблице 4.2: бэкфилл. Если перезапустить интервал 2, "
           "MERGE применяется не к состоянию после интервала 1, а к последнему. Так и вышло: после повтора "
           f"интервала 2 таблица отличается от эталона на конец интервала 2 на {n(c2['extra'])} лишних строк "
           f"(пользователи, созданные позже), {n(c2['missing'])} недостающих (удалены позже) и "
           f"{n(c2['different'])} строк с чужими значениями. Пока бэкфилл не дойдёт до последнего интервала, "
           "потребители видят данные, которых в тот момент не было.")

    # ---------------------------------------------------------------- Stateful Merger
    D.h2("5. Stateful Merger: слияние с сохранением состояния (с. 120)")
    un, ub = R["users_normal"], R["users_backfill"]
    D.para("Stateful Merger добавляет к слиянию таблицу состояний: какая версия Delta-таблицы получилась после "
           "каждого запуска. Перед слиянием запуск смотрит на версию, записанную предыдущим запуском. Если "
           "текущая версия таблицы новее, значит, идёт бэкфилл, и таблица сначала откатывается к той версии "
           "(RESTORE). Если записи нет совсем, это первый запуск, таблица очищается. Шаги показаны на рисунке "
           "4.5 книги.")
    D.para(f"DAG users_silver_merge (рисунок {D.next_fig()}) запускает тот же users_merge.py в режиме stateful. "
           f"Таблица состояний silver/users_versions хранит пару «начало интервала, версия» (листинг "
           f"{D.next_lst()}). Без версии предыдущего запуска таблица очищается и в неё заливается начальный "
           "снимок. Все три шага выполняются одной Spark-задачей. Если упадёт запись версии, повтор задачи "
           "увидит лишнюю версию и откатит её, поэтому объединение шагов на корректность не влияет.")
    D.figure(IMG / "airflow_users_merge.png", "DAG users_silver_merge в Airflow", max_cm=16)
    D.listing(code(MERGE, "prev = (spark.read.format(\"delta\").load(args.versions)",
                   'res["restore"] = "none"'), "Восстановление таблицы при бэкфилле")
    rows = [["Интервал", "Обычный запуск", "Версия", "Бэкфилл", "Версия", "Сверка с эталоном"]]
    for a, b, c in zip(un, ub, R["stateful_backfill"]["checks"], strict=True):
        ra, rb = a["result"], b["result"]
        ok = "совпадает" if c["extra"] == c["missing"] == c["different"] == 0 else "расходится"
        rows.append([a["logical_date"][11:16], ra["restore"], ra["merge_version"], rb["restore"], rb["merge_version"], ok])
    D.para(f"Сначала прошли четыре обычных запуска, потом бэкфилл интервалов 2–4 через очистку задач в Airflow "
           f"(таблица {D.next_tab()}). Бэкфилл интервала 2 увидел, что таблица уже на пятой версии, а интервал 1 "
           "оставил вторую, и откатил её. Интервалы 3 и 4 после этого шли как обычные запуски: версия "
           "предыдущего запуска к тому моменту уже совпадала с текущей. Каждая версия из таблицы состояний, до "
           "бэкфилла и после него, совпала со своим эталоном построчно.")
    D.table(rows, "Stateful Merger: действия перед слиянием и сверка версий", widths=[2, 3.6, 1.6, 3.6, 1.6, 3],
            size=10)
    D.para(f"Разница между двумя паттернами на бэкфилле показана на рисунке {D.next_fig()}: сколько строк "
           "отличается от эталона своего интервала после каждого повторного запуска.")
    D.figure(chart_merge(), "Расхождение с эталоном во время бэкфилла", max_cm=15)

    # ---------------------------------------------------------------- Keyed Idempotency
    D.h2("6. Keyed Idempotency: идемпотентность на основе ключей (с. 127)")
    kf, kr = R["keyed_fail"], R["keyed_restart"]
    D.para("Если у каждой строки результата есть ключ, который получается одинаковым при любом запуске, "
           "повторная запись просто заменит строку, а не добавит новую. Главное, по книге, строить ключ из "
           "неизменяемых свойств. Время события для ключа сессии не годится: опоздавшее событие сдвинет начало "
           "сессии, и после перезапуска ключ станет другим. Поэтому книга берёт время добавления записи в Kafka.")
    D.para(f"В проекте паттерн применён к стриминговому заданию article_windows_stream.py (листинг "
           f"{D.next_lst()}). Оно читает визиты из Kafka и считает визиты статьи в окнах по 5 минут. Ключ "
           "строки результата (article_id, window_start): статья и начало окна. Окна фиксированные, поэтому "
           "начало окна определяется временем самого события и при повторе не меняется. Запись в Postgres идёт "
           "через INSERT … ON CONFLICT DO UPDATE: в реляционной базе вставка с существующим ключом падает, книга "
           "отмечает это на с. 130. Для сравнения те же строки пишутся во вторую таблицу с суррогатным ключом "
           "gen_random_uuid().")
    D.listing(code(STREAM, "UPSERT = (", "FROM dwh.article_windows_stage\")"), "Запись по ключу и по uuid")
    D.para(f"В топик lab03_visits было отправлено {n(kr['topic_messages'])} визитов ({mb(kr['topic_bytes'])}). "
           f"Задание читало их батчами примерно по 10 000 (номера батчей с нуля) и упало сразу после записи "
           f"четвёртого батча, номер 3, до фиксации в checkpoint. "
           f"Повторный запуск с тем же checkpoint обработал батч 3 ещё раз и дочитал топик. Итог в таблице "
           f"{D.next_tab()}.")
    D.table([["", "Таблица с ключом", "Таблица с uuid"],
             ["строк после падения", n(kf["keyed_rows"]), n(kf["uuid_rows"])],
             ["строк после рестарта", n(kr["keyed_rows"]), n(kr["uuid_rows"])],
             ["разных ключей (статья, окно)", n(kr["keyed_rows"]), n(kr["uuid_keys"])],
             ["сумма визитов", n(kr["keyed_visits"]), n(kr["uuid_visits"])]],
            f"Keyed Idempotency: {n(kr['topic_messages'])} визитов, падение после батча 3",
            widths=[6, 4, 4], size=10)
    D.para(f"В таблице с ключом на каждую пару (статья, окно) одна строка, а сумма визитов ровно "
           f"{n(kr['keyed_visits'])}, как в топике. В таблице с uuid лишних строк {n(kr['uuid_rows'] - kr['uuid_keys'])}, "
           f"лишних визитов {n(kr['uuid_visits'] - kr['topic_messages'])}. Они появились по двум причинам: "
           "повтор батча 3 после рестарта и обычная работа потоковой агрегации, которая выдаёт обновлённое "
           "значение окна каждый раз, когда в окно приходят новые события. С ключом обе причины безопасны, без "
           "ключа строки копятся.")

    # ---------------------------------------------------------------- Proxy
    D.h2("7. Proxy: заместитель (с. 138)")
    px = R["proxy"]
    D.para("Последний паттерн для случая, когда данные нельзя менять совсем: например, нужно хранить каждую "
           "версию справочника. Каждая загрузка пишет новую таблицу, после записи право на изменение у неё "
           "отбирается, а читатели ходят через представление, которое показывает на последнюю версию.")
    D.para(f"DAG devices_proxy (листинг {D.next_lst()}) делает это для снимков справочника устройств. Задача "
           "load_version от имени dwh_loader создаёт таблицу dwh.devices_v<время старта запуска> и заливает в "
           "неё снимок. Имя берётся из времени старта, как в примере 4.25, поэтому перезапуск не перезаписывает "
           "старую таблицу, а создаёт новую. Задача freeze от имени администратора передаёт таблицу роли "
           "dwh_archive и оставляет загрузчику только чтение. Задача refresh_view переключает view dwh.devices. "
           "В лабораторной № 1 Full Loader тоже писал версии в отдельные таблицы, но удалял старые и не "
           "запрещал их менять. Здесь версии остаются навсегда и защищены правами.")
    D.listing(code(PROXY, "def freeze(loaded: dict)", "cur.execute(f\"CREATE OR REPLACE VIEW dwh.devices"),
              "Заморозка версии и переключение view")
    rows = [["Таблица", "Снимок", "Строк", "Владелец", "md5 содержимого"]]
    order = [1, 2, 3, 2]
    for v, s in zip(px["versions"], order, strict=True):
        rows.append([v["table"], str(s), n(v["rows"]), v["owner"], v["md5"][:12] + "…"])
    D.para(f"Генератор выдал три снимка по {n(px['snapshot_rows'][0])} строк. DAG прогнан по ним по очереди, "
           f"потом ещё раз по второму снимку, как при перезапуске (таблица {D.next_tab()}). Получилось четыре "
           "таблицы. У второй и четвёртой одинаковый md5, потому что это один и тот же снимок, а вторая "
           f"таблица после перезапуска не изменилась. View показывает на {px['view_table']} и отдаёт "
           f"{n(px['view_rows'])} строк.")
    D.table(rows, "Версии справочника устройств", widths=[5.2, 1.6, 1.6, 2.8, 3.6], size=10)
    at = px["loader_attempts"]
    D.para("Затем от имени dwh_loader были попытки изменить самую первую версию. DELETE, INSERT и TRUNCATE "
           f"получили «{at['delete']['error'].removeprefix('ERROR:  ')}», DROP получил "
           f"«{at['drop']['error'].removeprefix('ERROR:  ')}». GRANT ALL самому себе выполнился без ошибки, но "
           "Postgres ответил, что ни одного права не выдано. Откат на предыдущую версию делается одной командой "
           f"CREATE OR REPLACE VIEW: после неё view отдал {n(px['rollback']['rows'])} строк "
           f"предыдущей версии, затем вернулся на последнюю.")

    # ---------------------------------------------------------------- bench
    D.h1("Влияние объёма данных на скорость")
    st = B["setup"]
    dl, pg = B["delta"], B["postgres"]
    D.para("Идемпотентный перезапуск чего-то стоит, и цена зависит от объёма уже накопленных данных. Это и "
           "проверялось. Сценарий лежит в labs/lab-03-idempotency/bench.py, сырые цифры в bench.json. Объём "
           "указан и в строках, и в байтах. Каждое измерение в Delta повторялось "
           f"{st['repeats']} раза (в таблице медиана), в Postgres {st['pg_repeats']} раз. Spark работал в режиме {st['spark'].split(',')[0]} с "
           "2 ГБ памяти драйвера, Postgres 16 с настройками по умолчанию.")
    D.para("Опыт 1: перезапуск одного часа в Delta. Таблица silver строилась из 24, 48, 96, 192 и 384 часов визитов, "
           "после чего час 00:00 первых суток перезаписывался тремя способами. replaceWhere заменяет только "
           "партицию часа (Data Overwrite). MERGE по event_id делает то же через слияние, без условия на "
           "партицию, как в простом upsert. Полная перезапись заново строит всю таблицу из landing. После каждого "
           f"способа проверялось, что число строк не изменилось. Результат в таблице {D.next_tab()} и на "
           f"рисунке {D.next_fig()}.")
    D.table([["Часов", "Строк", "JSON", "Delta", "replaceWhere, с", "MERGE, с", "Полная, с", "Полная, МБ/с"]]
            + [[x["hours"], n(x["rows"]), mb(x["raw_bytes"]), mb(x["delta_bytes"]),
                n(x["replace_where"]["median_s"]), n(x["merge"]["median_s"]), n(x["full_rebuild"]["median_s"]),
                mbps(x["raw_bytes"], x["full_rebuild"]["median_s"])] for x in dl],
            "Время перезапуска одного часа в зависимости от объёма таблицы",
            widths=[1.4, 2.2, 2, 2, 2.2, 1.8, 1.8, 2.2], size=9)
    D.figure(chart_bench_delta(), "Перезапуск одного часа в Delta: три способа", max_cm=16)
    lo, hi = dl[0], dl[-1]
    rw = [x["replace_where"]["median_s"] for x in dl]
    D.para(f"Объём вырос в {hi['hours'] // lo['hours']} раз, с {mb(lo['raw_bytes'])} до {mb(hi['raw_bytes'])} "
           f"исходного JSON (строк {n(lo['rows'])} и {n(hi['rows'])}). replaceWhere на всех размерах занимал от "
           f"{n(min(rw))} до {n(max(rw))} с: он читает и пишет один час ({mb(lo['hour_raw_bytes'])}), остальные "
           f"партиции не трогает. Полная перезапись выросла с {n(lo['full_rebuild']['median_s'])} до "
           f"{n(hi['full_rebuild']['median_s'])} с вместе с объёмом, на самой большой таблице это "
           f"{mbps(hi['raw_bytes'], hi['full_rebuild']['median_s'])} МБ/с исходного JSON. MERGE вырос с "
           f"{n(lo['merge']['median_s'])} до {n(hi['merge']['median_s'])} с, то есть рос заметно медленнее полной перезаписи. "
           "Delta при слиянии читает из таблицы только колонку ключа, а переписывает лишь файлы, где нашлись "
           "совпадения, то есть файлы одного часа. Но поиск совпадений всё равно идёт по всей таблице, поэтому "
           "время растёт с объёмом, а replaceWhere от объёма не зависит.")
    D.para("Опыт 2: очистка суток в Postgres. Те же визиты загружены в Postgres таблицами на сутки, как в "
           "Fast Metadata Cleaner, и из них же собрана одна большая таблица на 2, 4, 8 и 16 суток. В большой "
           "таблице сутки удалялись через DELETE по колонке дня (индекса по ней нет, это таблица фактов, в "
           "которую только пишут), после этого запускался VACUUM, чтобы освободить место, и сутки "
           "возвращались обратно. Перед замерами таблица прогревалась чтением, а перед каждым DELETE делалась "
           "контрольная точка, чтобы она не попала внутрь замера. Коннектор Debezium на это время "
           "останавливался: он разбирает весь журнал WAL, а замер пишет его гигабайтами. В раскладке по суткам те же сутки очищались через TRUNCATE и DROP их "
           f"таблицы, внутри транзакции с откатом. Результат в таблице {D.next_tab()} и на рисунке {D.next_fig()}.")
    D.table([["Суток", "Строк", "Размер таблицы", "DELETE, с", "Разброс DELETE, с", "VACUUM, с", "TRUNCATE, с",
              "DROP, с"]]
            + [[x["days"], n(x["rows"]), mb(x["table_bytes"]), n(x["delete"]["min_s"]),
                f"{n(x['delete']['min_s'])}–{n(x['delete']['max_s'])}", n(x["vacuum"]["min_s"]),
                n(x["truncate"]["min_s"]), n(x["drop"]["min_s"])] for x in pg],
            f"Очистка одних суток ({mb(pg[0]['day_bytes'])}, {n(pg[0]['day_rows'])} строк), лучшее время из "
            f"{st['pg_repeats']} повторов", widths=[1.3, 2.2, 2.4, 1.7, 2.4, 1.8, 2, 1.6], size=9)
    D.figure(chart_bench_pg(), "Очистка суток в Postgres: DELETE против TRUNCATE и DROP", max_cm=16)
    p0, p1 = pg[0], pg[-1]
    vac = [x["vacuum"]["min_s"] for x in pg]
    tr = [x["truncate"]["min_s"] for x in pg] + [x["drop"]["min_s"] for x in pg]
    D.para(f"Удаляются всегда одни и те же сутки ({mb(p0['day_bytes'])}), но DELETE с ростом таблицы с "
           f"{mb(p0['table_bytes'])} до {mb(p1['table_bytes'])} замедлился с {n(p0['delete']['min_s'])} до "
           f"{n(p1['delete']['min_s'])} с. Индекса по дню нет, и чтобы найти строки дня, DELETE читает всю "
           f"таблицу, на 16 сутках со скоростью {mbps(p1['table_bytes'], p1['delete']['min_s'])} МБ/с. Время "
           "растёт медленнее объёма, потому что в нём есть постоянная часть: пометить удалёнными одни и те же "
           f"{n(p0['day_rows'])} строк. Разброс между повторами у DELETE большой: таблица больше памяти контейнера "
           "Postgres, и каждый проход читает диск, поэтому в таблице и на графике лучшее время, а разброс показан "
           f"отдельно. VACUUM после DELETE занимал от {n(min(vac))} до {n(max(vac))} с и от размера таблицы почти "
           "не зависел: по карте видимости он обходит только страницы, изменённые с прошлой очистки, а их число "
           f"задаётся размером удалённых суток. TRUNCATE и DROP таблицы суток на всех размерах заняли около "
           f"{n(max(tr))} с: они меняют только метаданные одной таблицы и строки не читают. Это та "
           "же картина, с которой книга начинает главу, только в меньшем масштабе.")

    # ---------------------------------------------------------------- вывод
    D.h1("Вывод")
    D.para("Все семь паттернов главы 4 реализованы на проекте и проверены перезапусками и искусственными "
           "сбоями. Каждый результат сверен с источником, которого конвейер не касается: входными файлами, "
           "таблицей users в Postgres, числом сообщений в топике и файлами снимков. Расхождения получились "
           "только там, где их и ожидает книга: при перезапуске одного часа внутри суток в Fast Metadata "
           "Cleaner, при бэкфилле обычного Merger и при записи без транзакции или без ключа.")
    D.para("Паттерны отличаются тем, на чём держится идемпотентность. Data Overwrite и Fast Metadata Cleaner "
           "заменяют данные целиком на уровне партиции или таблицы, и их цена зависит от того, насколько "
           "мелко нарезан набор: из замеров видно, что перезапись партиции и TRUNCATE не зависят от объёма, а "
           "MERGE, DELETE и полная перезапись растут вместе с ним. Merger и Stateful Merger нужны, когда "
           "приходят только изменения, и для бэкфилла слиянию нужна таблица версий. Keyed Idempotency и "
           "Transactional Writer перекладывают работу на хранилище, а Proxy позволяет хранить все версии и "
           "переключаться между ними одной командой.")
    D.save()
    print("ok:", OUT.name, "| рисунков:", D.fig, "таблиц:", D.tab, "листингов:", D.lst)


if __name__ == "__main__":
    build()
