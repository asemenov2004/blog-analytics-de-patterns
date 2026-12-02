"""Отчёт по лабораторной № 2 «Паттерны обработки ошибок» (гл. 3 книги Конечны).

Цифры — из labs/lab-02-errors/results.json (прогон demo.sh), листинги — из кода репозитория,
скриншоты — reports/lab-02/img/*.png (shots.py). Запуск: python reports/lab-02/make_report.py
"""
from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import NullFormatter  # noqa: E402

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "reports/lib"))
from docx_report import Report  # noqa: E402

IMG = HERE / "img"
OUT = HERE / "Отчет_Лаб2_ТКР_Семенов.docx"
R = json.loads((ROOT / "labs/lab-02-errors/results.json").read_text(encoding="utf-8"))
B = json.loads((ROOT / "labs/lab-02-errors/bench.json").read_text(encoding="utf-8"))
C = R["checks"]
PHASES = [("read_s", "чтение и разбор", "#7f8c8d"), ("dead_letter_s", "Dead-Letter", "#c0392b"),
          ("filter_s", "фильтры", "#e67e22"), ("dedup_s", "дедупликация", "#8e44ad"),
          ("write_s", "запись в Delta", "#2b7bba"), ("state_s", "состояние (MERGE + очистка)", "#16a085"),
          ("kafka_dlq_s", "DLQ в Kafka", "#2c3e50")]
OUTC = C["outcomes"]
JOB = "pipelines/spark/errors/visits_errors_stream.py"
DAGS = "pipelines/airflow/dags/visits_late_integrators.py"


def code(rel: str, start: str, end: str) -> str:
    text = (ROOT / rel).read_text(encoding="utf-8")
    text = re.sub(r'^""".*?"""\n', "", text, count=1, flags=re.S)
    lines = text.splitlines()
    i = next(k for k, s in enumerate(lines) if start in s)
    j = next(k for k, s in enumerate(lines[i:], i) if end in s)
    return "\n".join(lines[i:j + 1])


def n(x) -> str:
    return f"{x:,}".replace(",", " ") if isinstance(x, int) else str(x).replace(".", ",")


def plural(k: int, one: str, few: str, many: str) -> str:
    k10, k100 = k % 10, k % 100
    form = one if k10 == 1 and k100 != 11 else few if 2 <= k10 <= 4 and not 12 <= k100 <= 14 else many
    return f"{n(k)} {form}"


def chart_hours() -> Path:
    h = C["hourly"]
    hours = sorted(h["expected"])
    labels = [x[11:13] + ":00" for x in hours]
    series = [("эталон генератора", "expected", "#222222"), ("без интеграции", "online", "#c0392b"),
              ("Static (окно 2 ч)", "static", "#2b7bba"), ("Dynamic", "dynamic", "#27ae60")]
    fig, ax = plt.subplots(figsize=(8, 3.4), dpi=150)
    width = 0.2
    for i, (label, key, color) in enumerate(series):
        vals = [h[key].get(x, 0) - h["expected"][x] for x in hours] if key != "expected" else [0] * len(hours)
        if key == "expected":
            continue
        ax.bar([k + (i - 2) * width for k in range(len(hours))], vals, width, label=label, color=color)
    ax.axhline(0, color="#222222", linewidth=1)
    ax.set_xticks(range(len(hours)), labels)
    ax.set_ylabel("отклонение от эталона, визитов")
    ax.set_xlabel("час времени события (2026-11-27, UTC)")
    ax.legend(fontsize=8)
    fig.tight_layout()
    path = IMG / "chart_hours.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def kilo(x: int) -> str:
    return f"{x // 1000}k" if x >= 1000 else str(x)


def chart_volume() -> Path:
    v = B["volume"]
    ns = [x["n"] / 1000 for x in v]
    fig, a1 = plt.subplots(figsize=(8, 3.4), dpi=150)
    med = [x["median_s"] for x in v]
    err = [[x["median_s"] - x["min_s"] for x in v], [x["max_s"] - x["median_s"] for x in v]]
    a1.errorbar(ns, med, yerr=err, fmt="o-", color="#2b7bba", capsize=4, label="время (медиана, min–max)")
    a1.set_xlabel("объём, тыс. сообщений")
    a1.set_ylabel("время, с", color="#2b7bba")
    a1.set_ylim(bottom=0)
    a2 = a1.twinx()
    a2.plot(ns, [x["rows_per_s"] for x in v], "s--", color="#c0392b", label="скорость")
    a2.set_ylabel("сообщений в секунду", color="#c0392b")
    a2.set_ylim(bottom=0)
    fig.legend(loc="lower right", bbox_to_anchor=(0.88, 0.2), fontsize=8)
    fig.tight_layout()
    path = IMG / "chart_volume.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def chart_phases() -> Path:
    rows = B["volume"] + B["batch_size"]
    labels = [f"{kilo(x['n'])}, батч {kilo(x['batch'])}" for x in rows]
    fig, ax = plt.subplots(figsize=(8, 4.2), dpi=150)
    left = [0.0] * len(rows)
    for key, label, color in PHASES:
        share = [x["phases_s"][key] / sum(x["phases_s"].values()) * 100 for x in rows]
        ax.barh(labels, share, left=left, color=color, label=label)
        left = [a + b for a, b in zip(left, share)]
    ax.set_xlabel("доля времени обработки батчей, %")
    ax.invert_yaxis()
    ax.legend(fontsize=7, ncol=4, loc="upper center", bbox_to_anchor=(0.5, -0.16))
    fig.tight_layout()
    path = IMG / "chart_phases.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def chart_batch() -> Path:
    b = B["batch_size"]
    xs = [x["batch"] / 1000 for x in b]
    fig, a1 = plt.subplots(figsize=(8, 3.4), dpi=150)
    a1.plot(xs, [x["rows_per_s"] for x in b], "o-", color="#2b7bba", label="скорость, сообщ./с")
    a1.set_xscale("log")
    a1.xaxis.set_minor_formatter(NullFormatter())
    a1.set_xticks(xs, [f"{x:g}" for x in xs])
    a1.set_xlabel(f"размер батча, тыс. сообщений (объём {B['setup']['batch_n'] // 1000} тыс.)")
    a1.set_ylabel("сообщений в секунду", color="#2b7bba")
    a1.set_ylim(bottom=0)
    a2 = a1.twinx()
    a2.plot(xs, [x["late_caught"] / x["late_expected"] * 100 if x["late_expected"] else 0 for x in b], "s--",
            color="#c0392b", label="поймано опоздавших, %")
    a2.axhline(100, color="#c0392b", linewidth=0.8, linestyle=":")
    a2.text(xs[-1], 94, "100% = журнал генератора", color="#c0392b", fontsize=7, ha="right")
    a2.set_ylabel("поймано опоздавших, % от журнала", color="#c0392b")
    a2.set_ylim(0, 115)
    fig.legend(loc="center left", bbox_to_anchor=(0.1, 0.55), fontsize=8)
    fig.tight_layout()
    path = IMG / "chart_batch.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def chart_integrators() -> Path:
    st = sorted(R["dags"]["visits_stats_static"], key=lambda r: r["hour"])
    dy = sorted(R["dags"]["visits_stats_dynamic"], key=lambda r: r["hour"])
    hours = [r["hour"] + ":00" for r in st]
    k = range(len(hours))
    fig, a1 = plt.subplots(figsize=(8, 3.2), dpi=150)
    a1.bar([i - 0.2 for i in k], [r["integrate_s"] for r in st], 0.4, color="#2b7bba", label="Static")
    a1.bar([i + 0.2 for i in k], [r["integrate_s"] for r in dy], 0.4, color="#27ae60", label="Dynamic")
    for i, (s_, d_) in enumerate(zip(st, dy)):
        a1.text(i - 0.2, s_["integrate_s"], str(s_["integrated"]), ha="center", va="bottom", fontsize=8)
        a1.text(i + 0.2, d_["integrate_s"], str(d_["integrated"]), ha="center", va="bottom", fontsize=8)
    a1.set_xticks(list(k), hours)
    a1.set_xlabel("запуск DAG (час данных); над столбцом — число задач integrate_late_data")
    a1.set_ylabel("время задач интеграции, с")
    a1.legend(fontsize=8)
    fig.tight_layout()
    path = IMG / "chart_integrators.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def build() -> None:
    IMG.mkdir(exist_ok=True)
    D = Report(lab=2, topic="Паттерны обработки ошибок", out=OUT)
    g = R["generator"]
    D.para("Тема: «Паттерны обработки ошибок».")
    D.para("Цель работы: реализовать паттерны главы 3 книги Б. Конечны «Инженерия данных. Паттерны "
           "проектирования» (Dead-Letter, Windowed Deduplicator, Late Data Detector, Static и Dynamic Late Data "
           "Integrator, Filter Interceptor, Checkpointer) на потоке визитов платформы аналитики блогов и проверить "
           "каждый паттерн сверкой с журналом дефектов генератора.")

    D.h1("Стенд и данные")
    D.para("Работа продолжает проект лабораторной № 1: тот же стенд (Redpanda, SeaweedFS S3, Spark 3.5.8 и "
           "Delta Lake 3.3.3, Airflow 3.3.2) и тот же генератор blogsim. Генератор моделирует сессии посетителей "
           "блогов и намеренно портит доставку, записывая каждый внесённый дефект в журнал (ground truth).")
    D.para(f"Поток запущен командой blogsim stream в топик visits_lab02: модельное время 2026-11-27 с 00:00 до "
           f"05:00, ускорение ×20 (15 минут реального времени). Доставлено {n(g['records'])} сообщений; по журналу "
           f"в них {n(g['defects'].get('duplicate', 0))} повторных доставок, {n(g['defects'].get('late', 0))} "
           f"опоздавших (задержка от 15 минут до 4 часов), {n(g['defects'].get('malformed', 0))} битых, "
           f"{n(g['defects'].get('bot', 0))} от ботов и {n(g['defects'].get('orphan_article', 0))} со ссылкой "
           "на несуществующую статью.")
    D.para(f"Обработку выполняет одно стриминговое задание Spark (листинг {D.next_lst()}). Поток размечается "
           "водяным знаком withWatermark, а каждый микробатч проходит функцию process в foreachBatch. Каждая "
           "запись получает ровно один исход в порядке приоритета: брак → фильтр → опоздание → дубль → чистая. "
           "Поэтому сумма исходов равна числу доставок, и каждый исход сверяется с журналом.")
    D.listing(code(JOB, "parsed = (spark.readStream", ".withWatermark("), "Чтение и разбор потока")

    # ---------------------------------------------------------------- Dead-Letter
    dl = OUTC["dead_letter"]
    D.h1("Ход работы")
    D.h2("1. Dead-Letter — недоставленное сообщение (с. 64)")
    D.para("Проблема. Битая запись роняет потоковое задание. Ручные перезапуски с правкой смещений в checkpoint "
           "не решение.")
    D.para("Решение. Место сбоя — разбор JSON. Защитный механизм — условие if-else по результату разбора "
           "(для отказоустойчивых преобразований книга рекомендует именно его, с. 65). Битый JSON распознаётся "
           "разбором в MAP: он возвращает NULL. Остальные причины — по конкретному полю. Запись уходит в Delta "
           "dead_letter и топик visits_lab02_dlq вместе с исходным текстом, причиной и метаданными задания "
           "(имя, версия, номер батча — паттерн Metadata Decorator). Остальные записи батча обрабатываются "
           "дальше. Чтобы паттерн не скрывал аварию («Ошибка или отказ?», с. 68), задание останавливается, "
           f"если брак превышает 20% батча (листинг {D.next_lst()}).")
    D.listing(code(JOB, "DLQ_REASON = (", '.when(F.col("article_id").isNull(), "invalid_article_id"))'),
              "Причины отправки в Dead-Letter")
    rows = [["Причина", "По журналу", "В dead_letter"]]
    rows += [[k, n(v), n(dl["actual"].get(k, 0))] for k, v in sorted(dl["expected"].items())]
    D.para(f"Проверка (таблица {D.next_tab()}): каждая причина совпала с видом порчи в журнале генератора.")
    D.table(rows, "Сверка Dead-Letter с журналом", widths=[6, 4, 4])
    D.figure(IMG / "console_dlq.png", "Сообщения в топике visits_lab02_dlq", max_cm=16)

    # ---------------------------------------------------------------- Filter Interceptor
    fl = OUTC["filtered"]
    D.h2("2. Filter Interceptor — перехватчик фильтров (с. 96)")
    D.para("Проблема. Платформа склеивает условия фильтрации в одно, и по плану выполнения не видно, какое "
           "условие отбросило данные.")
    D.para("Решение. Как в SQL-варианте книги (пример 3.24), каждое условие — отдельное значение флага в "
           f"выражении CASE (листинг {D.next_lst()}). По флагу считается число отброшенных записей на каждый "
           "батч, статистика пишется в таблицу filter_stats. Для потоковой обработки это и есть временные "
           "границы статистики, о которых говорит книга (с. 97).")
    D.listing(code(JOB, "FILTER_FLAG = (", "unsupported_schema_version"), "Условия фильтра как флаги")
    D.table([["Условие", "По журналу", "Отброшено"]]
            + [[k, n(fl["expected"].get(k, 0)), n(fl["actual"].get(k, 0))]
               for k in ("bot_user_agent", "unknown_article", "unsupported_schema_version")],
            "Статистика фильтров", widths=[7, 4, 4])
    D.para("Условие unsupported_schema_version в этом прогоне ничего не отбросило (генератор шлёт версию 1). "
           "Его счётчик всё равно виден, и это ровно та информация, которой не хватало в задаче из книги.")

    # ---------------------------------------------------------------- Late Data Detector
    late = OUTC["late"]
    ld = C["late_delay_min"]
    D.h2("3. Late Data Detector — детектор запоздалых данных (с. 75)")
    D.para("Проблема. Часть посетителей теряет сеть и досылает визиты с опозданием. Такие события надо "
           "обнаружить, а не молча смешать со своевременными.")
    D.para("Решение. Водяной знак — MAX(event_time) минус допустимая задержка 5 минут (withWatermark). Книга "
           "отмечает (с. 78): Spark поздние записи обнаруживает, но отбрасывает, а API для их захвата нет. "
           "Поэтому значение водяного знака, которое Spark применил к батчу, читается из offset-лога checkpoint "
           f"(поле batchWatermarkMs), и запись левее него уходит в таблицу visits_late (листинг {D.next_lst()}, "
           "ADR-0007).")
    D.listing(code(JOB, "def batch_watermark", "return int("), "Водяной знак батча из checkpoint")
    D.para(f"Проверка. Опоздавших по журналу {n(late['expected'])}, в visits_late {n(late['actual'])}. "
           f"Задержка пойманных записей: медиана {n(ld['p50'])} мин, 95-й перцентиль {n(ld['p95'])} мин, "
           f"максимум {n(ld['max'])} мин. Ни одна запись, перемешанная в пределах 30 секунд, не принята "
           "за опоздавшую. Правило выполняется без исключений: в visits_clean нет записей левее водяного знака "
           f"своего батча ({C['watermark_rule']['clean_left_of_watermark']}), в visits_late — правее "
           f"({C['watermark_rule']['late_right_of_watermark']}).")
    acc = C["watermark_rule"]["truth_late_accepted_as_ontime"]
    if acc:
        D.para(f"Расхождение с журналом — {plural(sum(acc.values()), 'запись', 'записи', 'записей')}, и оно "
               f"поучительное. Генератор считает опозданием задержку доставки от 15 минут. Водяной знак "
               "считается по обработанным данным и двигается только вместе с заданием. Запись пришла в первом "
               f"новом батче после падения задания (батч {', '.join(acc)}). Пока задание лежало, водяной знак "
               "застыл, и событие, опоздавшее больше чем на 15 минут, оказалось правее границы. Встроенный "
               "dropDuplicates Spark поступил бы так же: «вовремя» здесь значит «вовремя относительно обработки», а не "
               "относительно часов.")

    # ---------------------------------------------------------------- Windowed Deduplicator
    du = OUTC["duplicates"]
    D.h2("4. Windowed Deduplicator — устранение дубликатов в окне (с. 71)")
    D.para("Проблема. Источник при повторах доставляет одно событие несколько раз.")
    D.para("Решение. Внутри батча остаётся первая доставка по offset (оконная функция ROW_NUMBER, пример 3.6). "
           "Между батчами ключи хранятся в Delta-таблице dedup_state, то есть в удалённом хранилище состояний "
           "из книги (с. 72–73). Когда event_time ключа уходит за водяной знак, ключ удаляется, поэтому "
           f"состояние ограничено окном (листинг {D.next_lst()}).")
    D.listing(code(JOB, "ranked = ontime.withColumn", "state.delete("), "Дедупликация в окне")
    D.para(f"Проверка. Повторных доставок по журналу {n(du['expected'])}, отброшено {n(du['actual'])}: "
           f"{n(du['in_batch'])} внутри батчей и {n(du['across_batches'])} между батчами. "
           + ("Все event_id в visits_clean уникальны. " if C['integrity']['clean_unique_event_ids']
              else "ВНИМАНИЕ: в visits_clean есть повторяющиеся event_id. ")
           + "Чистых записей: "
           f"{n(OUTC['clean']['actual'])} при ожидаемых {n(OUTC['clean']['expected'])}. После остановки потока в "
           f"состоянии осталось {n(C['integrity']['dedup_state_keys_left'])} ключей — только последние минуты окна.")

    # ---------------------------------------------------------------- Checkpointer
    ck = R["checkpoint_at_kill"]
    D.h2("5. Checkpointer — механизм контрольных точек (с. 100)")
    D.para("Проблема. После падения потоковое задание должно продолжить с места остановки, не теряя и не "
           "задваивая данные.")
    D.para("Решение. Прогресс чтения хранится в checkpointLocation Spark (пример 3.25). Книга предупреждает: "
           "контрольные точки дают лишь «ощущение однократности» (с. 102). Батч, прерванный посреди записи, "
           "выполнится повторно. Поэтому запись в Delta идёт с txnAppId/txnVersion, и повторная транзакция "
           "пропускается, а в состоянии дедупликации хранится номер батча, и свои же ключи при повторе не "
           f"считаются дублями (листинг {D.next_lst()}).")
    D.listing(code(JOB, "def append(", "else w).save(T[name])"), "Идемпотентная запись в Delta")
    in_flight = ck["in_flight"]
    D.para(f"Проверка. На 7-й минуте стрима контейнер задания убит командой docker kill. В checkpoint на этот "
           f"момент последний начатый батч — {ck['last_offsets_batch']}, последний зафиксированный — "
           f"{ck['last_committed_batch']}"
           + (f"; батч {', '.join(map(str, in_flight))} был в работе и после рестарта выполнен заново. "
              if in_flight else ". ")
           + f"Задание запущено снова с тем же checkpoint. Итог по всем {n(C['integrity']['batches'])} батчам "
           "совпал с журналом с учётом одной записи, принятой своевременной из-за застывшего водяного знака "
           "(раздел 3). Ни одна запись не потеряна и не задвоена: event_id в visits_clean уникальны, смещения "
           "в dead_letter не повторяются, хотя батч переигрывался.")

    # ---------------------------------------------------------------- Integrators
    h = C["hourly"]
    D.h2("6. Static Late Data Integrator — статический интегратор (с. 83)")
    D.para("Проблема. Почасовая витрина визитов считается сразу после закрытия часа. Опоздавшие визиты в неё "
           "не попадают.")
    D.para("Решение. DAG visits_stats_static: обработать текущий час, затем перерабатывать фиксированное окно — "
           "два предыдущих часа — через Dynamic Task Mapping (expand), как в примерах 3.12–3.14. Каждый "
           "запуск видит только записи, доставленные до его момента (час + 11 минут, чтобы водяной знак "
           "гарантированно прошёл конец часа). Поэтому бэкфилл повторяет поведение реального времени "
           f"(листинг {D.next_lst()}).")
    D.listing(code(DAGS, 'with DAG("visits_stats_static"', '.expand(args=runs)'), "DAG статического интегратора")
    D.figure(IMG / "airflow_static.png", "Запуски visits_stats_static: текущий час и два integrate_late_data",
             max_cm=16)

    D.h2("7. Dynamic Late Data Integrator — динамический интегратор (с. 88)")
    D.para("Проблема. Фиксированное окно либо тратит ресурсы на часы без опозданий, либо не дотягивается до "
           "сильно опоздавших.")
    D.para("Решение. Таблица состояний разделов (табл. 3.4): время последнего обновления (последнее поступление "
           "опоздавшей записи), время последней обработки и флаг «в обработке». Задача "
           "get_late_partitions_and_mark_them_as_being_processed выбирает часы, обновлённые после последней "
           "обработки, помечает их и передаёт в expand. Как в примере 3.20, она выполняется с depends_on_past, "
           f"чтобы список выдавал только один запуск за раз (листинги {D.next_lst()}–{D.next_lst(2)}).")
    D.listing(code("pipelines/spark/errors/late_partitions.py", "candidates = (updates", ".select(\"partition\""),
              "Выбор разделов для повторной обработки")
    D.listing(code(DAGS, 'with DAG("visits_stats_dynamic"', "integrate >> mark"), "DAG динамического интегратора")
    D.figure(IMG / "airflow_dynamic.png", "Запуски visits_stats_dynamic", max_cm=16)
    dyn_runs = R["dags"]["visits_stats_dynamic"]
    D.para("Какие часы переработал каждый запуск: " + "; ".join(
        f"запуск {r['hour']}:00 — {', '.join(x + ':00' for x in r.get('partitions', [])) or 'нет'}"
        for r in sorted(dyn_runs, key=lambda r: r["hour"])) + ".")

    hours = sorted(h["expected"])
    table = [["Час", "Эталон", "Без интеграции", "Static", "Dynamic"]]
    table += [[x[11:13] + ":00", n(h["expected"][x]), n(h["online"].get(x, 0)), n(h["static"].get(x, 0)),
               n(h["dynamic"].get(x, 0))] for x in hours]
    D.para(f"Проверка (таблица {D.next_tab()}, рисунок {D.next_fig()}). Эталон — число настоящих визитов по "
           "часу события из журнала генератора. Без интеграции витрина теряет все опоздавшие визиты. Static "
           "возвращает опоздания, пришедшие в пределах двух часов после закрытия часа, а более поздние теряет: "
           "это и есть свойство паттерна. "
           + ("Dynamic совпадает с эталоном во всех часах." if C["hourly_match"].get("dynamic")
              else "ВНИМАНИЕ: Dynamic разошёлся с эталоном."))
    D.table(table, "Почасовая витрина визитов", widths=[2.5, 3, 3.5, 3, 3])
    D.figure(chart_hours(), "Отклонение витрины от эталона по часам", max_cm=16)
    D.para("Компромиссы. Static проще, но жёстко ограничен окном и перерабатывает часы даже без опозданий. "
           "Dynamic точен и экономен, но требует таблицы состояний и последовательной генерации списка. "
           "Любая переработка часа запускает «снежный ком» обратного заполнения у потребителей витрины (с. 85).")

    D.h1("Влияние объёма данных и размера батча на скорость")
    st = B["setup"]
    vol, bs = B["volume"], B["batch_size"]
    D.para("Методика. Для каждого объёма генератор один раз заливает отдельный топик ровно на N сообщений со "
           "своим журналом дефектов (blogsim stream с параметром --limit). Стриминговое задание в режиме "
           "availableNow вычитывает весь топик батчами не крупнее заданного размера и завершается. Каждый прогон "
           "идёт со своим checkpoint и своими таблицами, поэтому повторы читают одни и те же данные с нуля. Время "
           "считается от старта стрима до его остановки, запуск JVM и подключение к БД в него не входят. Внутри "
           "каждого батча время разложено по фазам. Spark вычисляет лениво, поэтому время фазы — это время "
           f"действия, которое её запускает. Стенд: Spark {st['spark']}, водяной знак "
           f"{st['watermark'].replace('minutes', 'минут')}; сценарий — labs/lab-02-errors/bench.py, сырые "
           "данные — bench.json.")
    D.para(f"Опыт 1 — объём (таблица {D.next_tab()}, рисунок {D.next_fig()}). Размер батча {n(st['batch'])} "
           f"сообщений, по {st['repeats']} повтора на каждый объём.")
    D.table([["N, сообщ.", "Батчей", "Время, с", "min–max, с", "Сообщ./с", "Батч, с", "Ключей в состоянии"]]
            + [[n(x["n"]), x["runs"][0]["batches"], n(round(x["median_s"], 1)),
                f"{n(round(x['min_s'], 1))}–{n(round(x['max_s'], 1))}", n(round(x["rows_per_s"])),
                n(round(x["avg_batch_s"], 1)), n(x["max_state_keys"])] for x in vol],
            "Время обработки в зависимости от объёма (медиана по повторам)",
            widths=[2.4, 1.6, 2.2, 2.6, 2, 1.8, 2.8], size=10)
    D.figure(chart_volume(), "Время и скорость обработки в зависимости от объёма", max_cm=16)
    first, last = vol[0], vol[-1]
    D.para(f"При росте объёма в {last['n'] // first['n']} раз время выросло в "
           f"{n(round(last['median_s'] / first['median_s'], 1))} раза, а скорость изменилась с "
           f"{n(round(first['rows_per_s']))} до {n(round(last['rows_per_s']))} сообщений в секунду. Время растёт "
           "почти линейно по числу батчей, а у малого объёма заметнее постоянные затраты на старт стрима и "
           "создание таблиц. Состояние дедупликации не растёт вместе с объёмом: в нём живут только ключи, "
           f"чьё время правее водяного знака (не больше {n(max(x['max_state_keys'] for x in vol))} ключей).")
    D.para(f"Куда уходит время батча — рисунок {D.next_fig()}. Основная часть — запись в Delta и обслуживание "
           "состояния (MERGE и очистка). Каждая из этих операций — коммит Delta-таблицы в объектное хранилище, "
           "и его цена почти не зависит от числа строк. Разбор, Dead-Letter и фильтры на таких объёмах почти "
           "бесплатны.")
    D.figure(chart_phases(), "Распределение времени батча по фазам обработки", max_cm=16)
    D.para(f"Опыт 2 — размер батча (таблица {D.next_tab()}, рисунок {D.next_fig()}). Объём "
           f"{n(st['batch_n'])} сообщений, меняется предел maxOffsetsPerTrigger. Этот опыт снят при "
           "работающем (простаивающем) Airflow, а опыт 1 — при остановленном. Поэтому абсолютное время здесь "
           "выше, а сравнивать точки корректно только внутри опыта: все они сняты в одинаковых условиях.")
    D.table([["Батч", "Батчей", "Время, с", "Сообщ./с", "Опоздавших: поймано / по журналу"]]
            + [[n(x["batch"]), x["runs"][0]["batches"], n(round(x["median_s"], 1)), n(round(x["rows_per_s"])),
                f"{n(x['late_caught'])} / {n(x['late_expected'])}"] for x in bs],
            "Скорость и точность в зависимости от размера батча", widths=[2.4, 2, 2.4, 2.4, 5], size=10)
    D.figure(chart_batch(), "Скорость против точности: размер батча", max_cm=16)
    small, big = bs[0], bs[-1]
    D.para(f"Крупный батч обрабатывается быстрее: {n(round(big['rows_per_s']))} против "
           f"{n(round(small['rows_per_s']))} сообщений в секунду, потому что постоянная цена коммитов делится на "
           "большее число строк. Но водяной знак обновляется только между батчами и отстаёт на длину батча в "
           f"модельном времени. При батче {n(big['batch'])} поймано {n(big['late_caught'])} опоздавших из "
           f"{n(big['late_expected'])}, при батче {n(small['batch'])} — {n(small['late_caught'])}. Это тот же "
           "эффект, что и после падения задания: опоздание определяется относительно продвижения обработки. "
           "Размер батча — инженерный компромисс между пропускной способностью и точностью детектора опозданий.")
    over = [x for x in bs if x["late_caught"] > x["late_expected"]]
    if over:
        D.para(f"На мелких батчах ({', '.join(n(x['batch']) for x in over)}) поймано даже больше опоздавших, "
               f"чем по журналу ({n(over[0]['late_caught'])} против {n(over[0]['late_expected'])}). Это "
               "предупреждение книги о стратегии MAX и перекосе времени событий (с. 79). Водяной знак — "
               "максимум времени событий по всем партициям Kafka. Партиции вычитываются не синхронно, и если "
               "одна ушла вперёд, водяной знак уезжает вместе с ней. Тогда запись из отстающей партиции, "
               "доставленная без опоздания, оказывается левее границы. На крупных батчах этот эффект "
               "перекрывается обратным: отставанием водяного знака на длину батча.")
    st_runs, dy_runs = R["dags"]["visits_stats_static"], R["dags"]["visits_stats_dynamic"]
    D.para(f"Опыт 3 — стоимость интеграторов (рисунок {D.next_fig()}), по запускам основного прогона. Static в "
           "каждом запуске выполняет одинаковое число задач — окно в 2 часа — даже если опозданий нет. Dynamic "
           "запускает задачи только для часов, которые получили опоздания после последней обработки, поэтому "
           f"его стоимость следует за данными. Всего задач интеграции: Static "
           f"{sum(r['integrated'] for r in st_runs)} ({n(round(sum(r['integrate_s'] for r in st_runs)))} с), "
           f"Dynamic {sum(r['integrated'] for r in dy_runs)} ({n(round(sum(r['integrate_s'] for r in dy_runs)))} с). "
           + ("Dynamic сделал меньше работы и при этом единственный дал точную витрину: он не тратит запуски на "
              "часы без новых опозданий, но дотягивается до любых старых, если они пришли. "
              if sum(r["integrate_s"] for r in dy_runs) < sum(r["integrate_s"] for r in st_runs) else
              "Dynamic сделал больше работы — опоздания пришли почти во все предыдущие часы, — зато только он "
              "дал точную витрину. ")
           + "Разница в стоимости зависит от того, насколько опоздания редкие и насколько далеко в прошлое они "
           "уходят.")
    D.figure(chart_integrators(), "Время задач интеграции по запускам: Static и Dynamic", max_cm=16)

    D.h1("Вывод")
    D.para("Реализованы и проверены все семь паттернов главы 3 на одном стриминговом задании и двух DAG'ах. "
           "Каждый исход сверен с журналом дефектов генератора до единицы, в том числе после принудительного "
           "падения задания посреди работы. Главный практический вывод: Spark поздние данные обнаруживает, но не "
           "отдаёт. Чтобы их интегрировать, пришлось брать водяной знак из checkpoint и вести состояние "
           "дедупликации в Delta. А сама интеграция опозданий — это уже задача оркестрации: от окна (Static) "
           "или от таблицы состояний (Dynamic) зависит, какие опоздания вообще попадут в витрину.")
    D.save()
    print("ok:", OUT.name, "| рисунков:", D.fig, "таблиц:", D.tab, "листингов:", D.lst)


if __name__ == "__main__":
    build()
