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
    return f"{x / 1000:g}".replace(".", ",") + "k" if x >= 1000 else str(x)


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
    ax.set_xlim(0, 100)
    ax.invert_yaxis()
    # верхние строки: опыт 1 (батч фиксирован), нижние: опыт 2 (объём фиксирован)
    k1 = len(B["volume"])
    ax.axhline(k1 - 0.5, color="#222222", linewidth=1.2)
    for mid, text in (((k1 - 1) / 2, "опыт 1: объём"), (k1 + (len(rows) - k1 - 1) / 2, "опыт 2: батч")):
        ax.text(101, mid, text, rotation=-90, va="center", ha="left", fontsize=8, clip_on=False)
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
    a1.set_xlabel("запуск DAG (час данных); над столбцом число задач integrate_late_data")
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
    gd = g["defects"]
    D.para("Тема: «Паттерны обработки ошибок».")
    D.para("Цель работы: реализовать паттерны из главы 3 книги Б. Конечны «Инженерия данных. Паттерны "
           "проектирования» на потоке визитов платформы аналитики блогов и убедиться, что каждый из них "
           "действительно работает. В главе семь паттернов: Dead-Letter, Windowed Deduplicator, Late Data "
           "Detector, Static и Dynamic Late Data Integrator, Filter Interceptor и Checkpointer. Проверка у "
           "каждого одна и та же: сверка с журналом дефектов, который ведёт генератор данных.")

    D.h1("Стенд и данные")
    D.para("Работа продолжает проект из лабораторной № 1, стенд тот же: Redpanda в роли Kafka, SeaweedFS в "
           "роли S3, Spark 3.5.8 с Delta Lake 3.3.3 и Airflow 3.3.2. Данные даёт тот же генератор blogsim. Он "
           "моделирует посетителей блогов и специально портит доставку: дублирует сообщения, задерживает их, "
           "ломает JSON, подмешивает ботов. Каждую такую порчу он записывает в журнал. По журналу потом видно, "
           "правильно ли конвейер поступил с каждой записью.")
    D.para(f"Для основного прогона генератор писал в топик visits_lab02 пять часов модельного времени "
           f"(2026-11-27, с 00:00 до 05:00) с ускорением в 20 раз, то есть за 15 минут реального времени. Всего "
           f"пришло {n(g['records'])} сообщений. Что среди них по журналу: повторных доставок "
           f"{n(gd.get('duplicate', 0))}, опоздавших {n(gd.get('late', 0))} (задержка от 15 минут до 4 часов), "
           f"битых {n(gd.get('malformed', 0))}, от ботов {n(gd.get('bot', 0))}, со ссылкой на несуществующую "
           f"статью {n(gd.get('orphan_article', 0))}. Одна запись может нести несколько дефектов сразу, поэтому "
           "ниже ожидаемые числа по каждому исходу считаются с учётом приоритета.")
    D.para(f"Всю обработку делает одно стриминговое задание Spark, visits_errors_stream.py (листинг "
           f"{D.next_lst()}). Оно читает Kafka микробатчами, размечает поток водяным знаком (withWatermark) и "
           "отдаёт каждый батч в функцию process через foreachBatch. Внутри process каждая запись получает "
           "ровно один исход. Проверки идут по порядку: брак, фильтр, опоздание, дубль. Если ничего не "
           "сработало, запись считается чистой. Поэтому сумма исходов всегда равна числу доставок, и каждый "
           "исход можно сверить с журналом.")
    D.listing(code(JOB, "parsed = (spark.readStream", ".withWatermark("), "Чтение и разбор потока")

    # ---------------------------------------------------------------- Dead-Letter
    dl = OUTC["dead_letter"]
    D.h1("Ход работы")
    D.h2("1. Dead-Letter: недоставленное сообщение (с. 64)")
    D.para("Без этого паттерна одна битая запись роняет всё задание. Его приходится перезапускать руками и "
           "править смещения в checkpoint, чтобы перескочить плохую запись. Книга предлагает другое: найти "
           "места, где запись может сломаться, поставить там защиту и складывать сломанные записи в отдельное "
           "хранилище, а остальные обрабатывать дальше.")
    D.para("В задании запись ломается при разборе JSON. Функция from_json в Spark на битом JSON не падает, а "
           "просто возвращает NULL. Для таких функций книга советует проверку условием (с. 65), так и сделано: "
           "если текст сообщения есть, а разбор дал NULL, значит, JSON битый. Остальные причины определяются "
           f"по конкретным полям (листинг {D.next_lst()}). Сломанная запись уходит в Delta-таблицу dead_letter "
           "и в топик visits_lab02_dlq. Вместе с ней сохраняются исходный текст, причина и сведения о задании: "
           "имя, версия, номер батча. Здесь применён паттерн Metadata Decorator, книга советует его как раз для этого.")
    D.listing(code(JOB, "DLQ_REASON = (", '.when(F.col("article_id").isNull(), "invalid_article_id"))'),
              "Причины отправки в Dead-Letter")
    D.para("У паттерна есть опасная сторона, о ней в книге раздел «Ошибка или отказ?» (с. 68). Он может "
           "спрятать настоящую аварию: если источник начнёт присылать один мусор, задание будет спокойно "
           "складывать всё в DLQ и делать вид, что работает. Поэтому добавлен порог. Если брака в батче "
           "больше 20%, задание останавливается с ошибкой.")
    rows = [["Причина", "По журналу", "В dead_letter"]]
    rows += [[k, n(v), n(dl["actual"].get(k, 0))] for k, v in sorted(dl["expected"].items())]
    D.para(f"Все причины совпали с журналом до записи (таблица {D.next_tab()}). На рисунке {D.next_fig()} видно, "
           "как такие сообщения выглядят в топике.")
    D.table(rows, "Сверка Dead-Letter с журналом", widths=[6, 4, 4])
    D.figure(IMG / "console_dlq.png", "Сообщения в топике visits_lab02_dlq", max_cm=16)

    # ---------------------------------------------------------------- Filter Interceptor
    fl = OUTC["filtered"]
    D.h2("2. Filter Interceptor: перехватчик фильтров (с. 96)")
    D.para("Визиты ботов и визиты на несуществующие статьи технически в порядке, но для аналитики не нужны, "
           "их отфильтровывают. Проблема обычного фильтра в том, что Spark склеивает все условия в одно, и в "
           "плане выполнения видно только общее число отброшенных строк. Если однажды отсев вырастет с 15% до "
           "90%, как в примере из книги, по плану не понять, какое условие виновато.")
    D.para("Сделано как в SQL-варианте из книги (пример 3.24): каждое условие даёт свой флаг в одном выражении "
           f"CASE (листинг {D.next_lst()}). Записи с флагом отбрасываются, а число записей по каждому флагу "
           "считается на каждый батч и пишется в таблицу filter_stats. Привязка к батчу важна: книга отдельно "
           "замечает (с. 97), что в стриме статистика без временных рамок мало что говорит.")
    D.listing(code(JOB, "FILTER_FLAG = (", "unsupported_schema_version"), "Условия фильтра как флаги")
    D.para(f"Итог в таблице {D.next_tab()}: оба условия, которые генератор провоцирует, отбросили ровно столько, "
           "сколько записано в журнале.")
    D.table([["Условие", "По журналу", "Отброшено"]]
            + [[k, n(fl["expected"].get(k, 0)), n(fl["actual"].get(k, 0))]
               for k in ("bot_user_agent", "unknown_article", "unsupported_schema_version")],
            "Статистика фильтров", widths=[7, 4, 4])
    D.para("Условие unsupported_schema_version в этом прогоне ничего не отбросило: генератор шлёт только "
           "версию 1. Счётчик у него всё равно есть и показывает ноль, так что видно, что условие проверяется "
           "и сейчас ничего не режет. Как раз такой информации не хватало в задаче из книги.")

    # ---------------------------------------------------------------- Late Data Detector
    late = OUTC["late"]
    ld = C["late_delay_min"]
    D.h2("3. Late Data Detector: детектор запоздалых данных (с. 75)")
    D.para("Часть посетителей теряет связь, и их визиты приходят с большой задержкой. Такие события нужно "
           "отличать от своевременных, иначе они незаметно смешаются с остальными и испортят почасовую "
           "статистику.")
    D.para("Границу между «вовремя» и «поздно» в Spark задаёт водяной знак. Он равен максимальному времени "
           "события, которое задание уже видело, минус допустимая задержка. В задании она равна 5 минутам. Сложность "
           "в том, что Spark опоздавшие записи находит, но сам их выбрасывает, и способа их получить у него нет "
           "(книга пишет об этом на с. 78). А они нужны для интеграторов, так что пришлось идти в обход. "
           "Значение водяного знака, которое Spark применил к батчу, хранится в checkpoint, в файле offsets "
           f"этого батча (поле batchWatermarkMs). Функция process читает его оттуда (листинг {D.next_lst()}) и сама "
           "отправляет записи левее знака в таблицу visits_late. Подробнее это решение описано в ADR-0007.")
    D.listing(code(JOB, "def batch_watermark", "return int("), "Водяной знак батча из checkpoint")
    D.para(f"Опоздавших по журналу {n(late['expected'])}, в visits_late попало {n(late['actual'])}. Задержка у "
           f"пойманных записей: медиана {n(ld['p50'])} мин, 95-й перцентиль {n(ld['p95'])} мин, максимум "
           f"{n(ld['max'])} мин. Записи, которые генератор лишь слегка перемешал (в пределах 30 секунд), за "
           "опоздавшие не приняты. Само правило тоже проверено: в visits_clean нет ни одной записи левее "
           "водяного знака своего батча, в visits_late нет ни одной правее.")
    acc = C["watermark_rule"]["truth_late_accepted_as_ontime"]
    if acc:
        k_acc = sum(acc.values())
        D.para(("С журналом разошлась ровно одна запись" if k_acc == 1 else
                f"С журналом разошлись {plural(k_acc, 'запись', 'записи', 'записей')}")
               + ", и причина интересная. Генератор считает опозданием задержку от 15 минут по часам. А водяной знак "
               "двигается только тогда, когда задание обрабатывает данные. В разделе 5 задание специально роняли "
               "посреди работы, и пока оно лежало, водяной знак стоял на месте. Эта запись пришла в "
               f"первом новом батче после перезапуска (батч {', '.join(acc)}). По часам она опоздала больше чем на "
               "15 минут, но относительно застывшего знака оказалась своевременной. Встроенный dropDuplicates "
               "в Spark решил бы так же: опоздание здесь считается относительно хода обработки, а не реального "
               "времени.")

    # ---------------------------------------------------------------- Windowed Deduplicator
    du = OUTC["duplicates"]
    D.h2("4. Windowed Deduplicator: устранение дубликатов в окне (с. 71)")
    D.para("При повторных отправках источник присылает одно и то же событие несколько раз. Дубли надо "
           "убрать, но помнить все когда-либо виденные ключи нельзя: поток бесконечный, и память кончится. "
           "Поэтому ключи помнят только в пределах окна.")
    D.para(f"Дедупликация сделана в два шага (листинг {D.next_lst()}). Внутри батча копии одного event_id "
           "нумеруются в порядке смещения в Kafka (ROW_NUMBER, как в примере 3.6), остаётся первая. Чтобы "
           "ловить дубли из разных батчей, ключи сохраняются в Delta-таблицу dedup_state. По классификации "
           "книги (с. 72–73) получается удалённое хранилище состояний. После каждого батча из таблицы удаляются "
           "ключи, чьё время ушло за водяной знак. Копия такого события всё равно оказалась бы опоздавшей и до "
           "дедупликации не дошла бы, так что помнить её ключ незачем. Благодаря этому таблица не растёт.")
    D.para("Встроенный dropDuplicates не подошёл по той же причине, что и в разделе 3: вместе с дублями он "
           "молча выбрасывает опоздавших.")
    D.listing(code(JOB, "ranked = ontime.withColumn", "state.delete("), "Дедупликация в окне")
    clean = OUTC["clean"]
    extra = clean["actual"] - clean["expected"]
    D.para(f"Повторных доставок по журналу {n(du['expected'])}, отброшено {n(du['actual'])}: {n(du['in_batch'])} "
           f"внутри батчей и {n(du['across_batches'])} между батчами. "
           + ("Все event_id в visits_clean уникальны. " if C['integrity']['clean_unique_event_ids']
              else "ВНИМАНИЕ: в visits_clean есть повторяющиеся event_id. ")
           + f"Чистых записей {n(clean['actual'])} при ожидаемых {n(clean['expected'])}"
           + ("; лишняя запись та самая опоздавшая из раздела 3. " if acc and extra == sum(acc.values()) else ". ")
           + f"После остановки потока в dedup_state осталось "
           f"{plural(C['integrity']['dedup_state_keys_left'], 'ключ', 'ключа', 'ключей')}, только за последние "
           "минуты окна.")

    # ---------------------------------------------------------------- Checkpointer
    ck = R["checkpoint_at_kill"]
    D.h2("5. Checkpointer: механизм контрольных точек (с. 100)")
    D.para("Потоковое задание после падения должно продолжить с того места, где остановилось, и при этом "
           "ничего не потерять и ничего не записать дважды.")
    D.para("Прогресс чтения Spark хранит сам, в папке checkpointLocation (пример 3.25). Перед батчем он "
           "записывает, какие смещения будет читать, а после успешного батча отмечает, что батч завершён. Но "
           "книга честно предупреждает (с. 102), что это только «ощущение однократности». Если задание упало "
           "посреди записи, после перезапуска батч выполнится ещё раз. Чтобы повтор ничего не задвоил, запись в "
           f"Delta идёт с параметрами txnAppId и txnVersion (листинг {D.next_lst()}). Номер батча служит номером "
           "транзакции, и если такая транзакция уже была, Delta её просто пропускает. Ещё в dedup_state у "
           "каждого ключа хранится номер батча, где он появился, поэтому повторный батч не принимает свои же "
           "ключи за дубли.")
    D.listing(code(JOB, "def append(", "else w).save(T[name])"), "Идемпотентная запись в Delta")
    in_flight = ck["in_flight"]
    D.para(f"Проверка выглядела так: на 7-й минуте стрима контейнер задания убит командой docker kill. В checkpoint в этот "
           f"момент последним начатым был батч {ck['last_offsets_batch']}, последним завершённым батч "
           f"{ck['last_committed_batch']}"
           + (f", то есть батч {', '.join(map(str, in_flight))} был в работе. После перезапуска с тем же "
              "checkpoint Spark выполнил его заново и пошёл дальше. " if in_flight else ". ")
           + f"По всем {n(C['integrity']['batches'])} батчам итог совпал с журналом, если не считать одной "
           "записи из раздела 3. Ничего не потерялось и не задвоилось: event_id в visits_clean уникальны, "
           "смещения в dead_letter не повторяются, хотя батч переигрывался.")

    # ---------------------------------------------------------------- Integrators
    h = C["hourly"]
    hours = sorted(h["expected"])
    D.h2("6. Static Late Data Integrator: статический интегратор (с. 83)")
    D.para("Из чистых данных строится почасовая витрина: сколько визитов было в каждом часе. Час считается "
           "сразу после того, как он закончился, и опоздавшие визиты в этот подсчёт не попадают. Интеграторы "
           "нужны, чтобы потом вернуться к уже посчитанному часу и пересчитать его вместе с опоздавшими.")
    D.para("Статический вариант самый простой. DAG visits_stats_static запускается каждый час. Сначала он "
           "считает текущий час, потом пересчитывает два предыдущих. Задачи на прошлые часы создаются через "
           f"Dynamic Task Mapping (expand), как в примерах 3.12–3.14 (листинг {D.next_lst()}).")
    D.listing(code(DAGS, 'with DAG("visits_stats_static"', '.expand(args=runs)'), "DAG статического интегратора")
    D.para("Одна деталь касается проверки. DAG прогонялся задним числом, когда все данные уже лежали в "
           "таблицах. Чтобы запуск не видел того, что в реальности ещё не пришло, каждый запуск читает только "
           "записи, доставленные до его момента: конец часа плюс 11 минут. За это время водяной знак успевает "
           "пройти конец часа. Так прогон задним числом ведёт себя так же, как работа в реальном времени. "
           f"Запуски показаны на рисунке {D.next_fig()}.")
    D.figure(IMG / "airflow_static.png", "Запуски visits_stats_static: текущий час и два integrate_late_data",
             max_cm=16)

    D.h2("7. Dynamic Late Data Integrator: динамический интегратор (с. 88)")
    D.para("У фиксированного окна два минуса. Оно пересчитывает часы, даже если туда ничего не пришло, и не "
           "достаёт до опозданий старше окна, а у генератора они бывают до 4 часов.")
    D.para("Динамический вариант пересчитывает только те часы, куда действительно пришли опоздавшие. Для "
           "этого ведётся таблица состояний late_partitions_state, устроенная как таблица 3.4 в книге. Для "
           "каждого часа в ней хранятся время последнего обновления (когда пришла последняя опоздавшая запись), "
           "время последнего пересчёта и флаг «в обработке». Задача "
           "get_late_partitions_and_mark_them_as_being_processed выбирает часы, обновлённые после последнего "
           f"пересчёта, помечает их и передаёт список в expand (листинги {D.next_lst()} и {D.next_lst(2)}). Как в "
           "примере 3.20, у неё стоит depends_on_past. Пока прошлый запуск этой задачи не завершился успешно, "
           "новый не начнётся, и два запуска не возьмут один и тот же час.")
    D.listing(code("pipelines/spark/errors/late_partitions.py", "candidates = (updates", ".select(\"partition\""),
              "Выбор разделов для повторной обработки")
    D.listing(code(DAGS, 'with DAG("visits_stats_dynamic"', "integrate >> mark"), "DAG динамического интегратора")
    dyn_runs = R["dags"]["visits_stats_dynamic"]
    def hours_text(ps: list[str]) -> str:
        ps = [x + ":00" for x in ps]
        if not ps:
            return "ничего не пересчитывал"
        if len(ps) == 1:
            return f"пересчитал час {ps[0]}"
        return f"пересчитал часы {', '.join(ps[:-1])} и {ps[-1]}"

    D.para(f"Запуски показаны на рисунке {D.next_fig()}. Работа каждого запуска зависела от данных: " + "; ".join(
        f"запуск за {r['hour']}:00 {hours_text(r.get('partitions', []))}"
        for r in sorted(dyn_runs, key=lambda r: r["hour"])) + ".")
    D.figure(IMG / "airflow_dynamic.png", "Запуски visits_stats_dynamic", max_cm=16)

    table = [["Час", "Эталон", "Без интеграции", "Static", "Dynamic"]]
    table += [[x[11:13] + ":00", n(h["expected"][x]), n(h["online"].get(x, 0)), n(h["static"].get(x, 0)),
               n(h["dynamic"].get(x, 0))] for x in hours]
    static_short = [x[11:13] + ":00" for x in hours if h["static"].get(x, 0) != h["expected"][x]]
    D.para(f"Сравнение в таблице {D.next_tab()} и на рисунке {D.next_fig()}. Эталоном служит число настоящих "
           "визитов в каждом часе по журналу генератора. Без интеграции витрина недосчитывает все часы. Static "
           "возвращает опоздания, пришедшие в течение двух часов после закрытия часа, а более поздние теряет"
           + ((f", поэтому у него не сходится час {static_short[0]}. " if len(static_short) == 1 else
               f", поэтому у него не сходятся часы {', '.join(static_short[:-1])} и {static_short[-1]}. ")
              if static_short else ". ")
           + ("Dynamic совпал с эталоном во всех часах." if C["hourly_match"].get("dynamic")
              else "ВНИМАНИЕ: Dynamic разошёлся с эталоном."))
    D.table(table, "Почасовая витрина визитов", widths=[2.5, 3, 3.5, 3, 3])
    D.figure(chart_hours(), "Отклонение витрины от эталона по часам", max_cm=16)
    D.para("Получается, что Static проще, но жёстко ограничен окном и тратит запуски на часы без опозданий. "
           "Dynamic точнее, но сложнее: ему нужны таблица состояний и строгий порядок запусков. И в обоих "
           "случаях любой пересчёт часа заставляет потребителей витрины пересчитывать свои данные. Книга "
           "называет это эффектом снежного кома при обратном заполнении (с. 85).")

    D.h1("Влияние объёма данных и размера батча на скорость")
    st = B["setup"]
    vol, bs = B["volume"], B["batch_size"]
    D.para("Методика. Для каждого объёма генератор один раз заливает отдельный топик ровно на N сообщений со "
           "своим журналом (blogsim stream с параметром --limit). Задание запускается в режиме availableNow: "
           "вычитывает весь топик батчами не больше заданного размера и завершается. У каждого прогона свой "
           "checkpoint и свои таблицы, поэтому повторы читают одни и те же данные с нуля. Время меряется от "
           "старта стрима до его остановки, запуск JVM в него не входит. Внутри каждого батча время ещё "
           "разбито по фазам. Тут есть оговорка: Spark вычисляет лениво, поэтому время фазы на деле означает "
           "время того действия, которое её запускает. Условия: Spark "
           f"{st['spark'].replace(', driver', ', память драйвера')}, водяной знак "
           f"{st['watermark'].replace('minutes', 'минут')}. Сценарий лежит в labs/lab-02-errors/bench.py, сырые "
           "цифры в bench.json.")
    D.para(f"Опыт 1: объём (таблица {D.next_tab()}, рисунок {D.next_fig()}). Размер батча {n(st['batch'])} "
           f"сообщений, каждый объём прогонялся {st['repeats']} раза, в таблице медиана.")
    D.table([["N, сообщ.", "Батчей", "Время, с", "min–max, с", "Сообщ./с", "Батч, с", "Ключей в состоянии"]]
            + [[n(x["n"]), x["runs"][0]["batches"], n(round(x["median_s"], 1)),
                f"{n(round(x['min_s'], 1))}–{n(round(x['max_s'], 1))}", n(round(x["rows_per_s"])),
                n(round(x["avg_batch_s"], 1)), n(x["max_state_keys"])] for x in vol],
            "Время обработки в зависимости от объёма (медиана по повторам)",
            widths=[2.4, 1.6, 2.2, 2.6, 2, 1.8, 2.8], size=10)
    D.figure(chart_volume(), "Время и скорость обработки в зависимости от объёма", max_cm=16)
    first, last = vol[0], vol[-1]
    D.para(f"Объём вырос в {last['n'] // first['n']} раз, время в {n(round(last['median_s'] / first['median_s'], 1))} "
           f"раза, а скорость поднялась с {n(round(first['rows_per_s']))} до {n(round(last['rows_per_s']))} "
           "сообщений в секунду. Время растёт почти линейно по числу батчей. У маленького объёма сильнее "
           "сказываются постоянные затраты на старт стрима и создание таблиц, поэтому скорость у него ниже. "
           "Состояние дедупликации с объёмом почти не растёт: в нём живут только ключи правее водяного знака, "
           f"максимум {n(max(x['max_state_keys'] for x in vol))}.")
    D.para(f"Куда уходит время батча, показано на рисунке {D.next_fig()}. На нём собраны прогоны обоих опытов: "
           f"{len(vol)} верхние строки из опыта 1 (батч {n(st['batch'])}, разный объём), {len(bs)} нижних из "
           f"опыта 2 (объём {n(st['batch_n'])}, разный размер батча, о нём ниже). Больше всего занимают запись в "
           "Delta и обслуживание состояния (MERGE и очистка). Каждая такая операция делает коммит Delta-таблицы в "
           "объектное хранилище, а цена коммита почти не зависит от числа строк. Разбор, Dead-Letter и фильтры "
           "на таких объёмах почти ничего не стоят. Чем крупнее батч, тем больше доля разбора и дедупликации: "
           "их работа растёт с числом строк, а цена коммитов остаётся прежней.")
    D.figure(chart_phases(), "Распределение времени батча по фазам обработки", max_cm=16)
    # контрольная точка: один и тот же объём с одинаковым числом батчей в обоих опытах
    v_same = next((x for x in vol if x["n"] == st["batch_n"]), None)
    b_same = next((x for x in bs if v_same and x["runs"][0]["batches"] == v_same["runs"][0]["batches"]), None)
    cross = (f" В обоих опытах есть одинаковый случай, "
             f"{n(st['batch_n'])} сообщений в {v_same['runs'][0]['batches']} батча: в опыте 1 он занял "
             f"{n(round(v_same['median_s'], 1))} с, в опыте 2 {n(round(b_same['median_s'], 1))} с."
             if v_same and b_same else "")
    D.para(f"Опыт 2: размер батча (таблица {D.next_tab()}, рисунок {D.next_fig()}). Объём {n(st['batch_n'])} "
           "сообщений, меняется предел maxOffsetsPerTrigger." + cross)
    D.table([["Батч", "Батчей", "Время, с", "Сообщ./с", "Опоздавших: поймано / по журналу"]]
            + [[n(x["batch"]), x["runs"][0]["batches"], n(round(x["median_s"], 1)), n(round(x["rows_per_s"])),
                f"{n(x['late_caught'])} / {n(x['late_expected'])}"] for x in bs],
            "Скорость и точность в зависимости от размера батча", widths=[2.4, 2, 2.4, 2.4, 5], size=10)
    D.figure(chart_batch(), "Скорость против точности: размер батча", max_cm=16)
    small, big = bs[0], bs[-1]
    D.para(f"Крупный батч обрабатывается быстрее: {n(round(big['rows_per_s']))} против "
           f"{n(round(small['rows_per_s']))} сообщений в секунду, потому что постоянная цена коммитов делится на "
           "большее число строк. Но за скорость приходится платить. Водяной знак обновляется только между "
           "батчами, и внутри батча стоит на месте. Чем больше батч, тем дольше знак не двигается и тем больше "
           f"опоздавших проходит как своевременные. При батче {n(big['batch'])} поймано {n(big['late_caught'])} "
           f"опоздавших из {n(big['late_expected'])}, при батче {n(small['batch'])} поймано "
           f"{n(small['late_caught'])}. Эффект тот же, что после падения задания в разделе 3. Выходит, размер "
           "батча выбирают как компромисс между скоростью и тем, насколько точно определяются опоздания.")
    over = [x for x in bs if x["late_caught"] > x["late_expected"]]
    if over:
        D.para(f"На мелких батчах ({', '.join(n(x['batch']) for x in over)}) поймано даже больше опоздавших, "
               f"чем по журналу: {n(over[0]['late_caught'])} против {n(over[0]['late_expected'])}. Об этом книга "
               "предупреждает, когда разбирает стратегию MAX и перекос времени событий (с. 79). Водяной знак в "
               "Spark считается по максимуму времени событий сразу по всем партициям Kafka. Партиции читаются "
               "неравномерно, и если одна ушла вперёд, знак уходит вместе с ней. Тогда запись из отстающей "
               "партиции, пришедшая почти без задержки, оказывается левее знака. На крупных батчах этот эффект "
               "перекрывается обратным, отставанием знака на длину батча.")
    st_runs, dy_runs = R["dags"]["visits_stats_static"], R["dags"]["visits_stats_dynamic"]
    st_s, dy_s = sum(r["integrate_s"] for r in st_runs), sum(r["integrate_s"] for r in dy_runs)
    D.para(f"Опыт 3: сколько стоят интеграторы (рисунок {D.next_fig()}). Цифры взяты из запусков основного "
           "прогона. Static в каждом запуске выполняет одинаковое число задач по размеру окна. "
           "Dynamic запускает задачи только для часов, куда пришли новые опоздания, так что его "
           "стоимость зависит от данных. Всего задач интеграции у Static "
           f"{sum(r['integrated'] for r in st_runs)} ({n(round(st_s))} с), у Dynamic "
           f"{sum(r['integrated'] for r in dy_runs)} ({n(round(dy_s))} с). "
           + ("Dynamic сделал меньше работы и при этом единственный дал точную витрину. "
              if dy_s < st_s else
              "Dynamic сделал больше работы, потому что опоздания пришли почти во все предыдущие часы, зато "
              "только он дал точную витрину. ")
           + "Насколько велика разница, зависит от того, как часто приходят опоздания и насколько они старые.")
    D.figure(chart_integrators(), "Время задач интеграции по запускам: Static и Dynamic", max_cm=16)

    D.h1("Вывод")
    D.para("Все семь паттернов главы 3 реализованы на одном стриминговом задании и двух DAG и проверены по "
           "журналу генератора, в том числе после того, как задание убили посреди работы. Расхождение нашлось "
           "одно, на одну запись, и оно объясняется устройством водяного знака, а не ошибкой в коде.")
    D.para("Самым неудобным оказалось то, что Spark находит опоздавшие записи, но не отдаёт их. Чтобы их "
           "сохранить, водяной знак пришлось читать из checkpoint, а состояние дедупликации вести в отдельной "
           "Delta-таблице. Из замеров видно, что размер батча влияет не только на скорость, но и на то, сколько "
           "опоздавших будет замечено. А какие опоздания в итоге попадут в витрину, решает уже оркестрация: "
           "с фиксированным окном старые опоздания теряются, с таблицей состояний учитываются все.")
    D.save()
    print("ok:", OUT.name, "| рисунков:", D.fig, "таблиц:", D.tab, "листингов:", D.lst)


if __name__ == "__main__":
    build()
