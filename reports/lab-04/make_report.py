"""Отчёт по лабораторной № 4 «Паттерны ценности данных» (гл. 5 книги Конечны).

Цифры - из labs/lab-04-value/runs/*.json и results.json (demo.sh) и bench.json (bench.py), листинги - из кода
репозитория, скриншоты - reports/lab-04/img/*.png (shots.py), графики - charts.py.
Запуск: python reports/lab-04/make_report.py
"""
from __future__ import annotations

import json
import re
import sys
import textwrap
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "reports/lib"))
sys.path.insert(0, str(HERE))
import charts as ch  # noqa: E402
from docx_report import Report  # noqa: E402

IMG = HERE / "img"
OUT = HERE / "Отчет_Лаб4_ТКР_Семенов.docx"
LAB = ROOT / "labs/lab-04-value"
RES = json.loads((LAB / "results.json").read_text(encoding="utf-8"))
B = ch.bench()
V = "pipelines/spark/value"
FIG_CM = 12.5  # ширина рисунков
TAB_STATIC = 3  # таблица с замерами соединения и подсчёта итогов


def run(name: str) -> dict:
    return ch.run(name)


def code(rel: str, start: str, end: str) -> str:
    text = (ROOT / rel).read_text(encoding="utf-8")
    text = re.sub(r'^""".*?"""\n', "", text, count=1, flags=re.S)
    lines = text.splitlines()
    i = next(k for k, s in enumerate(lines) if start in s)
    j = next(k for k, s in enumerate(lines[i:], i) if end in s)
    return textwrap.dedent("\n".join(lines[i:j + 1]))


def n(x) -> str:
    if isinstance(x, float):
        x = round(x, 1) if x >= 10 else round(x, 2)
    return f"{x:,}".replace(",", " ").replace(".", ",")


def mb(b: float) -> str:
    if b >= 1024 ** 3:
        return f"{b / 1024 ** 3:.2f} ГБ".replace(".", ",")
    if b >= 1024 ** 2:
        return f"{b / 1024 ** 2:.1f} МБ".replace(".", ",")
    return f"{b / 1024:.1f} КБ".replace(".", ",")


def gb(b: float) -> str:
    return f"{b / 1024 ** 3:.2f}".replace(".", ",")


def pct(x: float) -> str:
    return f"{x:.1f} %".replace(".", ",")


def build() -> None:  # noqa: PLR0915
    IMG.mkdir(exist_ok=True)
    D = Report(lab=4, topic="Паттерны ценности данных", out=OUT)
    first, scd2, current = run("enrich_1"), run("enrich_2_scd2"), run("enrich_2_current")
    d2, dec = run("dims_2"), run("decorator")
    dag17, dag18 = run("dag_2026-12-17"), run("dag_2026-12-18")
    cube = dag18["cube_daily"]
    raw = ch.raw_json_bytes()
    st = {m: ch._static(m) for m in ("broadcast", "shuffle", "cube")}
    wm = B["watermark"]
    dy = sorted(B["dynamic"], key=lambda r: r["messages"])
    lo = {m: ch._local(m) for m in ("local", "distributed")}
    days_bytes = first["input_bytes"] + dag18["enrich_visits"]["input_bytes"]

    D.para("Тема: «Паттерны ценности данных».")
    D.para("Цель работы: реализовать пять паттернов из главы 5 книги Б. Конечны «Инженерия данных. Паттерны "
           "проектирования» на проекте аналитики блогов и измерить, как объём данных влияет на время и память. "
           "Паттерны главы делают сырые события полезнее: дополняют их другими данными, снабжают технической "
           "информацией и сводят в итоги.")

    # ---------------------------------------------------------------- стенд
    D.h1("Стенд и данные")
    D.para("Стенд тот же, что в лабораторных № 1–3: Postgres 16, Redpanda в роли Kafka, SeaweedFS в роли S3, "
           "Spark 3.5.8 с Delta Lake 3.3.3 и Airflow 3.3.2. Spark работает на двух ядрах, контейнеру выделено не "
           "больше 3 ГБ памяти.")
    D.para(f"Для проверки паттернов сгенерированы визиты за двое суток, 17 и 18 декабря 2026 года: "
           f"{mb(days_bytes)} JSON, строк {n(cube['input_rows'])}. Для замеров взяты таблицы визитов "
           f"лабораторной № 3, до {mb(raw[384])} JSON и {n(st['broadcast'][-1]['rows'])} строк. Каждый замер "
           "запускался в отдельном контейнере, на графиках памяти показан её пик. Паттерны и главные "
           f"результаты собраны в таблице {D.next_tab()}.")
    b4, s4, c4 = st["broadcast"][-1], st["shuffle"][-1], st["cube"][-1]
    l4, g4 = lo["local"][-1], lo["distributed"][-1]
    ratio = l4["local"]["seconds"] / g4["distributed"]["seconds"]
    with_h = sorted((x for x in B["headers"] if x["headers"]), key=lambda x: x["messages"])
    without = sorted((x for x in B["headers"] if not x["headers"]), key=lambda x: x["messages"])
    big, big0 = with_h[-1], without[-1]
    hdr = 100 * big["header_bytes"] / (big["value_bytes"] + big["header_bytes"])
    D.table([["Паттерн", "Что делает в проекте", "Главный результат"],
             ["Static Joiner", "добавляет к визиту страну пользователя и тему статьи",
              f"рассылка справочника {n(b4['seconds'])} с, перемешивание {n(s4['seconds'])} с"],
             ["Dynamic Joiner", "находит для просмотра показ рекламы, который пришёл позже",
              "при ожидании 5 минут найдены все пары"],
             ["Metadata Decorator", "прикладывает к сообщению версию программы и источник",
              f"заголовки занимают {pct(hdr)} объёма"],
             ["Distributed Aggregator", "считает визиты по странам и темам",
              f"перемешано {mb(c4['shuffle_write_bytes'])} при {mb(raw[384])} данных"],
             ["Local Aggregator", "считает визиты пользователей без перемешивания",
              f"перемешано 0, но медленнее в {n(ratio)} раза"]],
            "Паттерны главы 5 и главные результаты", widths=[4, 6.2, 5.8], size=10)

    D.h1("Ход работы")
    # ---------------------------------------------------------------- Static Joiner
    D.h2("1. Static Joiner: статический объединитель (с. 144)")
    D.para("К каждому визиту добавляются страна пользователя и тема статьи из справочников. Справочник со временем "
           "меняется: пользователь переезжает или удаляет аккаунт. Если соединять визиты с текущим справочником, "
           "пересчёт старого дня даст другой результат. Поэтому справочник пользователей хранит историю (SCD2): "
           "у каждой версии есть начало и конец действия, и визит соединяется с версией, которая действовала в "
           f"его время (листинг {D.next_lst()}).")
    enrich = f"{V}/enrich_visits.py"
    D.listing(code(enrich, "user_cond = ((F.col", "u.valid_to") + "\n"
              + code(enrich, 'enriched = (visits.alias("v")', '.join(users.alias("u"), user_cond, "left")'), "Соединение визитов со справочниками (enrich_visits.py)")
    D.para(f"Для проверки день 17.12 обработан, затем в базе изменены пользователи (новых {n(d2['new_users'])}, "
           f"изменённых {n(d2['changed'])}, удалённых {n(d2['deleted'])}), и тот же день пересчитан (таблица "
           f"{D.next_tab()}, рисунок {D.next_fig()}).")
    assert dag17["enrich_visits"]["no_user"] == scd2["no_user"]  # об этом сказано в тексте
    base = first["no_user"]
    D.table([["Когда считали", "Визитов без страны", "Потеряли страну при пересчёте"],
             ["Первый раз", n(base), "–"],
             ["Повторно, справочник с историей", n(scd2["no_user"]), n(scd2["no_user"] - base)],
             ["Повторно, справочник без истории", n(current["no_user"]), n(current["no_user"] - base)]],
            "Пересчёт дня 17.12 после изменения справочника", widths=[6.4, 4, 5.6], size=10)
    D.figure(ch.chart_scd2(), "Визиты, потерявшие страну после пересчёта дня 17.12", max_cm=FIG_CM)
    D.para(f"С историей результат не изменился, запуск через Airflow дал то же число. Без истории ещё {n(current['no_user'] - first['no_user'])} визитов "
           "остались без страны, потому что удалённых пользователей в справочнике больше нет. Исходные "
           f"{n(first['no_user'])} визитов принадлежат пользователям, удалённым ещё до первого снимка справочника.")
    D.para("Соединить большую таблицу визитов со справочником можно двумя способами. При рассылке (broadcast) копию "
           "маленького справочника получает каждая задача, а визиты остаются на месте. При перемешивании (shuffle) "
           "Spark перекладывает сами визиты, чтобы одинаковые ключи оказались вместе. Оба способа измерены на "
           f"объёме от {mb(raw[24])} до {mb(raw[384])} (таблица {D.next_tab()}, рисунки "
           f"{D.next_fig()}–{D.next_fig(3)}). Там же показано время соединения broadcast вместе с подсчётом итогов через "
           "groupBy, о нём раздел 4.")
    D.table([["Строк", "JSON", "Broadcast, с", "Shuffle, с", "Broadcast + groupBy, с", "Перемешано при shuffle",
              "Пик памяти, ГБ: broadcast / shuffle / broadcast + groupBy"]]
            + [[n(b["rows"]), mb(raw[b["hours"]]), n(b["seconds"]), n(s["seconds"]), n(c["seconds"]),
                mb(s["shuffle_write_bytes"]),
                f"{gb(b['peak_mem_bytes'])} / {gb(s['peak_mem_bytes'])} / {gb(c['peak_mem_bytes'])}"]
               for b, s, c in zip(st["broadcast"], st["shuffle"], st["cube"], strict=True)],
            "Соединение и подсчёт итогов в зависимости от объёма", widths=[2.1, 1.8, 1.9, 1.7, 2.2, 2.4, 4.1], size=10)
    D.figure(ch.chart_static_time(), "Время соединения и подсчёта итогов от объёма визитов", max_cm=FIG_CM)
    D.figure(ch.chart_static_shuffle(), "Объём перемешивания от числа строк", max_cm=FIG_CM)
    D.figure(ch.chart_static_mem(), "Пик памяти контейнера Spark от числа строк", max_cm=FIG_CM)
    D.para(f"На {n(b4['rows'])} строк рассылка быстрее в {n(s4['seconds'] / b4['seconds'])} раза: "
           f"{n(b4['seconds'])} с против {n(s4['seconds'])} с. При перемешивании перекладывается "
           f"{mb(s4['shuffle_write_bytes'])}, при рассылке {mb(b4['shuffle_write_bytes'])}. Память почти не "
           f"зависит от объёма, от {gb(min(x['peak_mem_bytes'] for x in st['broadcast']))} до "
           f"{gb(max(x['peak_mem_bytes'] for x in st['shuffle']))} ГБ: Spark обрабатывает таблицу частями.")
    D.para(f"Соединение и подсчёт итогов запускает по дням DAG visits_value_daily (рисунок {D.next_fig()}).")
    D.figure(IMG / "airflow_value_daily.png", "DAG visits_value_daily в Airflow", max_cm=FIG_CM)

    # ---------------------------------------------------------------- Dynamic Joiner
    D.h2("2. Dynamic Joiner: динамический объединитель (с. 150)")
    D.para("Здесь соединяются два потока: просмотры статей и показы рекламы. Сообщение о показе приходит позже "
           "просмотра, с задержкой до 5 минут, поэтому просмотры ждут свою пару в памяти. Сколько ждать, задаёт "
           "водяной знак: всё, что старше, удаляется из памяти, а опоздавшие сильнее отбрасываются. Показ "
           "относится к просмотру, если его увидел тот же пользователь на той же статье в течение двух минут "
           f"(листинг {D.next_lst()}).")
    D.listing(code(f"{V}/ads_join.py", "joined = visits.join(ads", '"leftOuter")').rstrip(" \\"),
              "Условие соединения просмотров и показов (ads_join.py)")
    D.para(f"Один и тот же поток, {n(wm[0]['messages'])} сообщений ({mb(sum(wm[0]['topic_bytes'].values()))}), "
           f"обработан с водяными знаками от 30 секунд до 7 минут (таблица {D.next_tab()}, рисунок {D.next_fig()}).")
    D.table([["Водяной знак", "Найдено пар, %", "Отброшено опоздавших", "Строк в памяти", "Объём состояния"]]
            + [[r["watermark"].replace("seconds", "с").replace("minutes", "мин").replace("minute", "мин"),
                n(r["match_pct"]), n(r["dropped_by_watermark"]), n(r["state_rows_max"]),
                mb(r["state_memory_max_bytes"])] for r in wm],
            "Dynamic Joiner при разных водяных знаках", widths=[2.8, 2.8, 3.6, 3, 3.2], size=10)
    D.figure(ch.chart_watermark(), "Доля найденных пар и число строк в памяти от водяного знака", max_cm=FIG_CM)
    w5 = next(r for r in wm if r["match_pct"] >= 100)
    D.para(f"При 30 секундах находится {pct(wm[0]['match_pct'])} пар, при 5 минутах все. Дальше ждать незачем: пар "
           f"больше не становится, а строк в памяти всё больше, {n(w5['state_rows_max'])} при 5 минутах и "
           f"{n(wm[-1]['state_rows_max'])} при 7. Водяной знак должен быть не меньше наибольшего опоздания данных. "
           f"Кроме верных пар нашлось {n(w5['pairs_wrong'])} лишних: если пользователь открыл статью дважды за две "
           "минуты, показ подходит к обоим просмотрам.")
    D.para(f"Затем при водяном знаке 5 минут увеличивался сам поток (таблица {D.next_tab()}, рисунки "
           f"{D.next_fig()} и {D.next_fig(2)}).")
    D.table([["Сообщений", "Объём", "Время, с", "Сообщ./с", "Строк в памяти", "Объём состояния", "Пик памяти"]]
            + [[n(r["messages"]), mb(sum(r["topic_bytes"].values())), n(r["seconds"]),
                n(round(r["messages"] / r["seconds"])), n(r["state_rows_max"]), mb(r["state_memory_max_bytes"]),
                mb(r["peak_mem_bytes"])] for r in dy],
            "Dynamic Joiner в зависимости от объёма потока", widths=[2.3, 2.1, 1.8, 2, 2.6, 2.7, 2.3], size=10)
    D.figure(ch.chart_dynamic_volume(), "Время и скорость соединения потоков от объёма", max_cm=FIG_CM)
    D.figure(ch.chart_dynamic_mem(), "Память состояния и контейнера от объёма потока", max_cm=FIG_CM)
    d0, d4 = dy[0], dy[-1]
    D.para(f"Поток вырос в {n(round(d4['messages'] / d0['messages']))} раз, а время только с {n(d0['seconds'])} до "
           f"{n(d4['seconds'])} с: на малых объёмах почти всё время уходит на запуск и сохранение каждой порции. "
           f"Состояние растёт вместе с потоком, от {mb(d0['state_memory_max_bytes'])} до "
           f"{mb(d4['state_memory_max_bytes'])}, потому что за те же 5 минут приходит больше просмотров. На память "
           "контейнера это почти не влияет.")

    # ---------------------------------------------------------------- Metadata Decorator
    D.h2("3. Metadata Decorator: декоратор метаданных (с. 158)")
    D.para("Иногда нужно знать, какая версия программы создала запись и откуда она пришла. Если положить это в тело "
           "сообщения, изменится формат данных для всех потребителей. Поэтому техническая информация кладётся "
           "рядом, в заголовки сообщения Kafka: версия задания, номер порции и адрес исходного сообщения. Они "
           f"видны в консоли (рисунок {D.next_fig()}). Проверено на {n(dec['messages'])} сообщениях: заголовок "
           "есть у каждого.")
    D.figure(IMG / "console_headers.png", "Сообщение и его заголовки в консоли Redpanda", max_cm=FIG_CM)
    D.para(f"Цена заголовков измерена на 0,2 и 4 млн сообщений (таблица {D.next_tab()}, рисунок {D.next_fig()}).")
    D.table([["Сообщений", "Тело", "Заголовки", "Доля заголовков", "Без заголовков, с", "С заголовками, с"]]
            + [[n(a["messages"]), mb(a["value_bytes"]), mb(a["header_bytes"]),
                pct(100 * a["header_bytes"] / (a["value_bytes"] + a["header_bytes"])), n(b["seconds"]), n(a["seconds"])]
               for a, b in zip(with_h, without, strict=True)],
            "Запись потока с заголовками и без", widths=[2.4, 2.2, 2.2, 2.8, 3.1, 3.1], size=10)
    D.figure(ch.chart_headers(), "Объём топика и время записи с заголовками и без", max_cm=FIG_CM)
    D.para(f"Заголовки занимают около {n(round(big['header_bytes'] / big['messages']))} байт на сообщение, это "
           f"{pct(hdr)} объёма топика. Запись 4 млн сообщений стала дольше на "
           f"{pct(100 * (big['seconds'] / big0['seconds'] - 1))}.")

    # ---------------------------------------------------------------- Distributed Aggregator
    D.h2("4. Distributed Aggregator: распределённый агрегатор (с. 162)")
    D.para("Чтобы посчитать визиты по странам, строки одной страны нужно собрать вместе, то есть перемешать. Так "
           "работает обычный groupBy в Spark. Сначала каждая задача складывает свои строки, и перемешиваются уже "
           "готовые суммы, а не сами визиты.")
    D.para("Задание cube_daily.py считает итоги через groupBy: число визитов и уникальных пользователей по дате, стране, устройству "
           f"и теме. Из {n(cube['input_rows'])} визитов за двое суток получено строк: {n(cube['cube_rows'])}, сумма "
           f"визитов совпала с исходной. Время и память показаны в таблице {TAB_STATIC} и на рисунках 2–4: на "
           f"{n(c4['rows'])} визитов расчёт вместе с соединением занял {n(c4['seconds'])} с, а перемешано всего "
           f"{mb(c4['shuffle_write_bytes'])}.")

    # ---------------------------------------------------------------- Local Aggregator
    D.h2("5. Local Aggregator: локальный агрегатор (с. 166)")
    D.para("Если все строки одного ключа уже лежат в одном разделе, перемешивать их не нужно: каждый раздел "
           "считается на месте. Генератор пишет визиты в Kafka с ключом user_id, и все визиты пользователя "
           "попадают в один раздел. Spark читает раздел Kafka как свой, а задание local_agg.py обрабатывает "
           "каждый раздел отдельно через mapPartitions. Тот же подсчёт выполнен обычным groupBy "
           f"(таблица {D.next_tab()}, рисунки {D.next_fig()}–{D.next_fig(3)}).")
    D.table([["Сообщений", "Объём", "Local, с", "Distributed, с", "Перемешано Local", "Перемешано Distributed",
              "Пик памяти, ГБ: Local / Distributed"]]
            + [[n(a["messages"]), mb(a["bytes"]), n(a["local"]["seconds"]), n(b["distributed"]["seconds"]),
                n(a["local"]["shuffle_write_bytes"]), mb(b["distributed"]["shuffle_write_bytes"]),
                f"{gb(a['peak_mem_bytes'])} / {gb(b['peak_mem_bytes'])}"]
               for a, b in zip(lo["local"], lo["distributed"], strict=True)],
            "Подсчёт визитов пользователей двумя способами", widths=[2.2, 1.9, 1.7, 2.3, 2.5, 2.6, 3.2], size=10)
    D.figure(ch.chart_local_time(), "Время подсчёта от объёма сообщений", max_cm=FIG_CM)
    D.figure(ch.chart_local_shuffle(), "Объём перемешивания: Local и Distributed", max_cm=FIG_CM)
    D.figure(ch.chart_local_mem(), "Пик памяти контейнера Spark при подсчёте", max_cm=FIG_CM)
    D.para(f"Итоги обоих способов совпали. Local ничего не перемешал, у Distributed на 4 млн сообщений перемешано "
           f"{mb(g4['distributed']['shuffle_write_bytes'])}. При этом Local медленнее в {n(ratio)} раза "
           f"({n(l4['local']['seconds'])} с против {n(g4['distributed']['seconds'])} с): он написан на Python, и "
           "каждая строка передаётся из JVM в Python и обратно, а groupBy целиком работает в JVM. На одном "
           "ноутбуке перемешивание идёт через локальный диск и стоит недорого. Local выгоден в кластере, где "
           "перемешивание идёт по сети.")

    # ---------------------------------------------------------------- вывод
    D.h1("Вывод")
    D.para(f"Реализованы пять паттернов главы 5, все проверки пройдены ({RES['passed']} из {RES['total']}). "
           "Справочник с историей даёт одинаковый результат при любом пересчёте, а его рассылка вдвое быстрее "
           f"перемешивания на {mb(raw[384])} данных. Для соединения потоков достаточно ждать столько, на сколько "
           "опаздывают данные: 5 минут дают все пары, дальше растёт только память. Заголовки с метаданными "
           f"занимают {pct(hdr)} объёма топика. При подсчёте итогов groupBy перемешивает только готовые суммы, а Local "
           f"обходится без перемешивания, но на одном ноутбуке медленнее в {n(ratio)} раза. Память контейнера ни в "
           "одном опыте не вышла за лимит 3 ГБ.")
    D.save()
    print("ok:", OUT.name, "| рисунков:", D.fig, "таблиц:", D.tab, "листингов:", D.lst)


if __name__ == "__main__":
    build()
