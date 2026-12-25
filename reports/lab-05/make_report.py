"""Отчёт по лабораторной № 5 «Паттерны качества данных» (гл. 9 книги Конечны).

Цифры - из labs/lab-05-quality/runs/*.json и results.json (demo.sh) и bench.json (bench.py), листинги - из кода
репозитория, скриншоты - reports/lab-05/img/*.png (shots.py), графики - charts.py.
Запуск: python reports/lab-05/make_report.py
"""
from __future__ import annotations

import json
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
OUT = HERE / "Отчет_Лаб5_ТКР_Семенов.docx"
LAB = ROOT / "labs/lab-05-quality"
RES = json.loads((LAB / "results.json").read_text(encoding="utf-8"))
Q = "pipelines/spark/quality"
FIG_CM = 12.5  # ширина рисунков


def code(rel: str, start: str, end: str) -> str:
    """Код от строки со start до строки с end включительно."""
    lines = (ROOT / rel).read_text(encoding="utf-8").splitlines()
    i = next(k for k, s in enumerate(lines) if start in s)
    j = next(k for k, s in enumerate(lines[i:], i) if (s.strip() == end if end in "}])" else end in s))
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
    return f"{x:.2f} %".replace(".", ",") if x < 10 else f"{x:.1f} %".replace(".", ",")


def day(d: str) -> str:
    return f"{d[8:]}.12"


def build() -> None:  # noqa: PLR0915
    IMG.mkdir(exist_ok=True)
    st, awap = ch.run("state"), ch.run("awap")
    off = sorted(ch.run("offline"), key=lambda r: r["run_id"])
    vio, sr, pv = ch.run("constraints_violate"), ch.run("schema_registry"), ch.run("producer_validate")
    audits, truth = ch.audits(), RES["truth_days"]
    by_day = {r["date"]: r for r in awap}
    B, raw = ch.bench(), ch.raw_json_bytes()
    ai = sorted(B["audit_in"], key=lambda x: x["bytes"])
    ao = sorted(B["audit_out"], key=lambda x: x["rows"])
    t_in = [a["scan_s"] + a["list_s"] for a in ai]
    hours = sorted({x["hours"] for x in B["constraints"]})
    pp = {(x["messages"], x["validate"]): x for x in B["producer"]}
    ms = sorted({m for m, _ in pp})
    obs = {(x["hours"], x["sample"]): x for x in B["observer"]}
    hs = sorted({h for h, _ in obs})

    def pick(h: int, checked: bool, bad: bool) -> dict:
        return next(x for x in B["constraints"]
                    if x["hours"] == h and x["constrained"] == checked and x["bad_last"] == bad)

    over = [100 * (pick(h, True, False)["seconds"] / pick(h, False, False)["seconds"] - 1) for h in hours]
    over_t = f"{n(round(min(over)))}–{n(round(max(over)))} %"
    slow = [100 * (pp[(m, True)]["send_s"] / pp[(m, False)]["send_s"] - 1) for m in ms]
    slow_t = f"{n(round(min(slow)))}–{n(round(max(slow)))} %"
    two = [x["peak_mem_bytes"] for x in B["audit_in"] + B["audit_out"]]
    inp = {d: audits[(d, "input")] for d in ch.DAYS}
    o1, o2 = (r["results"]["observe_offline"] for r in off)

    online = sorted((o for o in st["observations"] if o["observer"] == "online"), key=lambda o: o["date"])
    no_article = {o["date"]: pct(o["profile"]["null_pct"]["category"]) for o in online if o["profile"]["rows"]}

    D = Report(lab=5, topic="Паттерны качества данных", out=OUT)
    D.para("Тема: «Паттерны качества данных».")
    D.para("Цель работы: реализовать пять паттернов из главы 9 книги Б. Конечны «Инженерия данных. Паттерны "
           "проектирования» на проекте аналитики блогов, проверить, что плохие данные не доходят до потребителей, и "
           "измерить, сколько стоят проверки на разном объёме данных.")

    # ---------------------------------------------------------------- стенд
    D.h1("Стенд и данные")
    D.para("Стенд тот же, что в лабораторных № 1–4: Postgres 16, Redpanda в роли Kafka и реестра схем, SeaweedFS в "
           "роли S3, Spark 3.5.8 с Delta Lake 3.3.3 и Airflow 3.3.2. Spark работает на двух ядрах, контейнеру "
           "выделено не больше 3 ГБ памяти. Проверяется витрина визитов, которую строит лабораторная № 4.")
    D.para(f"Генератор выдал визиты за пять суток, с 20 по 24 декабря 2026 года: "
           f"{mb(sum(a['bytes'] for a in inp.values()))} JSON, строк {n(sum(a['lines'] for a in inp.values()))}. Три дня "
           "из пяти испорчены намеренно, и каждый дефект записан в журнал генератора. Для замеров взяты данные "
           f"лабораторной № 3, до {mb(raw[384])} JSON и {n(ai[-1]['lines'])} строк. Паттерны и главные результаты "
           f"собраны в таблице {D.next_tab()}.")
    D.table([["Паттерн", "Что делает в проекте", "Главный результат"],
             ["Audit-Write-Audit-Publish", "проверяет данные до обработки и перед публикацией",
              f"все три плохих дня остановлены, аудит входа {mb(raw[384])} идёт {n(t_in[-1])} с"],
             ["Constraints Enforcer", "проверяет правила при записи в таблицу",
              f"плохие строки не записаны, запись дольше на {over_t}"],
             ["Schema Compatibility Enforcer", "не пускает изменение формата, которое сломает читателей",
              "новое необязательное поле принято, переименование поля отклонено"],
             ["Online Observer", "во время загрузки записывает, сколько в дне строк, пользователей и пустых значений",
              f"видно, что не так с плохими днями: 22.12 строк втрое меньше, 23.12 без статьи {no_article[ch.DAYS[3]]} "
              f"визитов вместо {no_article[ch.DAYS[0]]}"],
             ["Offline Observer", "делает то же позже, по истории изменений таблицы",
              f"первый запуск просмотрел все {o1['commits']} изменения витрины, второй начал с места остановки, "
              "повторов нет"]],
            "Паттерны главы 9 и главные результаты", widths=[4.4, 5.8, 5.8], size=10)

    D.h1("Ход работы")
    # ---------------------------------------------------------------- AWAP
    D.h2("1. Audit-Write-Audit-Publish: аудит, запись, аудит, публикация (с. 308)")
    D.para("Загрузка может пройти без ошибок и всё равно записать плохие данные, например если источник прислал "
           "треть строк. Паттерн проверяет данные дважды. Первый аудит смотрит на входные файлы: все ли 24 часа "
           "пришли и нет ли битых строк. Затем результат записывается в промежуточную таблицу staging. Второй аудит "
           "смотрит на неё: не отличается ли число строк от обычного и у всех ли визитов есть статья. Только после "
           "этого день публикуется в витрине.")
    D.para(f"Все шаги выполняет DAG visits_quality_daily (рисунок {D.next_fig()}). Он запущен на пять дней, "
           f"результаты в таблице {D.next_tab()} и на рисунках {D.next_fig(2)} и {D.next_fig(3)}. Обычное число "
           "строк считается как медиана опубликованных дней.")
    D.figure(IMG / "airflow_quality_daily.png", "Запуски DAG visits_quality_daily на пять дней", max_cm=FIG_CM)
    defects = ["нет", "битые строки", "пришло 30 % данных", "визиты без статьи", "нет"]
    rows = [["День", "Что испорчено", "Битых строк", "Строк", "К обычному", "Без статьи", "Исход"]]
    for d, bad in zip(ch.DAYS, defects, strict=True):
        o = audits.get((d, "output")) or {}
        ok = by_day[d]["state"] == "success"
        rows.append([day(d), bad, pct(inp[d]["invalid_pct"]), n(inp[d]["lines"]), n(o["ratio"]) if o else "–",
                     pct(o["no_article_pct"]) if o else "–",
                     "опубликован" if ok else f"остановлен {'вторым' if o else 'первым'} аудитом"])
    D.table(rows, "Проверка пяти дней (допустимо: битых до 1 %, от 0,5 до 1,5 обычного числа строк, без статьи до 1 %)",
            widths=[1.3, 3.2, 1.8, 2, 2.1, 1.9, 3.9], size=10)
    D.figure(ch.chart_awap_days(), "Строк на входе, в staging и в витрине по дням", max_cm=FIG_CM)
    D.figure(ch.chart_audit_metrics(), "Значения трёх проверок по дням, пунктир – порог", max_cm=FIG_CM)
    a21, a23 = inp[ch.DAYS[1]], audits[(ch.DAYS[3], "output")]
    D.para("Опубликованы только два хороших дня. Аудит нашёл ровно столько дефектов, сколько записано в журнале "
           f"генератора: битых строк {n(a21['invalid_lines'])} из {n(truth[ch.DAYS[1]]['malformed'])}, визитов без "
           f"статьи {n(a23['no_article'])} из {n(truth[ch.DAYS[3]]['orphans'])}. Два аудита нужны потому, что ловят "
           "разное: битые строки видны сразу, а нехватка строк и визиты без статьи только в готовом результате.")
    D.para(f"Время аудитов измерено на объёме от {mb(ai[0]['bytes'])} до {mb(ai[-1]['bytes'])} (таблица "
           f"{D.next_tab()}, рисунок {D.next_fig()}).")
    D.table([["Строк", "JSON", "Аудит входа, с", "Аудит результата, с", "Пик памяти, ГБ: вход / результат"]]
            + [[n(a["lines"]), mb(a["bytes"]), n(t), n(o["scan_s"]),
                f"{gb(a['peak_mem_bytes'])} / {gb(o['peak_mem_bytes'])}"]
               for a, o, t in zip(ai, ao, t_in, strict=True)],
            "Аудиты в зависимости от объёма", widths=[2.6, 2.4, 3, 3.6, 4.4], size=10)
    D.figure(ch.chart_audit_bench(), "Время аудитов от объёма визитов", max_cm=FIG_CM)
    D.para(f"Объём вырос в {n(round(ai[-1]['bytes'] / ai[0]['bytes']))} раз, а время аудита входа только в "
           f"{n(round(t_in[-1] / t_in[0], 1))} раза: часть времени уходит на запуск и от объёма не зависит. Аудит "
           "результата на больших объёмах быстрее, потому что читает сжатую таблицу, а не исходный JSON.")
    D.para(f"Память двух проверок показана на рисунке {D.next_fig()}. Данных стало в "
           f"{n(round(ai[-1]['bytes'] / ai[0]['bytes']))} раз больше, а памяти по-прежнему нужно от {gb(min(two))} до "
           f"{gb(max(two))} ГБ: Spark читает данные частями, а не целиком.")
    D.figure(ch.chart_memory(), "Память двух проверок на разном объёме данных", max_cm=FIG_CM)

    # ---------------------------------------------------------------- Constraints Enforcer
    rej = pv["validation"]
    D.h2("2. Constraints Enforcer: гарант ограничений (с. 316)")
    D.para("Аудит выполняет одна программа, а писать в ту же таблицу может и другая. Поэтому правила добавлены в "
           f"саму таблицу витрины, их семь (листинг {D.next_lst()}). Таблица проверяет их при любой записи.")
    D.listing(code(f"{Q}/constraints.py", "CHECKS = {", "}"), "Ограничения витрины (constraints.py)")
    D.para(f"Для проверки в витрину записывались пакеты из 10 000 правильных строк и одной плохой, всего пакетов "
           f"{len(vio['attempts'])}, каждый со своим нарушением. Все пакеты отклонены целиком, в таблицу не попало ни "
           "одной строки. Правильные строки из такого пакета тоже не записываются, зато ошибка видна сразу.")
    D.para(f"Цена ограничений измерена на записи до {mb(raw[hours[-1]])} (таблица {D.next_tab()}, рисунок "
           f"{D.next_fig()}). Каждый вариант записан пять раз, в таблице лучшее время, на графике точками показаны "
           "все.")
    D.table([["Строк", "JSON", "Без ограничений, с", "С ограничениями, с", "Дольше на", "Отказ при плохой строке, с"]]
            + [[n(pick(h, False, False)["rows"]), mb(raw[h]), n(pick(h, False, False)["seconds"]),
                n(pick(h, True, False)["seconds"]), pct(o), n(pick(h, True, True)["seconds"])]
               for h, o in zip(hours, over, strict=True)],
            "Запись с ограничениями и без", widths=[2.4, 2.2, 3.2, 3.2, 2, 3], size=10)
    D.figure(ch.chart_constraints(), "Время записи в Delta с ограничениями и без", max_cm=FIG_CM)
    D.para(f"Запись с ограничениями дольше на {over_t}. Пакет с плохой строкой отклоняется меньше чем за секунду при "
           "любом объёме.")
    D.para("Те же правила можно проверить ещё раньше, до отправки в Kafka. Генератор с флагом --validate отклонил "
           f"{n(rej['rejected'])} сообщений из {n(pv['records'])}, ровно столько битых в его журнале. Время "
           f"отправки показано в таблице {D.next_tab()} и на рисунке {D.next_fig()}.")
    D.table([["Сообщений", "Без проверки, с", "С проверкой, с", "Отклонено", "Битых в журнале",
              "Пик памяти, МБ: без / с"]]
            + [[n(m), n(pp[(m, False)]["send_s"]), n(pp[(m, True)]["send_s"]), n(pp[(m, True)]["rejected"]),
                n(pp[(m, True)]["malformed"]), f"{round(pp[(m, False)]['peak_mem_bytes'] / 1024 ** 2)} / "
                f"{round(pp[(m, True)]['peak_mem_bytes'] / 1024 ** 2)}"] for m in ms],
            "Отправка сообщений с проверкой и без", widths=[2.4, 2.8, 2.8, 2.3, 2.7, 3], size=10)
    D.figure(ch.chart_producer(), "Время отправки и память отправителя с проверкой и без", max_cm=FIG_CM)
    D.para(f"Проверка удлиняет отправку на {slow_t}: каждое сообщение приходится разбирать ещё раз.")

    # ---------------------------------------------------------------- Schema Compatibility Enforcer
    yes = {True: "да", False: "нет"}
    names = {"v2_add_optional": "добавить необязательное поле", "add_required": "добавить обязательное поле",
             "drop_field": "удалить поле", "v3_rename_type": "переименовать поле и сменить тип"}
    D.h2("3. Schema Compatibility Enforcer: гарант совместимости схем (с. 320)")
    D.para("Схема описывает, какие поля есть в сообщении и какого они типа. Если изменить её неосторожно, программы, "
           "которые читают данные, сломаются. Поэтому новую версию сначала проверяет реестр схем. Он смотрит на две "
           "вещи: прочитает ли новая программа старые сообщения (BACKWARD) и прочитает ли старая программа новые "
           "сообщения (FORWARD). Если верно и то и другое, совместимость полная (FULL). Ответы реестра на четыре "
           f"изменения приведены в таблице {D.next_tab()}.")
    D.table([["Изменение", "Новая программа читает старое (BACKWARD)", "Старая программа читает новое (FORWARD)",
              "Оба (FULL)"]]
            + [[names[k], yes[v["BACKWARD"]], yes[v["FORWARD"]], yes[v["FULL"]]] for k, v in sr["matrix"].items()],
            "Какие изменения схемы допускает реестр", widths=[6.2, 3.9, 3.9, 2], size=10)
    D.para("Необязательное поле можно добавить всегда, и такую версию реестр принял. Версию с переименованием он "
           "отклонил: старая программа ищет поле под старым именем, новая под новым, и друг друга они не поймут "
           f"(рисунок {D.next_fig()}).")
    D.figure(IMG / "console_schema_registry.png", "Схема визита в Schema Registry", max_cm=8)
    D.para("Таблица Delta тоже проверяет схему при записи: лишнюю колонку, переименование и смену типа она "
           "отклонила. Пропущенную колонку Delta принимает и заполняет пустыми значениями, поэтому такой случай "
           "должны ловить аудит или ограничения.")

    # ---------------------------------------------------------------- Observers
    D.h2("4. Online Observer: онлайн-наблюдатель (с. 334)")
    D.para("Аудит решает, публиковать ли данные, а наблюдатель только описывает их: сколько строк, пользователей, "
           "пустых значений. Онлайн-наблюдатель работает внутри загрузки, сразу после записи в staging. Он "
           f"запускается и тогда, когда аудит не пройден (таблица {D.next_tab()}).")
    D.table([["День", "Опубликован", "Строк", "Пользователей, около", "Доля кликов", "Без статьи"]]
            + [[day(o["date"]), yes[by_day[o["date"]]["state"] == "success"]]
               + ([n(o["profile"]["rows"]), n(o["profile"]["distinct"]["user_id"]),
                   pct(o["profile"]["event_type_pct"]["click"]), pct(o["profile"]["null_pct"]["category"])]
                  if o["profile"]["rows"] else ["0", "–", "–", "–"]) for o in online],
            "Что записал онлайн-наблюдатель", widths=[1.6, 2.6, 2.4, 3.8, 2.6, 2.6], size=10)
    D.para("По таблице видно, что не так с плохими днями: 22.12 строк втрое меньше, 23.12 визитов без статьи почти в "
           "десять раз больше. День 21.12 пустой, потому что остановлен до записи.")
    big, big10 = obs[(hs[-1], 1.0)], obs[(hs[-1], 0.1)]
    gain = [100 * (1 - obs[(h, 0.1)]["seconds"] / obs[(h, 1.0)]["seconds"]) for h in hs]
    D.para(f"Описание {n(big['profile']['rows'])} строк занимает {n(big['seconds'])} с, по выборке 10 % строк "
           f"{n(big10['seconds'])} с (рисунок {D.next_fig()}). Выборка экономит всего {n(round(min(gain)))}–"
           f"{n(round(max(gain)))} % времени, потому что Spark всё равно читает таблицу целиком.")
    D.figure(ch.chart_observer(), "Время описания данных от объёма", max_cm=FIG_CM)

    D.h2("5. Offline Observer: оффлайн-наблюдатель (с. 329)")
    D.para("Оффлайн-наблюдатель работает отдельно от загрузки, по своему расписанию. Загрузку он не замедляет и видит "
           "все записи в таблицу, даже сделанные другими программами, но о проблеме узнаёт позже. Он читает историю "
           "таблицы и запоминает, на какой версии остановился.")
    D.para(f"DAG visits_observer_offline запущен дважды. Первый запуск просмотрел всю историю витрины, все "
           f"{o1['commits']} изменения таблицы. Второй начал с того места, где остановился первый, новых изменений не "
           "нашёл и ничего не просмотрел повторно.")

    # ---------------------------------------------------------------- вывод
    D.h1("Вывод")
    D.para(f"Реализованы пять паттернов главы 9, все проверки пройдены ({RES['passed']} из {RES['total']}). Ни один из "
           "трёх испорченных дней не попал в витрину. Паттерны дополняют друг друга: реестр схем следит за форматом, "
           "ограничения и проверка у отправителя не пропускают плохие строки, аудит оценивает день целиком, а "
           "наблюдатели показывают, как данные меняются.")
    D.para(f"Качество стоит недорого. Аудит входа {mb(raw[384])} JSON занимает {n(t_in[-1])} с, памяти нужно до "
           f"{gb(max(two))} ГБ. Ограничения удлиняют запись на {over_t}, проверка у отправителя удлиняет отправку на "
           f"{slow_t}.")
    D.save()
    print("ok:", OUT.name, "| рисунков:", D.fig, "таблиц:", D.tab, "листингов:", D.lst)


if __name__ == "__main__":
    build()
