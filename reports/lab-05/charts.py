"""Графики отчёта по лабе 5: из runs/state.json (demo.sh) и bench.json (bench.py) → reports/lab-05/img/*.png."""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
IMG = HERE / "img"
LAB = ROOT / "labs/lab-05-quality"
GB, MB = 1024 ** 3, 1024 ** 2
C = {"blue": "#2b7bba", "red": "#c0392b", "green": "#16a085", "violet": "#8e44ad", "orange": "#e67e22",
     "grey": "#7f8c8d"}
DAYS = ["2026-12-20", "2026-12-21", "2026-12-22", "2026-12-23", "2026-12-24"]


def run(name: str):
    return json.loads((LAB / "runs" / f"{name}.json").read_text(encoding="utf-8"))


def bench() -> dict:
    return json.loads((LAB / "bench.json").read_text(encoding="utf-8"))


def raw_json_bytes() -> dict[int, int]:
    b3 = json.loads((ROOT / "labs/lab-03-idempotency/bench.json").read_text(encoding="utf-8"))
    return {x["hours"]: x["raw_bytes"] for x in b3["delta"]}


def save(fig, name: str) -> Path:
    IMG.mkdir(exist_ok=True)
    fig.tight_layout()
    path = IMG / f"{name}.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def fig(h: float = 3.5):
    return plt.subplots(figsize=(8, h), dpi=150)


def audits() -> dict:
    return {(a["date"], a["stage"]): a["details"] for a in run("state")["audits"]}


# ------------------------------------------------------------------ demo
def chart_awap_days() -> Path:
    st, a = run("state"), audits()
    landing = [a[(d, "input")]["lines"] / 1000 for d in DAYS]
    staging = [st["staging_partitions"].get(d, 0) / 1000 for d in DAYS]
    gold = [st["gold_partitions"].get(d, 0) / 1000 for d in DAYS]
    f, ax = fig(3.6)
    w = 0.27
    xs = range(len(DAYS))
    ax.bar([i - w for i in xs], landing, w, color=C["grey"], label="строк во входных файлах")
    ax.bar(list(xs), staging, w, color=C["orange"], label="записано в staging")
    ax.bar([i + w for i in xs], gold, w, color=C["blue"], label="опубликовано в витрине")
    reasons = {"2026-12-21": "аудит входа:\nбитые строки", "2026-12-22": "аудит результата:\nобъём",
               "2026-12-23": "аудит результата:\nвисячие ссылки"}
    for i, d in enumerate(DAYS):
        if d in reasons:
            ax.annotate(reasons[d], (i, max(landing) * 1.02), ha="center", fontsize=7, color=C["red"])
    ax.set_xticks(list(xs), [f"{d[8:]}.12" for d in DAYS])
    ax.set_xlabel("день")
    ax.set_ylabel("строк, тыс.")
    ax.set_ylim(0, max(landing) * 1.3)
    ax.legend(fontsize=7, loc="upper right", ncol=3)
    return save(f, "chart_awap_days")


def chart_audit_metrics() -> Path:
    a = audits()
    f, axes = plt.subplots(1, 3, figsize=(8, 3.0), dpi=150)
    names = [f"{d[8:]}.12" for d in DAYS]
    specs = [
        ([a[(d, "input")]["invalid_pct"] for d in DAYS], 1.0, "битых строк, %", "аудит входа"),
        ([(a.get((d, "output")) or {}).get("ratio") or 0 for d in DAYS], 0.5, "объём к медиане",
         "аудит результата: объём"),
        ([(a.get((d, "output")) or {}).get("no_article_pct") or 0 for d in DAYS], 1.0, "визитов без статьи, %",
         "аудит результата: ссылки"),
    ]
    for ax, (vals, thr, ylabel, title) in zip(axes, specs, strict=True):
        bad = [(v > thr) if "объём" not in ylabel else (0 < v < thr) for v in vals]
        ax.bar(range(len(vals)), vals, 0.6, color=[C["red"] if b else C["blue"] for b in bad])
        ax.axhline(thr, color=C["grey"], linestyle="--", linewidth=1)
        ax.set_xticks(range(len(vals)), names, fontsize=7)
        ax.set_ylabel(ylabel, fontsize=8)
        ax.set_title(title, fontsize=8)
        ax.tick_params(axis="y", labelsize=7)
    return save(f, "chart_audit_metrics")


# ------------------------------------------------------------------ bench
def chart_audit_bench() -> Path:
    b, raw = bench(), raw_json_bytes()
    ai = sorted(b["audit_in"], key=lambda x: x["bytes"])
    ao = sorted(b["audit_out"], key=lambda x: x["rows"])
    f, ax = fig()
    ax.plot([x["bytes"] / GB for x in ai], [x["scan_s"] + x["list_s"] for x in ai], "o-", color=C["blue"],
            label="аудит входа: листинг + разбор JSON по схеме")
    ax.plot([raw[x["hours_n"]] / GB for x in ao], [x["scan_s"] for x in ao], "s-", color=C["green"],
            label="аудит результата: NULL и повторы event_id (Delta)")
    for i, x in enumerate(ai):  # подпись с той стороны, где нет второй линии
        ax.annotate(f"{x['lines'] / 1e6:.1f} млн".replace(".", ","), (x["bytes"] / GB, x["scan_s"] + x["list_s"]),
                    textcoords="offset points", xytext=(0, 7 if i > 1 else -14), ha="center", fontsize=7)
    ax.set_xlabel("объём визитов, ГБ исходного JSON")
    ax.set_ylabel("время аудита, с")
    ax.set_xlim(0, 4.4)
    ax.set_ylim(0, 50)
    ax.legend(fontsize=7, loc="upper left")
    return save(f, "chart_audit_bench")


def chart_constraints() -> Path:
    raw = raw_json_bytes()
    d = bench()["constraints"]
    f, ax = fig()
    for flt, label, c, m in ((lambda x: not x["constrained"], "без ограничений", C["grey"], "o"),
                             (lambda x: x["constrained"] and not x["bad_last"], "с ограничениями", C["blue"], "s"),
                             (lambda x: x["bad_last"], "с ограничениями, в пакете плохая строка (отказ)",
                              C["red"], "^")):
        pts = sorted((x for x in d if flt(x)), key=lambda x: x["rows"])
        ax.plot([raw[x["hours"]] / GB for x in pts], [x["seconds"] for x in pts], f"{m}-", color=c, label=label)
        ax.scatter([raw[x["hours"]] / GB for x in pts for _ in x["seconds_all"]],
                   [t for x in pts for t in x["seconds_all"]], s=9, color=c, alpha=0.35, linewidths=0)
    ax.set_xlabel("объём записываемых визитов, ГБ исходного JSON")
    ax.set_ylabel("время записи в Delta, с")
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7, loc="upper left")
    return save(f, "chart_constraints")


def chart_observer() -> Path:
    raw = raw_json_bytes()
    d = bench()["observer"]
    f, ax = fig()
    for s, label, c, m in ((1.0, "профиль всей таблицы", C["violet"], "o"),
                           (0.1, "профиль по выборке 10%", C["green"], "s")):
        pts = sorted((x for x in d if x["sample"] == s), key=lambda x: x["hours"])
        ax.plot([raw[x["hours"]] / GB for x in pts], [x["seconds"] for x in pts], f"{m}-", color=c, label=label)
        ax.scatter([raw[x["hours"]] / GB for x in pts for _ in x["seconds_all"]],
                   [t for x in pts for t in x["seconds_all"]], s=9, color=c, alpha=0.35, linewidths=0)
    ax.set_xlabel("объём визитов, ГБ исходного JSON")
    ax.set_ylabel("время профиля, с")
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7, loc="upper left")
    return save(f, "chart_observer")


def chart_memory() -> Path:
    """Пик памяти двух аудитов по объёмам, столбиками."""
    raw, b = raw_json_bytes(), bench()
    size = {h: f"{v / GB:.2f} ГБ".replace(".", ",") if v >= GB else f"{v / MB:.0f} МБ" for h, v in raw.items()}
    hours = sorted(x["hours_n"] for x in b["audit_in"])
    f, ax = fig()
    for shift, key, label, c in ((-0.2, "audit_in", "первая проверка: входные файлы", C["blue"]),
                                 (0.2, "audit_out", "вторая проверка: готовая таблица", C["green"])):
        mem = {x["hours_n"]: x["peak_mem_bytes"] / GB for x in b[key]}
        bars = ax.bar([i + shift for i in range(len(hours))], [mem[h] for h in hours], 0.38, color=c, label=label)
        ax.bar_label(bars, [f"{mem[h]:.2f}".replace(".", ",") for h in hours], fontsize=8, padding=2)
    ax.axhline(3, color=C["red"], linestyle="--", linewidth=1.2)
    ax.text(-0.45, 2.93, "предел: 3 ГБ на контейнер", fontsize=8, va="top", color=C["red"])
    ax.set_xticks(range(len(hours)), [size[h] for h in hours])
    ax.set_xlabel("объём проверяемых данных, JSON")
    ax.set_ylabel("пик памяти, ГБ")
    ax.set_ylim(0, 3.3)
    ax.legend(fontsize=8, loc="upper right", bbox_to_anchor=(1, 0.88))
    return save(f, "chart_memory")


def chart_producer() -> Path:
    """Слева время отправки, справа память отправителя: с проверкой и без, столбиками."""
    d = bench()["producer"]
    sizes = sorted({x["messages"] for x in d})
    f, axes = plt.subplots(1, 2, figsize=(8, 3.5), dpi=150)
    for ax, title, value in ((axes[0], "Время отправки, с", lambda x: x["send_s"]),
                             (axes[1], "Пик памяти, МБ", lambda x: x["peak_mem_bytes"] / MB)):
        for shift, checked, label, c in ((-0.2, False, "без проверки", C["grey"]),
                                         (0.2, True, "с проверкой", C["blue"])):
            by = {x["messages"]: value(x) for x in d if x["validate"] == checked}
            bars = ax.bar([i + shift for i in range(len(sizes))], [by[m] for m in sizes], 0.38, color=c, label=label)
            ax.bar_label(bars, [f"{by[m]:.0f}" for m in sizes], fontsize=8, padding=2)
        ax.set_title(title, fontsize=10)
        ax.set_xticks(range(len(sizes)), [f"{m / 1e6:g} млн".replace(".", ",") for m in sizes])
        ax.set_xlabel("сообщений отправлено")
        ax.margins(y=0.12)
        ax.legend(fontsize=8, loc="upper left")
    return save(f, "chart_producer")
