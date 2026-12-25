"""Графики отчёта по лабе 4: из results.json/runs (demo.sh) и bench.json (bench.py) → reports/lab-04/img/*.png."""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
IMG = HERE / "img"
LAB = ROOT / "labs/lab-04-value"
GB, MB = 1024 ** 3, 1024 ** 2
C = {"blue": "#2b7bba", "red": "#c0392b", "green": "#16a085", "violet": "#8e44ad", "orange": "#e67e22",
     "grey": "#7f8c8d"}


def run(name: str) -> dict:
    return json.loads((LAB / "runs" / f"{name}.json").read_text(encoding="utf-8"))


def bench() -> dict:
    return json.loads((LAB / "bench.json").read_text(encoding="utf-8"))


def save(fig, name: str) -> Path:
    IMG.mkdir(exist_ok=True)
    fig.tight_layout()
    path = IMG / f"{name}.png"
    fig.savefig(path)
    plt.close(fig)
    return path


def fig(h: float = 3.5):
    return plt.subplots(figsize=(8, h), dpi=150)


def label_points(ax, xs, ys, labels, dy=6):
    for x, y, t in zip(xs, ys, labels, strict=True):
        ax.annotate(t, (x, y), textcoords="offset points", xytext=(0, dy), ha="center", fontsize=7)


# ------------------------------------------------------------------ demo
def chart_scd2() -> Path:
    """Сколько визитов дня 17.12 остались без страны из-за пересчёта: справочник с историей и без."""
    first, scd2, current = (run(x)["no_user"] for x in ("enrich_1", "enrich_2_scd2", "enrich_2_current"))
    vals = [scd2 - first, current - first]
    f, ax = fig(3.4)
    bars = ax.bar(["справочник с историей (SCD2)", "справочник без истории"], vals, 0.5, color=[C["blue"], C["red"]])
    ax.bar_label(bars, [f"{v:,}".replace(",", " ") for v in vals], fontsize=12, padding=3)
    ax.tick_params(axis="x", labelsize=11)
    ax.set_ylabel("визитов потеряли страну")
    ax.set_ylim(0, max(vals) * 1.2)
    return save(f, "chart_scd2")


# ------------------------------------------------------------------ bench A: static + cube
def raw_json_bytes() -> dict[int, int]:
    """Размер исходного JSON в landing для таблиц silver_{h}h (замеры лабы 3)."""
    b3 = json.loads((ROOT / "labs/lab-03-idempotency/bench.json").read_text(encoding="utf-8"))
    return {x["hours"]: x["raw_bytes"] for x in b3["delta"]}


def _static(mode: str) -> list[dict]:
    raw = raw_json_bytes()
    rows = sorted((x for x in bench()["static"] if x["mode"] == mode), key=lambda x: x["rows"])
    return [{**x, "raw_bytes": raw[x["hours"]]} for x in rows]


MODES = (("broadcast", "Static Joiner, broadcast", C["blue"], "o"),
         ("shuffle", "Static Joiner, перемешивание (SortMergeJoin)", C["red"], "s"),
         ("cube", "соединение broadcast + groupBy", C["green"], "^"))


def chart_static_time() -> Path:
    f, ax = fig()
    for mode, label, c, m in MODES:
        d = _static(mode)
        ax.plot([x["raw_bytes"] / GB for x in d], [x["seconds"] for x in d], f"{m}-", color=c, label=label)
    d = _static("shuffle")
    label_points(ax, [x["raw_bytes"] / GB for x in d], [x["seconds"] for x in d],
                 [f"{x['rows'] / 1e6:.1f} млн".replace(".", ",") for x in d])
    ax.set_xlabel("объём визитов, ГБ исходного JSON")
    ax.set_ylabel("время, с")
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7, loc="upper left")
    return save(f, "chart_static_time")


def chart_static_shuffle() -> Path:
    f, ax = fig()
    for mode, label, c, m in MODES:
        d = _static(mode)
        ax.plot([x["rows"] / 1e6 for x in d], [x["shuffle_write_bytes"] / MB for x in d], f"{m}-", color=c,
                label=label)
    ax.set_xlabel("строк в таблице визитов, млн")
    ax.set_ylabel("записано в перемешивание, МБ")
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7, loc="upper left")
    return save(f, "chart_static_shuffle")


def chart_static_mem() -> Path:
    f, ax = fig()
    for mode, label, c, m in MODES:
        d = _static(mode)
        ax.plot([x["rows"] / 1e6 for x in d], [x["peak_mem_bytes"] / GB for x in d], f"{m}-", color=c, label=label)
    ax.axhline(3, color=C["grey"], linestyle="--", linewidth=1)
    ax.text(0.2, 2.93, "лимит контейнера 3 ГБ", fontsize=7, va="top", color=C["grey"])
    ax.set_xlabel("строк в таблице визитов, млн")
    ax.set_ylabel("пик памяти контейнера Spark, ГБ")
    ax.set_xlim(left=0)
    ax.set_ylim(0, 3.2)
    ax.legend(fontsize=7, loc="lower right")
    return save(f, "chart_static_mem")


# ------------------------------------------------------------------ bench B: watermark
def _wm_minutes(w: str) -> float:
    v, unit = w.split()
    return float(v) / (60 if unit.startswith("second") else 1)


def chart_watermark() -> Path:
    d = bench()["watermark"]
    x = [_wm_minutes(r["watermark"]) for r in d]
    f, ax = fig()
    ax.plot(x, [r["match_pct"] for r in d], "o-", color=C["blue"], label="найдено пар из журнала, %")
    ax.set_xlabel("водяной знак (сколько ждать опоздавших), мин")
    ax.set_ylabel("найдено пар, %", color=C["blue"])
    ax.set_ylim(min(r["match_pct"] for r in d) - 3, 100.5)
    ax2 = ax.twinx()
    ax2.plot(x, [r["state_rows_max"] / 1000 for r in d], "s--", color=C["red"], label="строк в состоянии (пик), тыс.")
    ax2.set_ylabel("строк в состоянии (пик), тыс.", color=C["red"])
    ax2.set_ylim(bottom=0)
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, fontsize=7, loc="lower right")
    return save(f, "chart_watermark")


# ------------------------------------------------------------------ bench C: dynamic volume
def chart_dynamic_volume() -> Path:
    d = sorted(bench()["dynamic"], key=lambda r: r["messages"])
    x = [r["messages"] / 1e6 for r in d]
    f, ax = fig()
    ax.plot(x, [r["seconds"] for r in d], "o-", color=C["blue"], label="время, с")
    label_points(ax, x, [r["seconds"] for r in d], [f"{sum(r['topic_bytes'].values()) / MB:.0f} МБ" for r in d])
    ax.set_xlabel("сообщений в топике (просмотры и показы), млн")
    ax.set_ylabel("время обработки, с", color=C["blue"])
    ax.set_ylim(bottom=0)
    ax.set_xlim(left=0)
    ax2 = ax.twinx()
    ax2.plot(x, [r["messages"] / r["seconds"] / 1000 for r in d], "s--", color=C["green"],
             label="пропускная способность, тыс. сообщ./с")
    ax2.set_ylabel("тыс. сообщений/с", color=C["green"])
    ax2.set_ylim(bottom=0)
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, fontsize=7, loc="upper left")
    return save(f, "chart_dynamic_volume")


def chart_dynamic_mem() -> Path:
    d = sorted(bench()["dynamic"], key=lambda r: r["messages"])
    x = [r["messages"] / 1e6 for r in d]
    f, ax = fig()
    ax.plot(x, [r["state_memory_max_bytes"] / MB for r in d], "o-", color=C["violet"],
            label="память хранилища состояния (пик), МБ")
    ax.set_xlabel("сообщений в топике (просмотры и показы), млн")
    ax.set_ylabel("состояние, МБ", color=C["violet"])
    ax.set_ylim(bottom=0)
    ax.set_xlim(left=0)
    ax2 = ax.twinx()
    ax2.plot(x, [r["peak_mem_bytes"] / GB for r in d], "s--", color=C["grey"], label="пик памяти контейнера, ГБ")
    ax2.set_ylabel("контейнер Spark, ГБ", color=C["grey"])
    ax2.set_ylim(0, 3.2)
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, fontsize=7, loc="upper left")
    return save(f, "chart_dynamic_mem")


# ------------------------------------------------------------------ bench D: local vs distributed
def _local(mode: str) -> list[dict]:
    return sorted((x for x in bench()["local"] if x["mode"] == mode), key=lambda x: x["messages"])


LOCAL = (("local", "Local Aggregator (mapPartitions, без перемешивания)", C["blue"], "o"),
         ("distributed", "Distributed Aggregator (groupBy)", C["red"], "s"))


def chart_local_time() -> Path:
    f, ax = fig()
    for mode, label, c, m in LOCAL:
        d = _local(mode)
        ax.plot([x["bytes"] / GB for x in d], [x[mode]["seconds"] for x in d], f"{m}-", color=c, label=label)
    d = _local("local")
    label_points(ax, [x["bytes"] / GB for x in d], [x["local"]["seconds"] for x in d],
                 [f"{round(x['messages'] / 1e6, 1):g} млн".replace(".", ",") for x in d])
    ax.set_xlabel("объём прочитанных сообщений, ГБ")
    ax.set_ylabel("время агрегации, с")
    ax.set_xlim(left=0)
    ax.set_ylim(bottom=0)
    ax.legend(fontsize=7, loc="upper left")
    return save(f, "chart_local_time")


def chart_local_shuffle() -> Path:
    f, ax = fig()
    w = 0.38
    dl, dd = _local("local"), _local("distributed")
    xs = range(len(dd))
    b1 = ax.bar([i - w / 2 for i in xs], [x["local"]["shuffle_write_bytes"] / MB for x in dl], w, color=C["blue"],
                label="Local Aggregator")
    b2 = ax.bar([i + w / 2 for i in xs], [x["distributed"]["shuffle_write_bytes"] / MB for x in dd], w,
                color=C["red"], label="Distributed Aggregator")
    ax.bar_label(b1, ["0" for _ in dl], fontsize=7)
    ax.bar_label(b2, [f"{x['distributed']['shuffle_write_bytes'] / MB:.0f}" for x in dd], fontsize=7)
    ax.set_xticks(list(xs), [f"{round(x['messages'] / 1e6, 1):g} млн\n{x['bytes'] / GB:.2f} ГБ".replace(".", ",")
                             for x in dd])
    ax.set_xlabel("сообщений в топике (и их объём)")
    ax.set_ylabel("записано в перемешивание, МБ")
    ax.legend(fontsize=7, loc="upper left")
    return save(f, "chart_local_shuffle")


def chart_local_mem() -> Path:
    f, ax = fig()
    for mode, label, c, m in LOCAL:
        d = _local(mode)
        ax.plot([x["messages"] / 1e6 for x in d], [x["peak_mem_bytes"] / GB for x in d], f"{m}-", color=c, label=label)
    ax.axhline(3, color=C["grey"], linestyle="--", linewidth=1)
    ax.set_xlabel("сообщений, млн")
    ax.set_ylabel("пик памяти контейнера Spark, ГБ")
    ax.set_xlim(left=0)
    ax.set_ylim(0, 3.2)
    ax.legend(fontsize=7, loc="lower right")
    return save(f, "chart_local_mem")


# ------------------------------------------------------------------ bench E: headers
def chart_headers() -> Path:
    d = bench()["headers"]
    with_h = sorted((x for x in d if x["headers"]), key=lambda x: x["messages"])
    without = sorted((x for x in d if not x["headers"]), key=lambda x: x["messages"])
    f, (ax1, ax2) = plt.subplots(1, 2, figsize=(8, 3.4), dpi=150)
    xs = range(len(with_h))
    names = [f"{x['messages'] / 1e6:.2f} млн".replace(".", ",") for x in with_h]
    ax1.bar(xs, [x["value_bytes"] / MB for x in with_h], 0.55, color=C["blue"], label="тело сообщений")
    ax1.bar(xs, [x["header_bytes"] / MB for x in with_h], 0.55, bottom=[x["value_bytes"] / MB for x in with_h],
            color=C["orange"], label="заголовки")
    ax1.set_xticks(list(xs), names)
    ax1.set_ylabel("объём топика, МБ")
    ax1.legend(fontsize=7)
    w = 0.38
    ax2.bar([i - w / 2 for i in xs], [x["seconds"] for x in without], w, color=C["grey"], label="без заголовков")
    ax2.bar([i + w / 2 for i in xs], [x["seconds"] for x in with_h], w, color=C["orange"], label="с заголовками")
    ax2.set_xticks(list(xs), names)
    ax2.set_ylabel("время записи, с")
    ax2.legend(fontsize=7)
    return save(f, "chart_headers")
