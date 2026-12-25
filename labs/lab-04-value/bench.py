"""Замеры лабы 4: как объём влияет на время, перемешивание и память.

A. static    Static Joiner (broadcast против перемешивания) и Distributed Aggregator (куб) на таблицах
             silver лабы 3: 24–384 часа, 0,8–12,5 млн строк, 0,36–2,7 ГБ.
B. watermark Dynamic Joiner: водяной знак 30 с – 7 мин на одном объёме: доля найденных пар и размер состояния.
C. dynamic   Dynamic Joiner, водяной знак 5 мин, объём потока 0,12–2 млн сообщений (топики lab04_events_*).
D. local     Local против Distributed Aggregator: 0,5–4 млн сообщений топика с ключом user_id.
E. headers   Metadata Decorator: запись с заголовками и без, объём топика.
Каждая точка - отдельный контейнер Spark; пока он работает, `docker stats` раз в ~1 с снимает память
(labs/lib/benchkit.py), в результат идёт пик. Объём везде в штуках и в байтах.

python labs/lab-04-value/bench.py                     # всё, ~2 часа
python labs/lab-04-value/bench.py --only static local
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "lib"))
from benchkit import DC, ENV, spark  # noqa: E402


def run_static(hours: list[int]) -> list[dict]:
    out = []
    for h in hours:
        for mode in ("broadcast", "shuffle", "cube"):
            r = spark("value/bench_static.py", "--hours", str(h), "--mode", mode)
            print("static", h, mode, r["rows"], r["seconds"], r["shuffle_write_bytes"], r["peak_mem_bytes"], flush=True)
            out.append(r)
    return out


def run_watermark(marks: list[str]) -> list[dict]:
    out = []
    for w in marks:
        tag = w.replace(" ", "")
        r = spark("value/ads_join.py", "--topic", "lab04_events", "--watermark", w, "--batches", "80",
                  "--output", f"s3a://lake/lab04/bench/wm_{tag}_{uuid.uuid4().hex[:6]}",
                  "--truth", "s3a://truth/runs/lab04-events/ads.jsonl")
        print("watermark", w, r["match_pct"], r["state_rows_max"], r["state_memory_max_bytes"], r["peak_mem_bytes"],
              flush=True)
        out.append(r)
    return out


def run_dynamic(rates: list[int]) -> list[dict]:
    out = []
    for rate in rates:
        topic, run = ((f"lab04_events_{rate}", f"lab04-events-{rate}") if rate != 1200
                      else ("lab04_events", "lab04-events"))
        r = spark("value/ads_join.py", "--topic", topic, "--watermark", "5 minutes",
                  "--batches", "40", "--output", f"s3a://lake/lab04/bench/dyn_{rate}_{uuid.uuid4().hex[:6]}",
                  "--truth", f"s3a://truth/runs/{run}/ads.jsonl")
        r["sessions_per_minute"] = rate
        print("dynamic", rate, r["messages"], r["seconds"], r["state_memory_max_bytes"], r["peak_mem_bytes"],
              flush=True)
        out.append(r)
    return out


def run_local(sizes: list[int]) -> list[dict]:
    out = []
    for n in sizes:
        for mode in ("local", "distributed"):
            r = spark("value/local_agg.py", "--topic", "lab04_local", "--messages", str(n), "--only", mode)
            r["mode"] = mode
            print("local", n, mode, r[mode]["seconds"], r[mode]["shuffle_write_bytes"], r["peak_mem_bytes"], flush=True)
            out.append(r)
    return out


def run_headers(topics: list[str]) -> list[dict]:
    out = []
    for topic in topics:
        for headers in (True, False):
            dst = f"lab04_hdr_{uuid.uuid4().hex[:6]}"
            subprocess.run([*DC, "exec", "-T", "redpanda", "rpk", "topic", "create", dst, "-p", "4"],
                           capture_output=True, env=ENV, check=True)
            args = ["--input-topic", topic, "--output-topic", dst, "--checkpoint", f"s3a://lake/lab04/bench/cp_{dst}"]
            r = spark("value/enrich_stream.py", *args, *([] if headers else ["--no-headers"]))
            subprocess.run([*DC, "exec", "-T", "redpanda", "rpk", "topic", "delete", dst], capture_output=True, env=ENV)
            r.pop("per_batch", None)
            print("headers", topic, headers, r["messages"], r["seconds"], r["value_bytes"], r["header_bytes"],
                  flush=True)
            out.append(r)
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--only", nargs="+", choices=["static", "watermark", "dynamic", "local", "headers"])
    p.add_argument("--hours", type=int, nargs="+", default=[24, 48, 96, 192, 384])
    p.add_argument("--marks", nargs="+", default=["30 seconds", "1 minute", "2 minutes", "3 minutes",
                                                  "5 minutes", "7 minutes"])
    p.add_argument("--rates", type=int, nargs="+", default=[600, 1200, 2400, 4800, 9600])
    p.add_argument("--sizes", type=int, nargs="+", default=[500_000, 1_000_000, 2_000_000, 4_000_000])
    p.add_argument("--header-topics", nargs="+", default=["lab04_visits", "lab04_local"])
    p.add_argument("--out", type=Path, default=HERE / "bench.json")
    args = p.parse_args()
    res = json.loads(args.out.read_text(encoding="utf-8")) if args.out.exists() else {}
    res["setup"] = {"spark": "local[2], driver 2g, контейнер до 3 ГБ", "memory": "пик docker stats, опрос ~1 с"}
    plan = {"static": (run_static, args.hours), "watermark": (run_watermark, args.marks),
            "dynamic": (run_dynamic, args.rates), "local": (run_local, args.sizes),
            "headers": (run_headers, args.header_topics)}
    for key, (fn, values) in plan.items():
        if args.only and key not in args.only:
            continue
        res[key] = fn(values)
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("bench.json записан")


if __name__ == "__main__":
    main()
