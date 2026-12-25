"""Замеры лабы 5: сколько стоит качество данных в зависимости от объёма.

A. audit_in     аудит входа (партиции, строки, разбор по схеме) по landing лабы 3: 24–384 часа, 0,27–4,4 ГБ JSON.
B. audit_out    аудит результата (NULL, повторы event_id) по таблицам silver лабы 3: 0,8–12,5 млн строк.
C. constraints  запись silver_{h}h без ограничений, с ограничениями и с одной плохой строкой в пакете.
D. observer     профиль таблицы целиком и по выборке 10%.
E. producer     генератор с проверкой контракта до отправки и без неё: 0,25–2 млн сообщений.
Каждая точка - отдельный контейнер, пик памяти - по docker stats.
C - лучшее из пяти записей в одной сессии после прогрева, D - лучшее из трёх запусков. Объём в штуках и в байтах.

python labs/lab-05-quality/bench.py                    # всё, ~45 минут
python labs/lab-05-quality/bench.py --only producer
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "lib"))
from benchkit import DC, ENV, container, spark  # noqa: E402

sys.path.insert(0, str(HERE))
from blogsim.cli import s3_client  # noqa: E402
from blogsim.config import Connections  # noqa: E402
from collect_results import truth  # noqa: E402

HOURS = [24, 48, 96, 192, 384]
REPEATS = 3  # профиль: лучшее из трёх запусков


def run_audit_in(hours: list[int]) -> list[dict]:
    out = []
    for h in hours:
        r = spark("quality/audit_input.py", "--start", "2026-12-01T00", "--hours", str(h))
        print("audit_in", h, r["lines"], r["bytes"], r["scan_s"], r["peak_mem_bytes"], flush=True)
        out.append({**r, "hours_n": h})
    return out


def run_audit_out(hours: list[int]) -> list[dict]:
    out = []
    for h in hours:
        r = spark("quality/audit_output.py", "--table", f"s3a://lake/bench03/silver_{h}h")
        print("audit_out", h, r["rows"], r["scan_s"], r["peak_mem_bytes"], flush=True)
        out.append({**r, "hours_n": h})
    return out


def best_run(runs: list[dict]) -> dict:
    """Запуск с лучшим временем: паузы диска только добавляют время. Все времена - в seconds_all."""
    r = min(runs, key=lambda x: x["seconds"])
    return {**r, "seconds_all": [x["seconds"] for x in runs], "peak_mem_bytes": max(x["peak_mem_bytes"] for x in runs)}


def rotate(variants: list, i: int) -> list:
    """Порядок вариантов меняется от повтора к повтору: первый запуск читает файлы с холодного диска."""
    i %= len(variants)
    return variants[i:] + variants[:i]


def drop_bench_tables() -> None:
    """Таблицы замера больше не нужны, место на диске возвращается сразу."""
    s3 = s3_client(Connections())
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="lake", Prefix="quality/bench/constraints_"):
        if keys := [{"Key": o["Key"]} for o in page.get("Contents", [])]:
            s3.delete_objects(Bucket="lake", Delete={"Objects": keys})


def run_constraints(hours: list[int]) -> list[dict]:
    out = []
    for h in hours:
        r = spark("quality/constraints.py", "--action", "bench", "--hours", str(h))
        runs = r.pop("runs")
        for kind, constrained, bad in (("plain", False, False), ("checked", True, False), ("bad", True, True)):
            m = min(runs[kind], key=lambda x: x["seconds"])
            out.append({**r, "constrained": constrained, "bad_last": bad, **m,
                        "seconds_all": [x["seconds"] for x in runs[kind]]})
            print("constraints", h, kind, m, out[-1]["seconds_all"], r["peak_mem_bytes"], flush=True)
        drop_bench_tables()
    return out


def run_observer(hours: list[int]) -> list[dict]:
    out = []
    samples = ["1.0", "0.1"]
    for h in hours:
        runs = {s: [] for s in samples}
        for i in range(REPEATS):
            for s in rotate(samples, i):
                r = spark("quality/observe.py", "--mode", "bench", "--table", f"s3a://lake/bench03/silver_{h}h",
                          "--sample", s)
                r["hours"] = h
                print("observer", h, s, r["seconds"], r["profile"]["rows"], r["peak_mem_bytes"], flush=True)
                runs[s].append(r)
        out += [best_run(runs[s]) for s in samples]
    return out


def run_producer(sizes: list[int]) -> list[dict]:
    out = []
    rpk = [*DC, "exec", "-T", "redpanda", "rpk", "topic"]
    for n in sizes:
        for validate in (False, True):
            run = f"lab05-bench-{n}-{'v' if validate else 'n'}"
            subprocess.run([*rpk, "delete", "lab05_bench"], capture_output=True, env=ENV)
            subprocess.run([*rpk, "create", "lab05_bench", "-p", "4"], capture_output=True, env=ENV, check=True)
            _, peak, wall = container(
                "generator", "stream", "--start", "2026-12-18T02:00:00Z", "--minutes", "1", "--speed", "100000000",
                "--limit", str(n), "--run-id", run, "--set", "storage.visits_topic=lab05_bench",
                "--set", "defects.malformed_pct=2", *(["--validate"] if validate else []), prefix="lab05g")
            s = truth(run)
            r = {"messages": n, "validate": validate, "send_s": s["send_s"], "wall_s": wall, "peak_mem_bytes": peak,
                 "rejected": s.get("validation", {}).get("rejected", 0), "malformed": s["defects"].get("malformed", 0)}
            print("producer", n, validate, r["send_s"], r["rejected"], peak, flush=True)
            out.append(r)
    subprocess.run([*rpk, "delete", "lab05_bench"], capture_output=True, env=ENV)
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--only", nargs="+", choices=["audit_in", "audit_out", "constraints", "observer", "producer"])
    p.add_argument("--sizes", type=int, nargs="+", default=[250_000, 500_000, 1_000_000, 2_000_000])
    p.add_argument("--out", type=Path, default=HERE / "bench.json")
    args = p.parse_args()
    res = json.loads(args.out.read_text(encoding="utf-8")) if args.out.exists() else {}
    res["setup"] = {"spark": "local[2], driver 2g, контейнер до 3 ГБ", "memory": "пик docker stats, опрос ~1 с"}
    plan = {"audit_in": (run_audit_in, HOURS), "audit_out": (run_audit_out, HOURS),
            "constraints": (run_constraints, HOURS[:4]), "observer": (run_observer, HOURS),
            "producer": (run_producer, args.sizes)}
    for key, (fn, values) in plan.items():
        if args.only and key not in args.only:
            continue
        res[key] = fn(values)
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("bench.json записан")


if __name__ == "__main__":
    main()
