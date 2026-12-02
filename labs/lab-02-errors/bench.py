"""Замеры лабы 2: как объём данных и размер батча влияют на скорость обработки.

A. Объём: N из --sizes, батч --batch, по --repeats повторов (медиана, min, max).
B. Размер батча: N = --batch-n, батч из --batch-sizes. Крупнее батч — выше скорость, но водяной знак
   отстаёт на длину батча, и часть опоздавших принимается за своевременные: меряем и это.

Для каждого N генератор один раз заливает свой топик bench_<N> (ровно N доставок, свой журнал
дефектов). Каждый прогон задания — свой checkpoint и свои таблицы (lake/errors_bench/...), поэтому
повторы читают одни и те же данные с нуля. Время — от старта стрима до его остановки, без запуска JVM.

python labs/lab-02-errors/bench.py                    # всё, ~45 минут
python labs/lab-02-errors/bench.py --sizes 25000 --repeats 1 --batch-sizes 5000   # быстрый прогон
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "generator"))
os.environ.setdefault("S3_ENDPOINT", "http://localhost:18333")
os.environ.setdefault("S3_ACCESS_KEY", "blogdev")
os.environ.setdefault("S3_SECRET_KEY", "blogdev-secret")
from blogsim.cli import s3_client  # noqa: E402
from blogsim.config import Connections  # noqa: E402

DC = ["docker", "compose", "-f", str(ROOT / "docker/compose.yml")]
ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}


def sh(*args: str) -> str:
    r = subprocess.run([*DC, *args], capture_output=True, text=True, encoding="utf-8", env=ENV)
    if r.returncode:
        raise RuntimeError(f"{' '.join(args[:6])}…\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}")
    return r.stdout


def result(text: str) -> dict:
    return json.loads([x for x in text.splitlines() if x.startswith("RESULT ")][-1][len("RESULT "):])


def expected_late(run_id: str) -> int:
    """Опоздавшие по журналу генератора — с тем же приоритетом исходов, что в обработке."""
    body = s3_client(Connections()).get_object(Bucket="truth", Key=f"runs/{run_id}/defects.jsonl")["Body"].read()
    n = 0
    for line in body.decode().splitlines():
        d = set(json.loads(line)["defects"])
        n += "late" in d and not d & {"malformed", "bot", "orphan_article"}
    return n


def ensure_topic(n: int) -> dict:
    """Топик bench_<n> с ровно n сообщениями; генерация один раз, журнал — runs/bench-<n>."""
    topic, run_id = f"bench_{n}", f"bench-{n}"
    try:  # журнал генератора пишется в конце: нет журнала — значит, прошлая генерация оборвалась
        s3_client(Connections()).head_object(Bucket="truth", Key=f"runs/{run_id}/summary.json")
    except Exception:  # noqa: BLE001
        subprocess.run([*DC, "exec", "-T", "redpanda", "rpk", "topic", "delete", topic], capture_output=True, env=ENV)
    for t, parts in ((topic, 4), (f"{topic}_dlq", 1)):
        subprocess.run([*DC, "exec", "-T", "redpanda", "rpk", "topic", "create", t, "-p", str(parts)],
                       capture_output=True, env=ENV)
    desc = sh("exec", "-T", "redpanda", "rpk", "topic", "describe", topic, "-p")
    have = sum(int(line.split()[-1]) - int(line.split()[-2]) for line in desc.splitlines()[1:] if line.strip())
    if have == 0:
        sh("run", "--rm", "-q", "generator", "stream", "--start", "2026-11-01T00:00:00Z", "--minutes", "100000",
           "--speed", "10000000", "--limit", str(n), "--run-id", run_id, "--set", f"storage.visits_topic={topic}",
           "--set", "defects.late_max_delay_s=14400")
    elif have != n:
        raise RuntimeError(f"в {topic} {have} сообщений вместо {n} — пересоздай топик")
    return {"topic": topic, "run_id": run_id, "expected_late": expected_late(run_id)}


def run_job(topic: str, n: int, batch: int, tag: str) -> dict:
    base = f"s3a://lake/errors_bench/{tag}_{int(time.time())}"
    out = sh("run", "--rm", "-q", "spark", "spark-submit", "/opt/pipelines/spark/errors/visits_errors_stream.py",
             "--topic", topic, "--base", base, "--max-offsets", str(batch), "--available-now")
    r = result(out)
    if r["total"] != n:
        raise RuntimeError(f"{tag}: обработано {r['total']} из {n}")
    return {"n": n, "batch": batch, "base": base, **r}


def summary(runs: list[dict]) -> dict:
    t = [r["elapsed_s"] for r in runs]
    med = statistics.median(t)
    return {"n": runs[0]["n"], "batch": runs[0]["batch"], "repeats": len(runs), "median_s": med,
            "min_s": min(t), "max_s": max(t), "rows_per_s": round(runs[0]["n"] / med, 1),
            "avg_batch_s": statistics.median(r["avg_batch_s"] for r in runs),
            "max_state_keys": max(r["max_state_keys"] for r in runs),
            "phases_s": {k: statistics.median(r["phases_s"][k] for r in runs) for k in runs[0]["phases_s"]}}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--sizes", type=int, nargs="+", default=[25000, 50000, 100000, 200000])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--batch", type=int, default=20000)
    p.add_argument("--batch-n", type=int, default=50000)
    p.add_argument("--batch-sizes", type=int, nargs="*", default=[2500, 5000, 10000, 25000, 50000])
    p.add_argument("--out", type=Path, default=HERE / "bench.json")
    p.add_argument("--merge", action="store_true",
                   help="дозамер: заменить в --out только перемеренные объёмы и размеры батча")
    args = p.parse_args()

    # стенд должен быть healthy, иначе генератор не допишет журнал (pg-init — разовый, его не ждём)
    sh("--profile", "core", "up", "-d", "--wait", "postgres", "redpanda", "seaweedfs")
    need = set(args.sizes) | ({args.batch_n} if args.batch_sizes else set())
    topics = {n: ensure_topic(n) for n in sorted(need)}
    res: dict = {"setup": {"batch": args.batch, "repeats": args.repeats, "batch_n": args.batch_n,
                           "watermark": "5 minutes", "spark": "local[2], driver 2g"},
                 "topics": topics, "volume": [], "batch_size": []}
    if args.merge and args.out.exists():
        old = json.loads(args.out.read_text(encoding="utf-8"))
        old["topics"].update({str(k): v for k, v in topics.items()})
        old["volume"] = [x for x in old["volume"] if x["n"] not in args.sizes]
        old["batch_size"] = [x for x in old["batch_size"] if x["batch"] not in args.batch_sizes]
        res = old
    for n in args.sizes:
        runs = [run_job(topics[n]["topic"], n, args.batch, f"v{n}_r{i}") for i in range(args.repeats)]
        res["volume"] = sorted([*res["volume"], {**summary(runs), "runs": runs}], key=lambda x: x["n"])
        cur = next(x for x in res["volume"] if x["n"] == n)
        print(f"volume {n}: median {cur['median_s']} s, {cur['rows_per_s']} rows/s", flush=True)
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    for b in args.batch_sizes:
        n = args.batch_n
        r = run_job(topics[n]["topic"], n, b, f"b{b}")
        exp = topics[n]["expected_late"]
        res["batch_size"].append({**summary([r]), "runs": [r], "late_caught": r["late"], "late_expected": exp,
                                  "late_accepted_as_ontime": exp - r["late"]})
        print(f"batch {b}: {r['elapsed_s']} s, late {r['late']}/{exp}", flush=True)
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
