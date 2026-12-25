"""Замеры лабы 3: как объём данных влияет на стоимость идемпотентного перезапуска.

A. Delta (Spark): перезапуск одного часа в silver размером 24–384 часа: replaceWhere, MERGE, полная
   перезапись (pipelines/spark/idempotency/bench_overwrite.py).
B. Postgres: очистка одних суток перед перезагрузкой в таблице на 2–16 суток.
   Монолитная таблица: DELETE … WHERE day = (индекса по дню нет) и VACUUM после него.
   Таблица на сутки (Fast Metadata Cleaner): TRUNCATE и DROP той же суточной таблицы.
   TRUNCATE/DROP идут в транзакции с ROLLBACK, данные не теряются; после DELETE сутки возвращаются INSERT'ом.
   Перед замерами таблица прогревается чтением, перед каждым DELETE делается CHECKPOINT, коннектор
   Debezium на время замера остановлен.
Объём - в байтах (сырой JSON в landing, размер Delta-таблицы, размер таблицы Postgres) и в строках.

python labs/lab-03-idempotency/bench.py                 # всё, ~1,5 часа
python labs/lab-03-idempotency/bench.py --skip-delta    # только Postgres
"""
from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import subprocess
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DC = ["docker", "compose", "-f", str(ROOT / "docker/compose.yml")]
ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}
DAYS = [(date(2026, 12, 1) + timedelta(days=d)).isoformat() for d in range(16)]
D1 = "bench.visits_d20261201"


def spark(script: str, *args: str) -> dict:
    r = subprocess.run([*DC, "run", "--rm", "-q", "spark", "spark-submit", f"/opt/pipelines/spark/{script}", *args],
                       capture_output=True, text=True, encoding="utf-8", env=ENV)
    line = [x for x in r.stdout.splitlines() if x.startswith("RESULT ")]
    if not line:
        raise RuntimeError(r.stdout[-2000:] + r.stderr[-2000:])
    return json.loads(line[-1][len("RESULT "):])


def psql(script: str) -> str:
    r = subprocess.run([*DC, "exec", "-T", "postgres", "psql", "-U", "blog", "-d", "dwh", "-At",
                        "-v", "ON_ERROR_STOP=1"], input=script, capture_output=True, text=True,
                       encoding="utf-8", env=ENV)
    if r.returncode:
        raise RuntimeError(r.stderr[-2000:])
    return r.stdout


def timed(*statements: str) -> list[float]:
    """Время каждого оператора по \\timing psql (секунды)."""
    out = psql("\\timing on\n" + "\n".join(statements) + "\n")
    return [round(float(x) / 1000, 3) for x in re.findall(r"Time: ([0-9.]+) ms", out)]


def scalar(sql: str) -> str:
    return psql(sql + ";\n").strip().splitlines()[-1]


def bench_postgres(sizes: list[int], repeats: int) -> list[dict]:
    # Debezium на время замера останавливается: его walsender разбирает весь WAL, а замер пишет гигабайты WAL.
    # Слот репликации копит изменения, после замера коннектор их дочитывает.
    subprocess.run([*DC, "--profile", "core", "--profile", "cdc", "stop", "connect"], capture_output=True, env=ENV)
    try:
        return _bench_postgres(sizes, repeats)
    finally:
        subprocess.run([*DC, "--profile", "core", "--profile", "cdc", "start", "connect"], capture_output=True, env=ENV)


def _bench_postgres(sizes: list[int], repeats: int) -> list[dict]:
    psql("CREATE SCHEMA IF NOT EXISTS bench;")
    have = set(psql("SELECT tablename FROM pg_tables WHERE schemaname = 'bench';").split())
    need = [d for d in DAYS[:max(sizes)] if f"visits_d{d.replace('-', '')}" not in have]
    if need:
        print("загрузка суток в Postgres:", need, flush=True)
        spark("idempotency/bench_pg_load.py", "--days", *need)
    out = []
    for n in sizes:
        union = " UNION ALL ".join(f"SELECT * FROM bench.visits_d{d.replace('-', '')}" for d in DAYS[:n])
        psql(f"DROP TABLE IF EXISTS bench.visits_all; CREATE TABLE bench.visits_all AS {union};\n"
             "VACUUM ANALYZE bench.visits_all;")
        size = int(scalar("SELECT pg_total_relation_size('bench.visits_all')"))
        rows = int(scalar("SELECT count(*) FROM bench.visits_all"))
        day_size = int(scalar(f"SELECT pg_total_relation_size('{D1}')"))
        day_rows = int(scalar(f"SELECT count(*) FROM {D1}"))
        psql("SELECT count(*) FROM bench.visits_all;")  # прогрев: первый замер не должен читать с холодного диска
        m: dict[str, list[float]] = {"delete": [], "vacuum": [], "truncate": [], "drop": []}
        for _ in range(repeats):
            psql("CHECKPOINT;")  # контрольная точка не должна случиться посреди замера
            d, v = timed("DELETE FROM bench.visits_all WHERE day = DATE '2026-12-01';", "VACUUM bench.visits_all;")
            m["delete"].append(d)
            m["vacuum"].append(v)
            psql(f"INSERT INTO bench.visits_all SELECT * FROM {D1};")
            _, t, _ = timed("BEGIN;", f"TRUNCATE {D1};", "ROLLBACK;")
            m["truncate"].append(t)
            _, dr, _ = timed("BEGIN;", f"DROP TABLE {D1};", "ROLLBACK;")
            m["drop"].append(dr)
        res = {"days": n, "rows": rows, "table_bytes": size, "day_rows": day_rows, "day_bytes": day_size,
               **{k: {"median_s": statistics.median(v), "min_s": min(v), "max_s": max(v), "runs": v}
                  for k, v in m.items()}}
        print(n, json.dumps(res), flush=True)
        out.append(res)
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--hours", type=int, nargs="+", default=[24, 48, 96, 192, 384])
    p.add_argument("--days", type=int, nargs="+", default=[2, 4, 8, 16])
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--pg-repeats", type=int, default=5)
    p.add_argument("--skip-delta", action="store_true")
    p.add_argument("--skip-postgres", action="store_true")
    p.add_argument("--out", type=Path, default=HERE / "bench.json")
    args = p.parse_args()
    res = json.loads(args.out.read_text(encoding="utf-8")) if args.out.exists() else {}
    res["setup"] = {"spark": "local[2], driver 2g",
                    "postgres": "16.15, настройки по умолчанию, Debezium остановлен на время замера",
                    "repeats": args.repeats, "pg_repeats": args.pg_repeats}
    if not args.skip_delta:
        res["delta"] = spark("idempotency/bench_overwrite.py", "--hours", *map(str, args.hours),
                             "--repeats", str(args.repeats))["results"]
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    if not args.skip_postgres:
        res["postgres"] = bench_postgres(args.days, args.pg_repeats)
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("bench.json записан")


if __name__ == "__main__":
    main()
