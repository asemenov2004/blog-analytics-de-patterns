"""Сбор результатов лабы 3 и сверка с источниками истины.

python collect_results.py has-batch          есть ли сгенерированные визиты lab03-batch (код возврата)
python collect_results.py snap <имя>         срез витрины, журнала загрузок и silver → runs/<имя>.json
python collect_results.py users-xcom <имя>   результаты запусков users_silver_merge → runs/<имя>.json
python collect_results.py check-merger       сверка Merger без состояния с эталонами → runs/merger_check.json
python collect_results.py provider-keys      ключи трёх последних снимков устройств (JSON-список)
python collect_results.py all                итог → results.json
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
RUNS = HERE / "runs"
sys.path.insert(0, str(ROOT / "generator"))
sys.path.insert(0, str(ROOT / "labs/lab-01-ingestion"))
os.environ.setdefault("S3_ENDPOINT", "http://localhost:18333")
os.environ.setdefault("S3_ACCESS_KEY", "blogdev")
os.environ.setdefault("S3_SECRET_KEY", "blogdev-secret")
import af  # noqa: E402
from blogsim.cli import s3_client  # noqa: E402
from blogsim.config import Connections  # noqa: E402

DC = ["docker", "compose", "-f", str(ROOT / "docker/compose.yml")]
ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}
HOURS = [("2026-12-01", h) for h in range(4)] + [("2026-12-02", h) for h in range(4)]


def psql(sql: str, db: str = "dwh", user: str = "blog") -> tuple[int, list[list[str]], str]:
    r = subprocess.run([*DC, "exec", "-T", "postgres", "psql", "-U", user, "-d", db, "-At", "-F", "|", "-c", sql],
                       capture_output=True, text=True, encoding="utf-8", env=ENV)
    rows = [line.split("|") for line in r.stdout.splitlines() if line]
    return r.returncode, rows, r.stderr.strip()


def rows(sql: str, db: str = "dwh") -> list[list[str]]:
    code, out, err = psql(sql, db)
    return out if code == 0 else []


def spark_result(script: str, *args: str) -> dict:
    r = subprocess.run([*DC, "run", "--rm", "-q", "spark", "spark-submit", f"/opt/pipelines/spark/{script}", *args],
                       capture_output=True, text=True, encoding="utf-8", env=ENV)
    line = [x for x in r.stdout.splitlines() if x.startswith("RESULT ")]
    if not line:
        raise RuntimeError(r.stdout[-1500:] + r.stderr[-1500:])
    return json.loads(line[-1][len("RESULT "):])


def load(name: str):
    p = RUNS / f"{name}.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() and p.stat().st_size else None


def save(name: str, data) -> None:
    (RUNS / f"{name}.json").write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def xcom(dag: str, run_id: str, task: str):
    try:
        return af.xcom(dag, run_id, task)
    except Exception:  # noqa: BLE001 - у упавшей или пропущенной задачи XCom нет
        return None


def snap(name: str) -> None:
    dwh = [{"day": d, "hour": int(h), "rows": int(n), "visits": int(v)} for d, h, n, v in rows(
        "SELECT day, hour, count(*), sum(visits) FROM dwh.article_visits GROUP BY 1, 2 ORDER BY 1, 2")]
    audit = [{"table": t, "hour": int(h), "loads": int(n)} for t, h, n in rows(
        "SELECT day_table, hour, count(*) FROM dwh.load_audit GROUP BY 1, 2 ORDER BY 1, 2")]
    runs = []
    for r in af.runs("visits_dwh_hourly"):
        line = xcom("visits_dwh_hourly", r["dag_run_id"], "silver_overwrite")
        silver = json.loads(line.split("RESULT ", 1)[1]) if line and "RESULT " in line else None
        tis = {t["task_id"]: t for t in af.tasks("visits_dwh_hourly", r["dag_run_id"])}
        runs.append({"logical_date": r["logical_date"], "state": r["state"], "conf": r.get("conf"),
                     "silver": silver, "load": xcom("visits_dwh_hourly", r["dag_run_id"], "load_dwh"),
                     "tasks": {k: {"state": v["state"], "duration": v.get("duration")} for k, v in tis.items()}})
    save(name, {"dwh": dwh, "audit": audit, "runs": runs})
    print(f"{name}: часов в витрине {len(dwh)}, визитов {sum(x['visits'] for x in dwh)}")


def users_xcom(name: str) -> None:
    out = []
    for r in af.runs("users_silver_merge"):
        line = xcom("users_silver_merge", r["dag_run_id"], "restore_merge_record")
        out.append({"logical_date": r["logical_date"], "state": r["state"],
                    "result": json.loads(line.split("RESULT ", 1)[1]) if line and "RESULT " in line else None})
    save(name, out)


def check_merger() -> None:
    iv = load("intervals")["intervals"]
    truth = [f"lab03_truth.users_{t[11:16].replace(':', '')}" for t in iv]
    mt = "s3a://lake/lab03_merger/users"
    pairs = {"after_run_4": (load("merger_4")["merge_version"], truth[3]),
             "after_rerun_2": (load("merger_rerun_2")["merge_version"], truth[1]),
             "after_rerun_3": (load("merger_rerun_3")["merge_version"], truth[2]),
             "after_rerun_4": (load("merger_rerun_4")["merge_version"], truth[3])}
    res = spark_result("idempotency/check_users.py", *sum((["--pair", f"{mt}@{v}={t}"] for v, t in pairs.values()), []))
    save("merger_check", dict(zip(pairs, res["checks"], strict=True)))


def provider_keys() -> list[str]:
    s3 = s3_client(Connections())
    keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket="landing", Prefix="providers/devices/")
            for o in page.get("Contents", []) if o["Key"].endswith("devices.jsonl")]
    return sorted(keys)[-3:]


def landing_truth() -> list[dict]:
    """Источник истины для визитов: строки и байты во входных файлах часа."""
    s3 = s3_client(Connections())
    out = []
    for d, h in HOURS:
        prefix = f"visits/date={d}/hour={h:02d}/"
        n = size = 0
        for o in s3.list_objects_v2(Bucket="landing", Prefix=prefix).get("Contents", []):
            if o["Key"].endswith(".jsonl"):
                body = s3.get_object(Bucket="landing", Key=o["Key"])["Body"].read()
                n += body.count(b"\n")
                size += o["Size"]
        out.append({"day": d, "hour": h, "lines": n, "bytes": size})
    return out


def proxy() -> dict:
    keys = load("provider_keys")
    s3 = s3_client(Connections())
    snap_rows = [sum(1 for x in s3.get_object(Bucket="landing", Key=k)["Body"].read().splitlines() if x.strip())
                 for k in keys]
    versions = []
    for (t, owner) in rows("SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'dwh' "
                           "AND tablename LIKE 'devices\\_v%' ORDER BY tablename"):
        (n, md5), = rows(f"SELECT count(*), md5(string_agg(device_id || type || full_name || version, ',' "
                         f"ORDER BY device_id)) FROM dwh.{t}")
        versions.append({"table": t, "owner": owner, "rows": int(n), "md5": md5})
    view = rows("SELECT table_name FROM information_schema.view_table_usage "
                "WHERE view_schema = 'dwh' AND view_name = 'devices'")[0][0]
    view_rows = int(rows("SELECT count(*) FROM dwh.devices")[0][0])
    first = f"dwh.{versions[0]['table']}"
    attempts = {}
    for label, sql in {"delete": f"DELETE FROM {first}", "insert": f"INSERT INTO {first} VALUES (1, 'x', 'x', 'x')",
                       "truncate": f"TRUNCATE {first}", "drop": f"DROP TABLE {first}",
                       "grant_back": f"GRANT ALL ON {first} TO dwh_loader"}.items():
        code, _, err = psql(sql, user="dwh_loader")
        attempts[label] = {"ok": code == 0, "error": err.splitlines()[0] if err else None}
    # откат: view на предыдущую версию одной командой загрузчика, затем обратно
    prev, last = versions[-2]["table"], versions[-1]["table"]
    code1, _, _ = psql(f"CREATE OR REPLACE VIEW dwh.devices AS SELECT * FROM dwh.{prev}", user="dwh_loader")
    rolled = int(rows("SELECT count(*) FROM dwh.devices")[0][0])
    code2, _, _ = psql(f"CREATE OR REPLACE VIEW dwh.devices AS SELECT * FROM dwh.{last}", user="dwh_loader")
    dag_runs = [{"run": r["dag_run_id"], "state": r["state"], "conf": r.get("conf"),
                 "result": xcom("devices_proxy", r["dag_run_id"], "refresh_view")} for r in af.runs("devices_proxy")]
    return {"snapshot_keys": keys, "snapshot_rows": snap_rows, "versions": versions, "view_table": view,
            "view_rows": view_rows, "loader_attempts": attempts,
            "rollback": {"to": prev, "rows": rolled, "ok": code1 == 0 and code2 == 0}, "runs": dag_runs}


def gen_summary(run_id: str):
    try:
        return json.loads(s3_client(Connections()).get_object(Bucket="truth", Key=f"runs/{run_id}/summary.json")
                          ["Body"].read())
    except Exception:  # noqa: BLE001
        return None


def collect_all() -> None:
    res = {"landing": landing_truth(), "generator": {"batch": gen_summary("lab03-batch"),
                                                    "batch2": gen_summary("lab03-batch2"),
                                                    "stream": gen_summary("lab03-stream")}}
    for name in ("first_load", "rerun_day", "rerun_hour", "repaired", "tx_fail", "autocommit_fail", "tx_repaired",
                 "append_1", "append_2", "delta_fail", "users_snapshot", "cdc", "intervals", "users_normal",
                 "users_backfill", "stateful_normal", "stateful_backfill", "merger_1", "merger_2", "merger_3",
                 "merger_4", "merger_rerun_2", "merger_rerun_3", "merger_rerun_4", "merger_check",
                 "keyed_fail", "keyed_restart"):
        res[name] = load(name)
    res["proxy"] = proxy()
    (HERE / "results.json").write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print("results.json записан")


if __name__ == "__main__":
    cmd, *a = sys.argv[1:]
    if cmd == "has-batch":
        sys.exit(0 if gen_summary("lab03-batch") else 1)
    elif cmd == "snap":
        snap(a[0])
    elif cmd == "users-xcom":
        users_xcom(a[0])
    elif cmd == "check-merger":
        check_merger()
    elif cmd == "provider-keys":
        print(json.dumps(provider_keys()))
    elif cmd == "all":
        collect_all()
