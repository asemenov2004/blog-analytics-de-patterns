"""Сбор результатов лабы 2 в results.json: из него строятся отчёт и шпаргалка.

Источники: сверочная Spark-джоба (с журналом blogsim), лог стримингового задания, снимок checkpoint
в момент падения, запуски DAG'ов интеграторов в Airflow.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "labs/lab-01-ingestion"))
import af  # noqa: E402

RUN = "lab02-stream"


def compose(*args: str) -> str:
    env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
    return subprocess.run(["docker", "compose", "-f", str(ROOT / "docker/compose.yml"), *args],
                          capture_output=True, text=True, encoding="utf-8", env=env, check=True).stdout


def result_line(text: str) -> dict:
    line = [x for x in text.splitlines() if x.startswith("RESULT ")][-1]
    return json.loads(line[len("RESULT "):])


def stream_job() -> dict:
    logs = subprocess.run(["docker", "logs", "lab02-stream"], capture_output=True, text=True, encoding="utf-8")
    text = logs.stdout + logs.stderr
    batches = [x for x in text.splitlines() if x.startswith("batch ")]
    return {"result": result_line(text), "batches_after_restart": len(batches),
            "first_batch_after_restart": batches[0] if batches else None}


def dag_runs(dag_id: str) -> list[dict]:
    out = []
    for run in af.runs(dag_id):
        tis = af.tasks(dag_id, run["dag_run_id"])
        integ = [t for t in tis if t["task_id"] == "integrate_late_data" and t["state"] == "success"]
        entry = {"hour": run["logical_date"][11:13], "state": run["state"], "integrated": len(integ),
                 # стоимость: суммарное время задач (без ожидания в очереди)
                 "integrate_s": round(sum(t.get("duration") or 0 for t in integ), 1),
                 "tasks_s": round(sum(t.get("duration") or 0 for t in tis), 1)}
        if dag_id == "visits_stats_dynamic":
            gen = next((t for t in tis if t["task_id"].startswith("get_late")), None)
            if gen and gen["state"] == "success":
                line = af.xcom(dag_id, run["dag_run_id"], gen["task_id"])
                entry["partitions"] = [p[11:13] for p in json.loads(line.split("RESULT ", 1)[1])["partitions"]]
        out.append(entry)
    return out


def main() -> None:
    res = {
        "generator": json.loads((HERE / "generator.json").read_text(encoding="utf-8")),
        "checkpoint_at_kill": json.loads((HERE / "checkpoint_at_kill.json").read_text(encoding="utf-8")),
        "stream_job": stream_job(),
        "checks": result_line(compose("run", "--rm", "-q", "spark", "spark-submit",
                                      "/opt/pipelines/spark/checks/lab02_checks.py", "--run", RUN)),
        "dags": {d: dag_runs(d) for d in ("visits_stats_static", "visits_stats_dynamic")},
    }
    (HERE / "results.json").write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    c = res["checks"]
    print(json.dumps({"all_match": c["all_match"], "all_match_with_watermark": c["all_match_with_watermark"],
                      "hourly_match": c["hourly_match"],
                      "checkpoint": res["checkpoint_at_kill"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
