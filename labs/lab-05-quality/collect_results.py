"""Сбор результатов лабы 5 и сверка с источниками истины.

python collect_results.py has-run <run>      есть ли журнал генератора для прогона (код возврата)
python collect_results.py dag-runs <имя>     запуски DAG лабы (awap | offline) → runs/<имя>.json
python collect_results.py producer           проверка контракта у продюсера: журнал + сообщения в топике (stdout)
python collect_results.py all                итог с проверками → results.json
"""
from __future__ import annotations

import json
import os
import re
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
DAGS = {"awap": "visits_quality_daily", "offline": "visits_observer_offline"}
DAYS = {"2026-12-20": "lab05-d20", "2026-12-21": "lab05-d21", "2026-12-22": "lab05-d22",
        "2026-12-23": "lab05-d23", "2026-12-24": "lab05-d24"}


def load(name: str) -> dict:
    return json.loads((RUNS / f"{name}.json").read_text(encoding="utf-8"))


def truth(run: str, name: str = "summary.json"):
    body = s3_client(Connections()).get_object(Bucket="truth", Key=f"runs/{run}/{name}")["Body"].read()
    return json.loads(body) if name.endswith(".json") else [json.loads(x) for x in body.splitlines() if x]


def topic_messages(topic: str) -> int:
    r = subprocess.run([*DC, "exec", "-T", "redpanda", "rpk", "topic", "describe", topic, "-p"],
                       capture_output=True, text=True, env=ENV)
    return sum(int(line.split()[-1]) for line in r.stdout.splitlines() if re.match(r"^\d+\s", line))


def dag_runs(name: str) -> None:
    dag, out = DAGS[name], []
    for run in sorted(af.runs(dag), key=lambda r: r["dag_run_id"]):
        tasks = {t["task_id"]: t["state"] for t in af.tasks(dag, run["dag_run_id"])}
        results = {}
        for task, state in tasks.items():
            if state == "success":
                line = af.xcom(dag, run["dag_run_id"], task)
                results[task] = json.loads(line.split("RESULT ", 1)[1]) if line and "RESULT " in str(line) else None
        out.append({"run_id": run["dag_run_id"], "date": (run.get("conf") or {}).get("date"), "state": run["state"],
                    "tasks": tasks, "results": results})
    (RUNS / f"{name}.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    for r in out:
        print(name, r["run_id"], r["state"], r["tasks"])


def producer() -> None:
    s = truth("lab05-validate")
    print(json.dumps({"records": s["records"], "malformed": s["defects"].get("malformed", 0),
                      "validation": s["validation"], "send_s": s.get("send_s"),
                      "topic_messages": topic_messages("lab05_visits")}, ensure_ascii=False, indent=2))


def check(c: list, name: str, ok: bool, detail) -> None:
    c.append({"check": name, "ok": bool(ok), "detail": detail})


def collect_all() -> None:  # noqa: PLR0915
    c: list = []
    st, awap, off = load("state"), load("awap"), load("offline")
    by_day = {r["date"]: r for r in awap}
    audits = {(a["date"], a["stage"]): a["details"] for a in st["audits"]}
    gold = st["gold_partitions"]

    # ---- AWAP
    truth_days = {}
    for day, run in DAYS.items():
        rec = truth(run, "defects.jsonl")
        truth_days[day] = {"malformed": sum(1 for r in rec if "malformed" in r["defects"]
                                            and r["arrival_time"].startswith(day)),
                           "orphans": sum(1 for r in rec if "orphan_article" in r["defects"]
                                          and r["arrival_time"].startswith(day)),
                           "records": truth(run)["records"]}
    exp = {"2026-12-20": "success", "2026-12-21": "audit_input", "2026-12-22": "audit_output",
           "2026-12-23": "audit_output", "2026-12-24": "success"}
    states = {d: (r["state"], next((t for t, s in r["tasks"].items() if s == "failed"), None))
              for d, r in by_day.items()}
    check(c, "AWAP: хорошие дни опубликованы, дни с дефектами остановлены на нужном аудите",
          all((states[d][0] == "success") if v == "success" else (states[d] == ("failed", v)) for d, v in exp.items()),
          states)
    check(c, "AWAP: в витрине только проверенные дни",
          sorted(gold) == ["2026-12-17", "2026-12-18", "2026-12-20", "2026-12-24"], gold)
    a21 = audits[("2026-12-21", "input")]
    check(c, "Аудит входа: битых строк = журнал генератора (день 21)",
          a21["invalid_lines"] == truth_days["2026-12-21"]["malformed"] and not a21["passed"],
          {"invalid_lines": a21["invalid_lines"], "truth": truth_days["2026-12-21"]["malformed"],
           "invalid_pct": a21["invalid_pct"]})
    check(c, "Аудит входа: хорошие дни проходят",
          all(audits[(d, "input")]["passed"] for d in ("2026-12-20", "2026-12-22", "2026-12-23", "2026-12-24")),
          {d: audits[(d, "input")]["invalid_pct"] for d in ("2026-12-20", "2026-12-22", "2026-12-23", "2026-12-24")})
    a22, a23 = audits[("2026-12-22", "output")], audits[("2026-12-23", "output")]
    check(c, "Аудит результата: провал объёма (день 22)", not a22["passed"] and a22["ratio"] < 0.5,
          {k: a22[k] for k in ("rows", "reference_rows", "ratio")})
    check(c, "Аудит результата: висячие ссылки = журнал генератора (день 23)",
          not a23["passed"] and a23["no_article"] == truth_days["2026-12-23"]["orphans"],
          {"no_article": a23["no_article"], "truth": truth_days["2026-12-23"]["orphans"], "pct": a23["no_article_pct"]})
    pub = {d: by_day[d]["results"].get("publish", {}) for d in ("2026-12-20", "2026-12-24")}
    check(c, "Публикация: строк в витрине = строк в staging = строк на входе",
          all(gold[d] == st["staging_partitions"][d] == audits[(d, "input")]["lines"] for d in pub),
          {d: [gold[d], st["staging_partitions"][d], audits[(d, "input")]["lines"]] for d in pub})
    online = {o["date"]: o["profile"]["rows"] for o in st["observations"] if o["observer"] == "online"}
    check(c, "Online Observer: наблюдение записано для всех 5 дней, и для упавших тоже",
          sorted(online) == sorted(DAYS) and online["2026-12-21"] == 0 and online["2026-12-22"] > 0, online)

    # ---- Constraints Enforcer
    add, rep, vio = load("constraints_add"), load("constraints_add_repeat"), load("constraints_violate")
    check(c, "Constraints Enforcer: 7 ограничений CHECK, повтор ничего не добавляет",
          len(add["constraints"]) == 7 and rep["added_checks"] == [] and rep["version"] == add["version"],
          {"checks": add["constraints"], "version": [add["version"], rep["version"]]})
    check(c, "Constraints Enforcer: каждый пакет с одной плохой строкой отклонён целиком",
          len(vio["attempts"]) == 7
          and all(a["outcome"] == "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES" and a["version_before"] == a["version_after"]
              and a["rows_before"] == a["rows_after"] for a in vio["attempts"]),
          [(a["constraint"], a["fired"], a["outcome"]) for a in vio["attempts"]])
    pv = load("producer_validate")
    check(c, "Constraints Enforcer у продюсера: отклонено = битых в журнале, в топике = отправлено",
          pv["validation"]["rejected"] == pv["malformed"] and pv["topic_messages"] == pv["validation"]["sent"],
          {"rejected": pv["validation"]["rejected"], "malformed": pv["malformed"],
           "sent": pv["validation"]["sent"], "topic": pv["topic_messages"]})

    # ---- Schema Compatibility Enforcer
    sr = load("schema_registry")
    want = {"v2_add_optional": [True, True, True], "add_required": [False, True, False],
            "drop_field": [True, False, False], "v3_rename_type": [False, False, False]}
    got = {k: [v["BACKWARD"], v["FORWARD"], v["FULL"]] for k, v in sr["matrix"].items()}
    check(c, "Реестр схем: матрица совместимости как в таблице 9.1", got == want, got)
    check(c, "Реестр схем: v3 отклонена с 409, версий осталось две",
          [f["http"] for f in sr["flow"]] == [200, 200, 409] and sr["versions"] == [1, 2],
          [(f["schema"], f["http"]) for f in sr["flow"]])
    sd = {x["case"]: x["outcome"] for x in load("schema_delta")["cases"]}
    check(c, "Delta: лишняя колонка, смена типа и переименование отклонены; mergeSchema и пропуск колонки — нет",
          sd == {"extra_column": "отклонено", "extra_with_merge": "записано", "type_change": "отклонено",
                 "rename": "отклонено", "missing_column": "записано"}, sd)

    # ---- Offline Observer
    o1, o2 = (r["results"]["observe_offline"] for r in sorted(off, key=lambda r: r["run_id"]))
    publishes = [o for o in o1["observations"] if o["profile"].get("user_metadata")
                 and '"audited": true' in o["profile"]["user_metadata"]]
    check(c, "Offline Observer: первый запуск видит все коммиты витрины, второй — ни одного",
          o1["commits"] == len(st["gold_history"]) and o2["commits"] == 0
          and o2["from_version"] == o1["to_version"] + 1,
          {"first": [o1["from_version"], o1["to_version"], o1["commits"]], "second": o2["commits"]})
    # история витрины переживает сброс лабы, поэтому сверяется последняя публикация каждого дня
    last = {o["date"]: o for o in sorted(publishes, key=lambda o: o["version"])}
    runs = {d: json.loads(o["profile"]["user_metadata"])["run_id"] for d, o in last.items()}
    check(c, "Offline Observer: последняя публикация каждого дня найдена по userMetadata, строки = витрине",
          runs == {d: by_day[d]["run_id"] for d in pub}
          and all(o["profile"]["rows"] == gold[d] for d, o in last.items()),
          [(d, runs[d], o["profile"]["rows"], o["lag_s"]) for d, o in last.items()])

    out = {"truth_days": truth_days, "checks": c, "passed": sum(x["ok"] for x in c), "total": len(c)}
    (HERE / "results.json").write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    for x in c:
        print("OK  " if x["ok"] else "FAIL", x["check"])
    print(f"проверок пройдено: {out['passed']} из {out['total']}")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "all"
    if cmd == "has-run":
        try:
            sys.exit(0 if truth(sys.argv[2])["records"] > 0 else 1)
        except Exception:  # noqa: BLE001
            sys.exit(1)
    elif cmd == "dag-runs":
        dag_runs(sys.argv[2])
    elif cmd == "producer":
        producer()
    else:
        collect_all()
