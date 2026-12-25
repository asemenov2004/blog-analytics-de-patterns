"""Schema Compatibility Enforcer, внешний реестр (гл. 9, с. 320, таблица 9.1, примеры 9.9–9.13).

Схема визита в формате Avro регистрируется в Schema Registry Redpanda (localhost:18081). Изменения схемы -
те же, что у генератора и у реальных продюсеров:
  v2_add_optional   + device_type со значением по умолчанию (переход генератора на версию 2);
  add_required      + поле без значения по умолчанию;
  drop_field        − blog_id;
  v3_rename_type    article_id → content_id, event_time строкой → числом (версия 3 генератора).
1. Матрица: каждое изменение проверяется против v1 в режимах BACKWARD, FORWARD, FULL (POST /compatibility).
2. Сценарий продюсера: режим BACKWARD, регистрация v1 → v2 → v3. Реестр отвечает 409 на v3, версия не создаётся.
Результат - labs/lab-05-quality/runs/schema_registry.json.
"""
from __future__ import annotations

import copy
import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

URL = os.getenv("SCHEMA_REGISTRY", "http://localhost:18081")
SUBJECT = "lab05-visits-value"
CT = {"Content-Type": "application/vnd.schemaregistry.v1+json"}

V1 = {"type": "record", "name": "Visit", "namespace": "blog.visits", "fields": [
    {"name": "event_id", "type": "string"}, {"name": "event_time", "type": "string"},
    {"name": "user_id", "type": "long"}, {"name": "article_id", "type": "int"}, {"name": "blog_id", "type": "int"},
    {"name": "event_type", "type": "string"}, {"name": "ip", "type": "string"},
    {"name": "user_agent", "type": "string"}, {"name": "referrer", "type": ["null", "string"], "default": None},
    {"name": "schema_version", "type": "int"}]}


def changed(fn) -> dict:
    s = copy.deepcopy(V1)
    fn(s["fields"])
    return s


CHANGES = {
    "v2_add_optional": changed(
        lambda f: f.append({"name": "device_type", "type": ["null", "string"], "default": None})),
    "add_required": changed(lambda f: f.append({"name": "session_id", "type": "string"})),
    "drop_field": changed(lambda f: f.remove(next(x for x in f if x["name"] == "blog_id"))),
    "v3_rename_type": changed(lambda f: [x.update(name="content_id") for x in f if x["name"] == "article_id"]
                              and [x.update(type="long") for x in f if x["name"] == "event_time"]),
}


def req(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(URL + path, data=data, method=method, headers=CT)
    try:
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def schema_body(s: dict) -> dict:
    return {"schemaType": "AVRO", "schema": json.dumps(s)}


def reset() -> None:
    req("DELETE", f"/subjects/{SUBJECT}")
    req("DELETE", f"/subjects/{SUBJECT}?permanent=true")


def main() -> None:
    out_path = Path(__file__).resolve().parent / "runs" / "schema_registry.json"
    reset()
    # 1. матрица совместимости против v1
    req("POST", f"/subjects/{SUBJECT}/versions", schema_body(V1))
    matrix = {}
    for mode in ("BACKWARD", "FORWARD", "FULL"):
        req("PUT", f"/config/{SUBJECT}", {"compatibility": mode})
        for name, s in CHANGES.items():
            code, body = req("POST", f"/compatibility/subjects/{SUBJECT}/versions/latest?verbose=true", schema_body(s))
            matrix.setdefault(name, {})[mode] = body.get("is_compatible") if code == 200 else f"HTTP {code}"
    # 2. сценарий продюсера в режиме BACKWARD
    reset()
    req("PUT", f"/config/{SUBJECT}", {"compatibility": "BACKWARD"})
    flow = []
    for name, s in (("v1", V1), ("v2_add_optional", CHANGES["v2_add_optional"]),
                    ("v3_rename_type", CHANGES["v3_rename_type"])):
        code, body = req("POST", f"/subjects/{SUBJECT}/versions", schema_body(s))
        flow.append({"schema": name, "http": code, "id": body.get("id"),
                     "error_code": body.get("error_code"), "message": (body.get("message") or "")[:300]})
    code, versions = req("GET", f"/subjects/{SUBJECT}/versions")
    res = {"subject": SUBJECT, "matrix": matrix, "flow": flow, "versions": versions}
    out_path.parent.mkdir(exist_ok=True)
    out_path.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(res, ensure_ascii=False, indent=2))
    ok = flow[0]["http"] == 200 and flow[1]["http"] == 200 and flow[2]["http"] == 409 and versions == [1, 2]
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
