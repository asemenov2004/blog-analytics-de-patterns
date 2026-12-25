"""Constraints Enforcer на стороне продюсера (лаба 5, гл. 9, пример 9.7 с protovalidate).

Перед отправкой в Kafka сообщение проверяется по правилам контракта визита. Нарушение - запись не
отправляется, причина считается (`blogsim stream --validate`). Правила те же, что у ограничений витрины:
типы, обязательность и допустимые значения.
"""
from __future__ import annotations

import json
import re
from datetime import datetime

UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
EVENT_TYPES = {"page_view", "click"}


def _time_ok(v) -> bool:
    if isinstance(v, int) and not isinstance(v, bool):  # схема v3: эпоха в миллисекундах
        return v > 0
    if not isinstance(v, str):
        return False
    try:
        datetime.fromisoformat(v.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def validate(value: bytes) -> str | None:
    """None: сообщение годится, иначе имя нарушенного правила."""
    try:
        p = json.loads(value)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return "json"
    if not isinstance(p, dict):
        return "json"
    if not isinstance(p.get("event_id"), str) or not UUID.match(p["event_id"]):
        return "event_id"
    if "event_time" not in p or not _time_ok(p["event_time"]):
        return "event_time"
    uid = p.get("user_id")
    if not isinstance(uid, int) or isinstance(uid, bool) or uid <= 0:
        return "user_id"
    if p.get("event_type") not in EVENT_TYPES:
        return "event_type"
    art = p.get("article_id", p.get("content_id"))
    if not isinstance(art, int) or art <= 0:
        return "article_id"
    return None
