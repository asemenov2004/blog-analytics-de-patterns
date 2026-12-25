"""Показы рекламы: второй поток для Dynamic Joiner (лаба 4, гл. 5, пример 5.5).

После части просмотров страницы (page_view) рекламный сервер показывает объявление на той же
статье тому же пользователю: display_time = event_time + [0, max_display_delay_s]. Поток показов
отстаёт от потока визитов: arrival = display_time + [0, lag_max_s]. Показы отдаются в порядке arrival.

Ground truth: для каждого показа известен визит, к которому он относится (ads.jsonl в бакете truth).
"""
from __future__ import annotations

import heapq
import json
import random
import uuid
from collections.abc import Iterator
from dataclasses import dataclass

from .config import Config
from .delivery import Record, iso

SKIP = {"malformed", "duplicate", "bot"}


@dataclass(slots=True)
class Impression:
    arrival: float
    key: bytes
    value: bytes
    impression_id: str
    visit_event_id: str


class AdServer:
    def __init__(self, cfg: Config, rng: random.Random | None = None):
        self.cfg = cfg.ads
        self.rng = rng or random.Random(cfg.seed + 101)
        self.heap: list[tuple[float, int, Impression]] = []
        self.n = 0
        self.truth: list[bytes] = []

    def on_visit(self, rec: Record) -> None:
        """Решить, будет ли показ после этого визита, и поставить его в очередь доставки."""
        if SKIP & set(rec.defects) or self.rng.random() * 100 >= self.cfg.share_pct:
            return
        p = json.loads(rec.value)
        if p.get("event_type") != "page_view" or "article_id" not in p:
            return
        display = rec.event_time + self.rng.uniform(0, self.cfg.max_display_delay_s)
        arrival = display + self.rng.uniform(0, self.cfg.lag_max_s)
        imp_id = str(uuid.UUID(int=self.rng.getrandbits(128), version=4))
        value = json.dumps({"impression_id": imp_id, "ad_id": self.rng.randint(1, self.cfg.ads),
                            "user_id": p["user_id"], "article_id": p["article_id"],
                            "display_time": iso(display)}, separators=(",", ":")).encode()
        self.n += 1
        heapq.heappush(self.heap, (arrival, self.n, Impression(arrival, rec.key, value, imp_id, rec.event_id)))

    def due(self, until: float | None) -> Iterator[Impression]:
        """Показы с arrival <= until (None - все оставшиеся)."""
        while self.heap and (until is None or self.heap[0][0] <= until):
            imp = heapq.heappop(self.heap)[2]
            self.truth.append(json.dumps({"impression_id": imp.impression_id,
                                          "event_id": imp.visit_event_id}).encode())
            yield imp
