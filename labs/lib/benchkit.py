"""Общее для замеров лаб: запуск задания в отдельном контейнере и пик его памяти по docker stats."""
from __future__ import annotations

import json
import os
import re
import subprocess
import threading
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DC = ["docker", "compose", "-f", str(ROOT / "docker/compose.yml")]
ENV = {**os.environ, "MSYS_NO_PATHCONV": "1"}
UNITS = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "kB": 1e3, "MB": 1e6, "GB": 1e9}


def parse_mem(s: str) -> int:
    m = re.match(r"([0-9.]+)\s*([A-Za-z]+)", s.strip())
    return int(float(m.group(1)) * UNITS[m.group(2)]) if m else 0


class MemSampler(threading.Thread):
    """Пик памяти контейнера по docker stats (опрос примерно раз в секунду)."""

    def __init__(self, name: str):
        super().__init__(daemon=True)
        self.name, self.peak, self.samples, self.stop = name, 0, 0, threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            r = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", self.name],
                               capture_output=True, text=True)
            if r.returncode == 0 and r.stdout.strip():
                self.peak = max(self.peak, parse_mem(r.stdout.split("/")[0]))
                self.samples += 1
            else:
                time.sleep(0.3)


def container(service: str, *cmd: str, prefix: str = "bench") -> tuple[str, int, float]:
    """Запустить сервис compose с командой; вернуть (stdout, пик памяти, секунды)."""
    name = f"{prefix}-{uuid.uuid4().hex[:8]}"
    sampler = MemSampler(name)
    sampler.start()
    t0 = time.perf_counter()
    r = subprocess.run([*DC, "run", "--rm", "-q", "--name", name, service, *cmd],
                       capture_output=True, text=True, encoding="utf-8", env=ENV)
    seconds = time.perf_counter() - t0
    sampler.stop.set()
    sampler.join()
    if r.returncode:
        raise RuntimeError(r.stdout[-3000:] + r.stderr[-3000:])
    return r.stdout, sampler.peak, round(seconds, 3)


def spark(script: str, *args: str) -> dict:
    out, peak, _ = container("spark", "spark-submit", f"/opt/pipelines/spark/{script}", *args)
    line = [x for x in out.splitlines() if x.startswith("RESULT ")]
    if not line:
        raise RuntimeError(out[-3000:])
    return {**json.loads(line[-1][len("RESULT "):]), "peak_mem_bytes": peak}
