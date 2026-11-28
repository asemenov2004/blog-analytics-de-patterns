"""Снимок checkpoint стримингового задания: какие батчи начаты (offsets) и какие зафиксированы (commits).

Запускается сразу после принудительной остановки задания (Checkpointer). Если номер последнего
offsets больше номера последнего commits — батч был в работе и после рестарта выполнится заново.
python labs/lab-02-errors/checkpoint_state.py [--out path.json]
"""
import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "generator"))
os.environ.setdefault("S3_ENDPOINT", "http://localhost:18333")
os.environ.setdefault("S3_ACCESS_KEY", "blogdev")
os.environ.setdefault("S3_SECRET_KEY", "blogdev-secret")
from blogsim.cli import s3_client  # noqa: E402
from blogsim.config import Connections  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--prefix", default="errors/_checkpoint")
p.add_argument("--out", type=Path)
args = p.parse_args()

s3 = s3_client(Connections())


def batch_ids(kind: str) -> list[int]:
    ids = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="lake", Prefix=f"{args.prefix}/{kind}/"):
        for obj in page.get("Contents", []):
            name = obj["Key"].rsplit("/", 1)[-1]
            if name.isdigit():
                ids.append(int(name))
    return sorted(ids)


offsets, commits = batch_ids("offsets"), batch_ids("commits")
state = {"last_offsets_batch": offsets[-1] if offsets else None,
         "last_committed_batch": commits[-1] if commits else None,
         "in_flight": sorted(set(offsets) - set(commits))}
print(json.dumps(state, ensure_ascii=False))
if args.out:
    args.out.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
