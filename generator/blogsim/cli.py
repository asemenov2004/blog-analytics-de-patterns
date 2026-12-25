"""CLI генератора.

  blogsim bootstrap                         бакеты S3, топики, сидинг Postgres (идемпотентно)
  blogsim batch --start ... --hours 24      JSONL-файлы визитов по часам + _SUCCESS
  blogsim stream --minutes 10 --speed 1     визиты в Kafka в реальном времени
  blogsim oltp --ops 500 --per-second 5     поток изменений в Postgres
  blogsim provider [--no-event]             снимок справочника устройств + событие о публикации

Журнал дефектов (ground truth) - в бакет truth (или --out dir:<путь> для локального прогона).
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from datetime import UTC, datetime

from .ads import AdServer
from .config import Config, Connections, load_config
from .delivery import Delivery, Record
from .sim import TrafficModel
from .sinks import DirStorage, KafkaSink, PartitionedSink, S3Storage, TruthLog
from .validate import validate


def s3_client(conn: Connections):
    import boto3
    from botocore.config import Config as BotoConfig

    return boto3.client("s3", endpoint_url=conn.s3_endpoint, aws_access_key_id=conn.s3_access_key,
                        aws_secret_access_key=conn.s3_secret_key, region_name="us-east-1",
                        config=BotoConfig(s3={"addressing_style": "path"}))


def storages(out: str, cfg: Config, conn: Connections, run_id: str):
    """(хранилище данных, хранилище truth) для --out s3 | dir:<путь>."""
    if out == "s3":
        client = s3_client(conn)
        return S3Storage(client, cfg.storage.landing_bucket), S3Storage(client, cfg.storage.truth_bucket)
    if out.startswith("dir:"):
        root = out[4:]
        return DirStorage(f"{root}/landing"), DirStorage(f"{root}/truth")
    raise SystemExit(f"--out: ожидается s3 или dir:<путь>, получено {out!r}")


def parse_ts(s: str) -> float:
    dt = datetime.fromisoformat(s)
    return (dt if dt.tzinfo else dt.replace(tzinfo=UTC)).timestamp()


def default_run_id(mode: str) -> str:
    return f"{mode}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"


# ------------------------------------------------------------------ команды
def cmd_bootstrap(cfg: Config, conn: Connections, args) -> dict:
    result: dict = {}
    if not args.skip_s3:
        client = s3_client(conn)
        existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
        st = cfg.storage
        wanted = [st.landing_bucket, st.truth_bucket, st.lake_bucket, st.staging_bucket]
        for b in wanted:
            if b not in existing:
                client.create_bucket(Bucket=b)
        result["buckets"] = wanted
    if not args.skip_kafka:
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": conn.kafka_bootstrap})
        st = cfg.storage
        wanted_topics = {st.visits_topic: st.visits_partitions, st.staging_visits_topic: st.visits_partitions,
                         st.provider_topic: 1, st.provider_dlq_topic: 1}
        existing_topics = admin.list_topics(timeout=15).topics
        new = [NewTopic(t, n, 1) for t, n in wanted_topics.items() if t not in existing_topics]
        for fut in (admin.create_topics(new).values() if new else []):
            fut.result(timeout=30)
        result["topics"] = list(wanted_topics)
    if not args.skip_pg:
        import psycopg

        from .oltp import seed

        with psycopg.connect(conn.pg_dsn) as pg:
            result["postgres"] = seed(pg, cfg)
    return result


def run_batch(cfg: Config, start: float, hours: float, data, truth_storage, run_id: str) -> dict:
    end = start + hours * 3600
    model = TrafficModel(cfg, start, random.Random(cfg.seed))
    delivery = Delivery(cfg, model, random.Random(cfg.seed + 1))
    truth = TruthLog(truth_storage, run_id, {"mode": "batch", "start": start, "hours": hours, "seed": cfg.seed})
    sink = PartitionedSink(data, "visits", cfg.defects.missing_success_pct, random.Random(cfg.seed + 2), truth)
    for rec in delivery.records(end, drain=True):
        sink.write(rec)
        truth.add(rec)
    sink.close()
    summary = truth.close()
    summary["partitions"] = len(sink.partitions)
    return summary


def cmd_batch(cfg: Config, conn: Connections, args) -> dict:
    run_id = args.run_id or default_run_id("batch")
    data, truth = storages(args.out, cfg, conn, run_id)
    summary = run_batch(cfg, parse_ts(args.start), args.hours, data, truth, run_id)
    summary["data"], summary["truth"] = str(data), str(truth)
    return summary


def cmd_stream(cfg: Config, conn: Connections, args) -> dict:
    from confluent_kafka import Producer

    run_id = args.run_id or default_run_id("stream")
    _, truth_storage = storages(args.out, cfg, conn, run_id)
    wall0 = time.time()
    # модельное время может начинаться в прошлом: тогда события «из прошлого» идут в темпе --speed
    start = parse_ts(args.start) if args.start else wall0
    end = start + args.minutes * 60 * args.speed  # в «симулированных» секундах
    model = TrafficModel(cfg, start, random.Random(cfg.seed))
    delivery = Delivery(cfg, model, random.Random(cfg.seed + 1))
    truth = TruthLog(truth_storage, run_id, {"mode": "stream", "start": start, "speed": args.speed,
                                             "minutes": args.minutes, "seed": cfg.seed,
                                             "topic": cfg.storage.visits_topic})
    producer = Producer({"bootstrap.servers": conn.kafka_bootstrap, "linger.ms": 50})
    sink = KafkaSink(producer, cfg.storage.visits_topic)
    # второй поток (лаба 4): показы рекламы после части просмотров, доставка с отставанием
    ads = AdServer(cfg) if cfg.ads.share_pct > 0 else None
    ads_sink = KafkaSink(producer, cfg.ads.topic) if ads else None

    def pace(arrival: float) -> None:
        wait = wall0 + (arrival - start) / args.speed - time.time()
        if wait > 0:
            time.sleep(wait)

    def flush_ads(until: float | None) -> None:
        for imp in ads.due(until):
            pace(imp.arrival)
            ads_sink.write(Record(0, imp.arrival, imp.arrival, imp.key, imp.value, None, 0, (), {}))

    rejected: dict[str, int] = {}
    t_send = time.perf_counter()
    try:
        for rec in delivery.records(end, drain=False):
            if ads:
                flush_ads(rec.arrival)
            pace(rec.arrival)
            if args.validate and (rule := validate(rec.value)):  # лаба 5: контракт проверяется до отправки
                rejected[rule] = rejected.get(rule, 0) + 1
            else:
                sink.write(rec)
            truth.add(rec)
            if ads:
                ads.on_visit(rec)
            if args.limit and truth.records >= args.limit:  # замеры: ровно N доставок
                break
        if ads:
            flush_ads(None)  # показы к уже доставленным визитам
    except KeyboardInterrupt:
        print("остановлено, сохраняю журнал", file=sys.stderr)
    finally:
        sink.close()
    send_s = round(time.perf_counter() - t_send, 3)
    summary = truth.close()
    summary["send_s"] = send_s
    if args.validate:
        summary["validation"] = {"rejected": sum(rejected.values()), "by_rule": rejected,
                                 "sent": summary["records"] - sum(rejected.values())}
    if ads:
        truth_storage.put(f"runs/{run_id}/ads.jsonl", b"\n".join(ads.truth) + b"\n")
        summary["ads"] = {"topic": cfg.ads.topic, "impressions": len(ads.truth)}
    truth_storage.put(f"runs/{run_id}/summary.json", json.dumps(summary, ensure_ascii=False, indent=2).encode())
    return summary


def cmd_oltp(cfg: Config, conn: Connections, args) -> dict:
    import psycopg

    from .oltp import Mutator

    run_id = args.run_id or default_run_id("oltp")
    _, truth_storage = storages(args.out, cfg, conn, run_id)
    log: list[bytes] = []
    with psycopg.connect(conn.pg_dsn) as pg:
        counts = Mutator(pg, cfg, random.Random(args.seed if args.seed is not None else time.time_ns())) \
            .run(args.ops, args.per_second, log)
    truth_storage.put(f"runs/{run_id}/oltp_ops.jsonl", b"\n".join(log) + b"\n")
    summary = {"run_id": run_id, "mode": "oltp", "ops": counts}
    truth_storage.put(f"runs/{run_id}/summary.json", json.dumps(summary, ensure_ascii=False, indent=2).encode())
    return summary


def cmd_provider(cfg: Config, conn: Connections, args) -> dict:
    from confluent_kafka import Producer

    from .provider import publish

    client = s3_client(conn)
    producer = None if args.no_event else Producer({"bootstrap.servers": conn.kafka_bootstrap})
    rng = random.Random(args.seed if args.seed is not None else time.time_ns())
    return publish(cfg, S3Storage(client, cfg.storage.landing_bucket), producer, rng, not args.no_event)


# ------------------------------------------------------------------ разбор аргументов
def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", action="append", default=[], help="YAML поверх defaults (можно несколько)")
    common.add_argument("--set", action="append", default=[], metavar="KEY=VALUE",
                        help="точечная правка, напр. defects.duplicates_pct=5")
    common.add_argument("--run-id", help="идентификатор прогона (по умолчанию <режим>-<время>)")
    common.add_argument("--out", default="s3", help="s3 (по умолчанию) или dir:<путь>")

    p = argparse.ArgumentParser(prog="blogsim", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    b = sub.add_parser("bootstrap", parents=[common], help="бакеты, топики, сидинг Postgres")
    b.add_argument("--skip-s3", action="store_true")
    b.add_argument("--skip-kafka", action="store_true")
    b.add_argument("--skip-pg", action="store_true")
    b.set_defaults(func=cmd_bootstrap)

    bt = sub.add_parser("batch", parents=[common], help="файлы визитов за период")
    bt.add_argument("--start", required=True, help="начало, ISO 8601 (UTC по умолчанию)")
    bt.add_argument("--hours", type=float, default=24)
    bt.set_defaults(func=cmd_batch)

    st = sub.add_parser("stream", parents=[common], help="визиты в Kafka в реальном времени")
    st.add_argument("--minutes", type=float, default=10, help="длительность по часам стены")
    st.add_argument("--speed", type=float, default=1.0, help="ускорение модельного времени")
    st.add_argument("--start", help="начало модельного времени, ISO 8601 (по умолчанию — сейчас)")
    st.add_argument("--limit", type=int, help="остановиться после N доставленных сообщений")
    st.add_argument("--validate", action="store_true", help="проверять контракт визита до отправки (лаба 5)")
    st.set_defaults(func=cmd_stream)

    ol = sub.add_parser("oltp", parents=[common], help="поток изменений в Postgres")
    ol.add_argument("--ops", type=int, default=500)
    ol.add_argument("--per-second", type=float, default=5)
    ol.add_argument("--seed", type=int, help="seed изменений (по умолчанию случайный)")
    ol.set_defaults(func=cmd_oltp)

    pr = sub.add_parser("provider", parents=[common], help="снимок справочника устройств + событие")
    pr.add_argument("--no-event", action="store_true", help="только файл, без события в топик")
    pr.add_argument("--seed", type=int, help="seed изменений снимка (по умолчанию случайный)")
    pr.set_defaults(func=cmd_provider)
    return p


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    cfg = load_config(args.config, args.set)
    result = args.func(cfg, Connections(), args)
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
