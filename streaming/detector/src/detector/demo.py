"""Run the real historical detector replay and render its local HTML demo."""

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path
from uuid import uuid4

from cryptoguard_common.config import load_config
from cryptoguard_common.contracts import validate
from cryptoguard_common.timeutil import now_us
from detector.historical_data import (
    CATALOG,
    MINUTE_US,
    ReplayEvent,
    atomic_write,
    check_budget,
    event_catalog,
    load_historical_data,
)
from detector.offline_replay import replay_records
from detector.outputs import kafka_outputs
from detector.source import baseline_redis_url, kafka_source_options

DEMO_DIR = Path(__file__).resolve().parents[2] / "demo"
TEMPLATE = DEMO_DIR / "index.html"


def topic_offsets(consumer, topics):
    from confluent_kafka import TopicPartition

    offsets = {}
    for topic in topics:
        metadata = consumer.list_topics(topic=topic, timeout=8).topics[topic]
        if metadata.error is not None:
            raise RuntimeError(f"Kafka topic {topic}: {metadata.error}")
        for partition in metadata.partitions:
            key = (topic, partition)
            offsets[key] = consumer.get_watermark_offsets(TopicPartition(*key), timeout=8)[1]
    return offsets


def _ranges(before, after):
    return [
        {"topic": key[0], "partition": key[1], "start": before[key], "end_exclusive": offset}
        for key, offset in sorted(after.items())
    ]


def _publish(producer, topic: str, trades: list[dict], run_id: str, speed: float) -> float:
    errors = []

    def delivered(error, message):
        if error is not None:
            errors.append(str(error))

    first_ts = trades[0]["event_ts_us"]
    started = time.monotonic()
    for trade in trades:
        record = trade | {"replay_run_id": run_id, "ingest_ts_us": now_us()}
        validate(record, "canonical_trade.v1")
        if speed:
            target = started + (trade["event_ts_us"] - first_ts) / 1_000_000 / speed
            time.sleep(max(0.0, target - time.monotonic()))
        producer.produce(
            topic, key=trade["symbol"].encode(), value=json.dumps(record), on_delivery=delivered
        )
        producer.poll(0)
    if producer.flush(30) or errors:
        raise RuntimeError(f"Kafka replay publish failed: {errors[:3]}")
    return time.monotonic() - started


def _read(consumer, before, after, run_id, contracts):
    from confluent_kafka import KafkaError, TopicPartition

    ends = {key: end for key, end in after.items() if end > before[key]}
    consumer.assign([TopicPartition(*key, before[key]) for key in ends])
    rows = {topic: [] for topic in contracts}
    deadline = time.monotonic() + 40
    while ends and time.monotonic() < deadline:
        message = consumer.poll(0.25)
        if message is None:
            continue
        key = (message.topic(), message.partition())
        if key not in ends:
            continue
        error, offset = message.error(), message.offset()
        if error and error.code() != KafkaError._PARTITION_EOF:
            raise RuntimeError(str(error))
        end = ends[key]
        if not error and offset < end:
            record = json.loads(message.value())
            if record.get("replay_run_id") == run_id:
                schema, key_field = contracts[key[0]]
                validate(record, schema)
                if message.key() != record[key_field].encode():
                    raise ValueError(f"Invalid Kafka output key at {key}/{offset}")
                rows[key[0]].append(
                    {"topic": key[0], "partition": key[1], "offset": offset, "record": record}
                )
        if offset + (0 if error else 1) >= end:
            del ends[key]
    if ends:
        raise TimeoutError(f"Kafka output was not fully read: {ends}")
    return rows


def equivalence_key(records: list[dict], *, offline: bool = False) -> list[str]:
    """Preserve multiplicity and business fields, including case IDs and reasons."""
    volatile = {"replay_run_id", "computed_at_ts_us", "detected_at_ts_us", "alert_id"}
    keys = []
    for row in records:
        record = {k: v for k, v in row["record"].items() if k not in volatile}
        # The demo seeds Redis with precisely the snapshots used by offline_replay.
        # Only translate the expected source. Never mask a fallback to EMA.
        if offline and record.get("evidence", {}).get("baseline_source") == "snapshot":
            record["evidence"] = record["evidence"] | {"baseline_source": "redis"}
        keys.append(json.dumps(record, sort_keys=True, allow_nan=False))
    return sorted(keys)


def compare_replays(reference: dict, paced: dict, fast: dict) -> tuple[dict, dict, dict]:
    """Compare the complete Kafka outputs before restricting the plots to ±30 minutes."""
    between_runs, paced_vs_python, fast_vs_python = {}, {}, {}
    for kind in ("features", "alerts"):
        expected = equivalence_key(reference[kind], offline=True)
        first = equivalence_key(paced[kind])
        second = equivalence_key(fast[kind])
        between_runs[kind] = first == second
        paced_vs_python[kind] = first == expected
        fast_vs_python[kind] = second == expected
    return between_runs, paced_vs_python, fast_vs_python


def _seed_baselines(redis_url: str, snapshots: dict) -> None:
    from redis import Redis

    with Redis.from_url(redis_url) as redis:
        for key, snapshot in snapshots.items():
            if not redis.set(key, json.dumps(snapshot), nx=True, ex=3600):
                previous = redis.get(key)
                if previous is None or json.loads(previous) != snapshot:
                    raise RuntimeError(f"Demo baseline differs from existing Redis key {key}")


def _run_id(data: dict) -> str:
    return f"det01-{data['trades'][0]['symbol'].lower()}-{uuid4().hex[:12]}"


def _run_once(config: dict, data: dict, speed: float) -> tuple[dict, dict]:
    from confluent_kafka import Consumer, Producer

    source = kafka_source_options(config, "replay")
    outputs = kafka_outputs(config, "replay")
    input_topic = source["topic"]
    trades = data["trades"]
    features, alerts = outputs["features"], outputs["alerts"]
    contracts = {
        features.topic: ("symbol_features_1m.v1", features.key_field),
        alerts.topic: ("alert.v1", alerts.key_field),
    }
    run_id = _run_id(data)
    settings = {"bootstrap.servers": source["properties.bootstrap.servers"]}
    producer = Producer(settings)
    consumer = Consumer(
        settings
        | {
            "group.id": f"demo-reader-{run_id}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
        }
    )
    try:
        redis_url = baseline_redis_url(config, "replay")
        _seed_baselines(redis_url, data["snapshots"])
        before = topic_offsets(consumer, (input_topic, *contracts))
        print(f"{run_id} publishing {len(trades)} trades at speed {speed:g}", flush=True)
        send_seconds = _publish(producer, input_topic, trades, run_id, speed)
        started = time.monotonic()
        subprocess.run(
            [sys.executable, "-m", "detector.job", "--mode", "replay", "--replay-run-id", run_id],
            env=os.environ | {"CG_PROFILE": "local", "CG_REDIS__REPLAY_URL": redis_url},
            check=True,
            timeout=240,
        )
        flink_seconds = time.monotonic() - started
        after = topic_offsets(consumer, (input_topic, *contracts))
        rows = _read(
            consumer,
            {key: offset for key, offset in before.items() if key[0] in contracts},
            {key: offset for key, offset in after.items() if key[0] in contracts},
            run_id,
            contracts,
        )
    finally:
        consumer.close()
    records = {"features": rows[features.topic], "alerts": rows[alerts.topic]}
    return {
        "run_id": run_id,
        "speed": speed,
        "trades": len(trades),
        "features": len(records["features"]),
        "alerts": len(records["alerts"]),
        "alert_rows": records["alerts"],
        "send_seconds": round(send_seconds, 3),
        "flink_seconds": round(flink_seconds, 3),
        "offsets": _ranges(before, after),
    }, records


def event_report(
    config: dict,
    event: ReplayEvent,
    data: dict,
    paced_speed: float,
    engine: str,
) -> dict:
    from cg_ml.evaluation.metrics import PumpEvent, evaluate, precision_at_k

    if engine == "python":
        run_id = _run_id(data)
        records = replay_records(data, config["detector"], run_id)
        runs = [
            {
                "run_id": run_id,
                "trades": len(data["trades"]),
                "features": len(records["features"]),
                "alerts": len(records["alerts"]),
            }
        ]
        parity = None
    else:
        reference = replay_records(data, config["detector"], _run_id(data))
        paced, original = _run_once(config, data, paced_speed)
        fast, records = _run_once(config, data, 0)
        runs = [paced, fast]
        parity, paced["python_parity"], fast["python_parity"] = compare_replays(
            reference, original, records
        )
    label = PumpEvent(
        f"{event.symbol}:binance:{data['label_ts_us']}",
        event.symbol,
        "binance",
        data["label_ts_us"],
    )
    alerts = [row["record"] for row in records["alerts"] if row["record"]["exchange"] == "binance"]
    days = len(data["trade_counts"]) - 1  # exclude the baseline-only day
    metrics = evaluate(alerts, [label], days_covered=days)
    smoke = evaluate(alerts, [label], days_covered=days, before_minutes=30)
    control_start = event.center(event.control_day)
    ranked = min(5, metrics.n_alerts)
    featured = [
        row["record"]
        for row in records["features"]
        if any(
            abs(row["record"]["window_start_ts_us"] - center) <= 30 * MINUTE_US
            for center in (data["label_ts_us"], control_start)
        )
    ]
    hour = int(event.hour_utc.split(":")[0])
    return {
        "event_id": label.event_id,
        "role": event.role,
        "engine": engine,
        "generated_at_ts_us": now_us(),
        "symbol": event.symbol,
        "event_day": str(event.event_day),
        "control_day": str(event.control_day),
        "baseline_day": str(event.baseline_day),
        "label_ts_us": data["label_ts_us"],
        "label_times": data["label_times"],
        "control_ts_us": control_start,
        "source_files": data["sources"],
        "trade_counts": data["trade_counts"],
        "runs": runs,
        "parity": parity,
        "smoke_pass": smoke.detected_events == 1,
        "rules": {key: config["detector"][key] for key in ("pump_rule", "dump_rule")},
        "baseline": data["snapshots"].get(f"baseline:{event.symbol}:binance:{hour}"),
        "features": sorted(featured, key=lambda row: row["window_start_ts_us"]),
        "alerts": sorted(records["alerts"], key=lambda row: row["record"]["window_start_ts_us"]),
        "evaluation": {
            "recall": metrics.recall,
            "days_covered": days,
            "precision": metrics.precision,
            "detected_events": metrics.detected_events,
            "events": metrics.n_events,
            "precision_at_5": precision_at_k(alerts, [label], 5),
            "ranked_alerts": ranked,
            "median_delay_s": metrics.median_delay_s,
            "false_alerts_per_day": metrics.false_alerts_per_day,
            "control_pump_alerts": sum(
                row["alert_type"] == "PUMP_SUSPECTED"
                and row["window_start_ts_us"] // (24 * 60 * MINUTE_US)
                == control_start // (24 * 60 * MINUTE_US)
                for row in alerts
            ),
        },
    }


def run_demo(
    cache: Path,
    output: Path,
    paced_speed: float,
    *,
    events: list[ReplayEvent],
    engine: str,
    cache_only: bool,
) -> list[dict]:
    config = load_config("local")
    budget = config["data_budget"]
    check_budget(events, budget)
    reports = []
    for event in events:
        data = load_historical_data(cache, budget, event, cache_only=cache_only)
        report = event_report(config, event, data, paced_speed, engine)
        for run in report["runs"]:
            summary = {k: v for k, v in run.items() if k != "alert_rows"}
            print(f"{event.symbol} {engine}: {summary}", flush=True)
        print(
            f"{event.symbol} smoke={report['smoke_pass']} "
            f"parity={report['parity']} evaluation={report['evaluation']}",
            flush=True,
        )
        reports.append(report)
    write_report(reports, output)
    return reports


def write_report(reports: list[dict], output: Path) -> None:
    """Retain the measured results for diagnosis even if a comparison fails."""
    payload = json.dumps(
        reports[0] if len(reports) == 1 else reports, ensure_ascii=False, allow_nan=False
    ).replace("<", r"\u003c")
    html = TEMPLATE.read_text(encoding="utf-8").replace("<!--REPLAY_DATA-->null", payload)
    atomic_write(output, html.encode("utf-8"))
    print(f"Demo written to {output}", flush=True)
    for report in reports:
        if report["role"] == "regression" and not report["smoke_pass"]:
            raise RuntimeError(f"{report['symbol']}: no pump within 30 minutes of the label")
        if report["parity"] is None:
            continue
        for run in report["runs"]:
            mismatches = [kind for kind, ok in run["python_parity"].items() if not ok]
            if mismatches:
                raise RuntimeError(f"{run['run_id']}: Python/Flink mismatch in {mismatches}")
        if not all(report["parity"].values()):
            raise RuntimeError(f"{report['symbol']}: Flink runs differ")


def serve(output: Path, port: int, run) -> None:
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    status = {"state": "idle"}
    lock = threading.Lock()

    def replay():
        try:
            run()
        except Exception:
            traceback.print_exc()
            result = "error"
        else:
            result = "done"
        with lock:
            status["state"] = result

    class Handler(BaseHTTPRequestHandler):
        def send(self, payload, content_type, code=200):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            if self.path == "/":
                self.send(
                    (output if output.is_file() else TEMPLATE).read_bytes(),
                    "text/html; charset=utf-8",
                )
            elif self.path == "/api/status":
                with lock:
                    body = json.dumps(status).encode()
                self.send(body, "application/json")
            else:
                self.send_error(404)

        def do_POST(self):
            if self.path != "/api/replay":
                self.send_error(404)
                return
            if self.headers.get("Origin") != f"http://127.0.0.1:{port}":
                self.send_error(403)
                return
            with lock:
                if status["state"] == "running":
                    self.send_error(409)
                    return
                status["state"] = "running"
            threading.Thread(target=replay, daemon=True).start()
            self.send(b'{"state":"running"}', "application/json", 202)

    with ThreadingHTTPServer(("127.0.0.1", port), Handler) as server:
        print(f"Detector replay demo: http://127.0.0.1:{port}", flush=True)
        server.serve_forever()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    catalog = event_catalog()
    parser.add_argument(
        "--event",
        choices=catalog,
        action="append",
        type=str.upper,
        help="Repeat to select multiple historical cases (default: GVT)",
    )
    parser.add_argument(
        "--engine",
        choices=("flink", "python"),
        default="flink",
        help="Use python to replay without Kafka, Redis or Flink",
    )
    parser.add_argument(
        "--cache-only", action="store_true", help="Forbid archive and label downloads"
    )
    parser.add_argument("--cache-dir", type=Path, default=Path.home() / ".cache" / "cg-historical")
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--paced-speed", type=float, default=3600)
    parser.add_argument("--serve", type=int, metavar="PORT")
    args = parser.parse_args(argv)
    if not 1 <= args.paced_speed < float("inf"):
        parser.error("--paced-speed must be finite and at least 1")
    if args.output is None:
        args.output = DEMO_DIR / (
            "replay-python.html" if args.engine == "python" else "replay-local.html"
        )
    events = [catalog[key] for key in args.event or ["GVT"]]
    try:
        check_budget(events, load_config("local")["data_budget"])
    except ValueError as exc:
        parser.error(str(exc))

    def run():
        return run_demo(
            args.cache_dir,
            args.output,
            args.paced_speed,
            events=events,
            engine=args.engine,
            cache_only=args.cache_only,
        )

    if args.output.resolve() in {TEMPLATE.resolve(), CATALOG.resolve()}:
        parser.error("--output must be separate from index.html and events.csv")
    if args.serve is not None:
        if not 1 <= args.serve <= 65535:
            parser.error("--serve PORT must be between 1 and 65535")
        serve(args.output, args.serve, run)
    else:
        run()


if __name__ == "__main__":
    main()
