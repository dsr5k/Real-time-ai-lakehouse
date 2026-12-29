"""Benchmark producer enqueue to published snapshot using a dedicated empty topic."""

import json
import os
from pathlib import Path
import subprocess
import time
from datetime import datetime, timezone
from confluent_kafka import Producer
from ingestion.producers.rides import BROKER, TOPIC, publish


def run() -> None:
    root = Path(os.environ["LAKE"])
    if root.exists() or not TOPIC.startswith("bench-"):
        raise ValueError("Benchmark needs an isolated lake and topic")
    publish([])
    count = int(os.getenv("ROWS", "1000000"))
    producer = Producer(
        {"bootstrap.servers": BROKER, "compression.type": "lz4", "linger.ms": 10}
    )
    errors: list[str] = []

    def delivery(error: object, message: object) -> None:
        if error:
            errors.append(str(error))

    sent = []
    start = time.monotonic()
    for i in range(count):
        if i % 1000 == 0:
            stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            producer.poll(0)
        row = dict(
            ride_id=str(i),
            city=("Delhi", "Mumbai", "Pune")[i % 3],
            event_time=stamp,
            status="completed",
            fare_cents=1000,
            duration_min=15,
        )
        payload = json.dumps(row)
        while True:
            try:
                producer.produce(TOPIC, payload, key=str(i), callback=delivery)
                break
            except BufferError:
                producer.poll(0.1)
        sent.append(time.monotonic())
    if producer.flush(120) or errors:
        raise RuntimeError("Delivery failure")
    subprocess.run(["make", "refresh"], check=True)
    finished = time.monotonic()
    snapshot = json.loads((root / "metrics.json").read_text())
    assert snapshot["demand"] == count
    assert sum(row["revenue_cents"] for row in snapshot["cities"]) == 1000 * count
    assert snapshot["pipeline"]["bronze"] == count
    print(
        json.dumps(
            dict(
                rows=count,
                seconds=finished - start,
                rows_per_sec=count / (finished - start),
                p50_sec=finished - sent[count // 2],
                p95_sec=finished - sent[count // 20],
                files={
                    layer: len(list((root / layer).rglob("*.parquet")))
                    for layer in ("bronze", "silver", "gold")
                },
                topic=TOPIC,
            )
        )
    )


if __name__ == "__main__":
    run()
