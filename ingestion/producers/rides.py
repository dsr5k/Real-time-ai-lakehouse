from typing import Any, Iterator
import json
import os
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BROKER = os.getenv("BROKER", "127.0.0.1:9092")
TOPIC = os.getenv("TOPIC", "rides")


def events(prefix: str, count: int = 30) -> Iterator[dict[str, Any]]:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for i in range(count):
        cancelled = i % 5 == 0
        yield dict(
            ride_id=f"{prefix}-{i}",
            city=["Delhi", "Mumbai", "Pune"][i % 3],
            event_time=now,
            status="cancelled" if cancelled else "completed",
            fare_cents=0 if cancelled else 1000 + 50 * i,
            duration_min=0 if cancelled else 10 + i % 30,
        )


def publish(rows: list[dict[str, Any]]) -> None:
    config = {"bootstrap.servers": BROKER}
    admin = AdminClient(config)
    if TOPIC not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(TOPIC, 2, 1)])[TOPIC].result(timeout=20)
    producer = Producer({**config, "enable.idempotence": True})
    errors = []

    def delivered(err: Any, msg: Any) -> None:
        if err:
            errors.append(err)

    for row in rows:
        producer.produce(TOPIC, json.dumps(row), key=row["ride_id"], callback=delivered)
    if producer.flush(30) or errors:
        raise RuntimeError(f"Undelivered events: {errors}")
    print(json.dumps(dict(topic=TOPIC, sent=len(rows))), flush=True)


if __name__ == "__main__":
    publish(list(events(uuid.uuid4().hex)))
