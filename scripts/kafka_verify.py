"""Publish a bounded batch and independently verify partition offsets and replay.

Uses the configured topic and leaves its data in place. Run with other producers idle.
"""

from typing import Any
import json
import time
import uuid

from confluent_kafka import Consumer, TopicPartition, KafkaException, KafkaError
from ingestion.producers.rides import BROKER, TOPIC, events, publish
from streaming.spark.pipeline import validate


def read_range(
    start: dict[int, int], end: dict[int, int]
) -> list[tuple[int, int, bytes, bytes]]:
    consumer = Consumer(
        {
            "bootstrap.servers": BROKER,
            "group.id": f"verify-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        consumer.assign(
            [TopicPartition(TOPIC, p, offset) for p, offset in start.items()]
        )
        expected = sum(end[p] - start[p] for p in start)
        records: list[tuple[int, int, bytes, bytes]] = []
        deadline = time.monotonic() + 30
        while len(records) < expected and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            if message.offset() >= end[message.partition()]:
                continue
            records.append(
                (message.partition(), message.offset(), message.key(), message.value())
            )
        if len(records) != expected:
            raise TimeoutError(f"Read {len(records)} of {expected} expected records")
        return sorted(records)
    finally:
        consumer.close()


def watermarks(consumer: Any, partitions: list[int]) -> dict[int, int]:
    deadline = time.monotonic() + 30
    delay = 0.25
    while True:
        try:
            return {
                p: consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=5)[1]
                for p in partitions
            }
        except KafkaException as exc:
            if exc.args[0].code() not in (
                KafkaError.NOT_LEADER_FOR_PARTITION,
                KafkaError.LEADER_NOT_AVAILABLE,
            ) or time.monotonic() >= deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 2)
            consumer.list_topics(TOPIC, timeout=5)


def main() -> None:
    # Create the configured topic if needed without producing a record.
    publish([])
    consumer = Consumer(
        {"bootstrap.servers": BROKER, "group.id": f"offsets-{uuid.uuid4().hex}"}
    )
    try:
        metadata = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC]
        if metadata.error:
            raise RuntimeError(str(metadata.error))
        partitions = sorted(metadata.partitions)
        start = watermarks(consumer, partitions)
        rows = list(events(f"verify-{uuid.uuid4().hex}", count=12))
        publish(rows)
        end = watermarks(consumer, partitions)
    finally:
        consumer.close()
    first = read_range(start, end)
    second = read_range(start, end)
    if first != second or len(first) != len(rows):
        raise AssertionError(
            "Replay or count mismatch; ensure other producers are idle"
        )
    received = {}
    for partition, offset, key, raw in first:
        error = validate(raw.decode())
        if error:
            raise AssertionError(f"Invalid event at {partition}:{offset}: {error}")
        row = json.loads(raw)
        if key.decode() != row["ride_id"] or row["ride_id"] in received:
            raise AssertionError("Incorrect key or duplicate ride ID")
        received[row["ride_id"]] = row
    if received != {row["ride_id"]: row for row in rows}:
        raise AssertionError("Consumed data differs from published data")
    print(
        json.dumps(
            {
                "topic": TOPIC,
                "records": len(first),
                "partitions_used": sorted({r[0] for r in first}),
                "replay_verified": True,
            }
        )
    )


if __name__ == "__main__":
    main()
