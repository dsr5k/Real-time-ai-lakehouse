"""Consumer heartbeat and broker high-water marks for the local stack."""

import json
from pathlib import Path
from time import time
from confluent_kafka import Consumer, TopicPartition
from pyspark.sql.streaming.query import StreamingQuery
from ingestion.producers.rides import BROKER, TOPIC


def heartbeat(query: StreamingQuery, root: Path) -> None:
    progress = query.lastProgress
    metrics = {"heartbeat": time()}
    if progress:
        metrics["batch_seconds"] = progress.durationMs.get("triggerExecution", 0) / 1000
        end = progress.sources[0].endOffset
        if end:
            offsets = json.loads(end)[TOPIC]
            consumer = Consumer(
                {
                    "bootstrap.servers": BROKER,
                    "group.id": "metrics",
                    "enable.auto.commit": False,
                }
            )
            try:
                metrics["lag"] = sum(
                    max(
                        0,
                        consumer.get_watermark_offsets(
                            TopicPartition(TOPIC, int(key)), timeout=5
                        )[1]
                        - value,
                    )
                    for key, value in offsets.items()
                )
            finally:
                consumer.close()
    temp = root / "consumer.tmp"
    temp.write_text(json.dumps(metrics))
    temp.replace(root / "consumer.json")
