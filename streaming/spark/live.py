"""Follow local Bronze commits while Spark continues to consume Kafka."""

from pyspark.sql import SparkSession

import os
import subprocess
import json
import time
import threading
from streaming.spark.monitor import heartbeat
from streaming.spark.pipeline import ROOT, ingest, rebuild, session


def follow(spark: SparkSession) -> None:
    query = ingest(spark, live=True)
    stop = threading.Event()

    def monitor() -> None:
        while not stop.wait(5):
            try:
                if query.isActive:
                    heartbeat(query, ROOT)
            except Exception as error:
                print(
                    json.dumps({"run_id": ROOT.name, "error": type(error).__name__}),
                    flush=True,
                )

    threading.Thread(target=monitor, daemon=True).start()
    backoff = 1
    previous = None
    try:
        while not query.awaitTermination(5):
            latest = max(
                (ROOT / "bronze" / "_delta_log").glob("[0-9]*.json"), default=None
            )
            if latest is None or latest == previous:
                continue
            try:
                rebuild(spark)
                subprocess.run(["make", "analytics"], check=True)
            except Exception as error:
                print(
                    json.dumps(
                        {
                            "run_id": ROOT.name,
                            "batch_id": latest.stem,
                            "error": type(error).__name__,
                            "retry_seconds": backoff,
                        }
                    ),
                    flush=True,
                )
                time.sleep(backoff)
                backoff = min(60, backoff * 2)
                continue
            backoff = 1
            previous = latest
            if os.getenv("LIVE_ONCE") == "1":
                break
    finally:
        stop.set()
        query.stop()


if __name__ == "__main__":
    spark = session()
    try:
        follow(spark)
    finally:
        spark.stop()
